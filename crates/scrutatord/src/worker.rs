//! 与工作进程通信：一行一个 JSON，同一时刻只有一个请求在途（由会话的锁保证）。

use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use scrutator_proto::{Op, Outcome, Request, Response, WorkerError};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::Mutex;

use crate::config::Config;

/// 发送 `cancel` 不需要会话锁（请求在途时锁被占着）
#[derive(Clone)]
pub struct Canceller {
    stdin: Arc<Mutex<ChildStdin>>,
}

impl Canceller {
    pub async fn cancel(&self) {
        let mut w = self.stdin.lock().await;
        let _ = w.write_all(b"{\"id\":0,\"op\":\"cancel\"}\n").await;
        let _ = w.flush().await;
    }
}

pub struct WorkerClient {
    child: Child,
    stdin: Arc<Mutex<ChildStdin>>,
    stdout: Lines<BufReader<ChildStdout>>,
    next_id: u64,
    /// 一次请求超时或协议出错后不再可用
    broken: bool,
}

#[derive(Debug)]
pub enum CallError {
    Worker(WorkerError),
    /// 工作进程不可用（退出、超时、协议错误）
    Dead(String),
}

impl From<CallError> for crate::error::ApiError {
    fn from(e: CallError) -> Self {
        match e {
            CallError::Worker(w) => w.into(),
            CallError::Dead(m) => crate::error::ApiError::new(
                axum::http::StatusCode::BAD_GATEWAY,
                "worker",
                format!("worker unavailable: {m}; seek or reopen the session"),
            ),
        }
    }
}

impl WorkerClient {
    pub fn spawn(cfg: &Config, unit: &str) -> std::io::Result<WorkerClient> {
        let mut cmd = if cfg.scope.enabled {
            let mut c = Command::new("systemd-run");
            c.arg("--scope").arg("--quiet").arg("--collect").arg(format!("--unit={unit}"));
            c.arg("-p").arg(format!("MemoryMax={}M", cfg.scope.memory_max_mb));
            c.arg("-p").arg(format!("CPUQuota={}%", cfg.scope.cpu_quota_percent));
            if let Some(s) = &cfg.scope.slice {
                c.arg(format!("--slice={s}"));
            }
            c.arg("--").arg(&cfg.worker_bin);
            c
        } else {
            Command::new(&cfg.worker_bin)
        };
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()?;
        let stdin = child.stdin.take().expect("piped stdin");
        let stdout = child.stdout.take().expect("piped stdout");
        Ok(WorkerClient {
            child,
            stdin: Arc::new(Mutex::new(stdin)),
            stdout: BufReader::new(stdout).lines(),
            next_id: 1,
            broken: false,
        })
    }

    pub fn canceller(&self) -> Canceller {
        Canceller { stdin: self.stdin.clone() }
    }

    /// 发一个请求并等应答。`timeout` 为 None 时一直等（下载、打包随数据流结束）。
    /// 超时先发 cancel 再等 30 秒，仍无应答就把工作进程标为不可用。
    pub async fn call(&mut self, op: Op, timeout: Option<Duration>) -> Result<serde_json::Value, CallError> {
        if self.broken {
            return Err(CallError::Dead("worker is broken".into()));
        }
        let id = self.next_id;
        self.next_id += 1;
        let line = serde_json::to_string(&Request { id, op }).map_err(|e| CallError::Dead(e.to_string()))?;
        {
            let mut w = self.stdin.lock().await;
            if let Err(e) = async {
                w.write_all(line.as_bytes()).await?;
                w.write_all(b"\n").await?;
                w.flush().await
            }
            .await
            {
                self.broken = true;
                return Err(CallError::Dead(format!("write: {e}")));
            }
        }
        let first = match timeout {
            Some(t) => tokio::time::timeout(t, self.read_response(id)).await,
            None => Ok(self.read_response(id).await),
        };
        let r = match first {
            Ok(r) => r,
            Err(_) => {
                self.canceller().cancel().await;
                match tokio::time::timeout(Duration::from_secs(30), self.read_response(id)).await {
                    Ok(r) => r,
                    Err(_) => {
                        self.broken = true;
                        let _ = self.child.start_kill();
                        return Err(CallError::Dead("request timed out".into()));
                    }
                }
            }
        };
        if let Err(CallError::Dead(_)) = &r {
            self.broken = true;
        }
        r
    }

    async fn read_response(&mut self, id: u64) -> Result<serde_json::Value, CallError> {
        loop {
            let line = match self.stdout.next_line().await {
                Ok(Some(l)) => l,
                Ok(None) => return Err(CallError::Dead("worker exited".into())),
                Err(e) => return Err(CallError::Dead(format!("read: {e}"))),
            };
            let resp: Response = serde_json::from_str(&line).map_err(|e| CallError::Dead(format!("bad response: {e}")))?;
            if resp.id != id {
                // 早先超时请求迟到的应答，丢弃
                tracing::warn!(got = resp.id, want = id, "discarding stale worker response");
                continue;
            }
            return match resp.outcome {
                Outcome::Ok { result } => Ok(result),
                Outcome::Err { error } => Err(CallError::Worker(error)),
            };
        }
    }

    /// 请工作进程关闭 appliance 后退出；等不到就强杀（有界等待，防 D 状态永久阻塞）
    pub async fn shutdown(mut self) {
        if !self.broken {
            let _ = self.call(Op::Shutdown, Some(Duration::from_secs(30))).await;
        }
        drop(self.stdin);
        if tokio::time::timeout(Duration::from_secs(10), self.child.wait()).await.is_err() {
            let _ = self.child.start_kill();
            let _ = tokio::time::timeout(Duration::from_secs(5), self.child.wait()).await;
        }
    }
}
