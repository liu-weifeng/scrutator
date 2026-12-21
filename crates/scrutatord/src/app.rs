//! 守护进程的全局状态：会话表、下载令牌、后台任务、审计；会话的开关、限额与超时回收。

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Mutex as AsyncMutex;

use crate::audit::Audit;
use crate::config::Config;
use crate::download::Tokens;
use crate::error::{ApiError, ApiResult};
use crate::jobs::Jobs;
use crate::session::{self, now_s, random_hex, Meta, Runtime, SessState, Session};
use crate::source::{valid_holder_part, DiskSpec, PointReq};

pub struct App {
    pub cfg: Config,
    pub sessions: std::sync::Mutex<HashMap<String, Arc<Session>>>,
    /// 正在打开、还没进会话表的会话数（算进限额）
    opening: std::sync::Mutex<usize>,
    pub tokens: Tokens,
    pub jobs: Jobs,
    pub audit: Audit,
}

pub struct OpenReq {
    pub disks: Vec<DiskSpec>,
    pub point: PointReq,
    pub labels: BTreeMap<String, String>,
    pub holder_prefix: Option<String>,
    pub actor: String,
    /// 不做操作系统识别（见 `LaunchReq::skip_os_inspect`）
    pub skip_os_inspect: bool,
}

impl App {
    pub fn new(cfg: Config, audit: Audit) -> App {
        App {
            cfg,
            sessions: std::sync::Mutex::new(HashMap::new()),
            opening: std::sync::Mutex::new(0),
            tokens: Tokens::default(),
            jobs: Jobs::default(),
            audit,
        }
    }

    pub fn session(&self, id: &str) -> Option<Arc<Session>> {
        self.sessions.lock().unwrap_or_else(|e| e.into_inner()).get(id).cloned()
    }

    pub async fn open(self: &Arc<Self>, req: OpenReq) -> ApiResult<Arc<Session>> {
        session::validate(&req.disks, &req.point)?;
        let prefix = req.holder_prefix.clone().unwrap_or_else(|| self.cfg.holder_prefix.clone());
        if !valid_holder_part(&prefix) || prefix.len() > 40 {
            return Err(ApiError::bad_request("holder_prefix: letters, digits, '.', '_' and '-' only, at most 40"));
        }
        {
            let sessions = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            let mut opening = self.opening.lock().unwrap_or_else(|e| e.into_inner());
            if sessions.len() + *opening >= self.cfg.max_sessions {
                return Err(ApiError::limit(format!("this host already has {} sessions", self.cfg.max_sessions)));
            }
            *opening += 1;
        }
        // 在独立任务中执行打开流程并持有 OpeningGuard：即使 HTTP 客户端中途断开导致外层 Future 被 drop，
        // opening 计数也保证回收，且任务完成后检测到 caller_dropped 会立即关闭会话、撤销 pin 并删除工作目录。
        let caller_dropped = Arc::new(AtomicBool::new(false));
        let mut drop_guard = CallerDropGuard { flag: caller_dropped.clone(), armed: true };
        let app = self.clone();
        let handle = tokio::spawn(async move {
            let _slot = OpeningGuard { app: app.clone() };
            app.open_inner(req, prefix, &caller_dropped).await
        });
        let res = handle
            .await
            .map_err(|e| ApiError::internal(format!("open task failed: {e}")))?;
        drop_guard.armed = false;
        res
    }

    async fn open_inner(&self, req: OpenReq, prefix: String, caller_dropped: &AtomicBool) -> ApiResult<Arc<Session>> {
        let id = random_hex(8);
        let dir = self.cfg.work_dir.join(&id);
        std::fs::create_dir_all(&dir).map_err(|e| ApiError::internal(format!("{}: {e}", dir.display())))?;
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700));
        }
        let n = req.disks.len();
        let sess = Arc::new(Session {
            id: id.clone(),
            created: now_s(),
            actor: req.actor.clone(),
            labels: req.labels,
            holder_prefix: prefix,
            disks: req.disks,
            skip_os_inspect: req.skip_os_inspect,
            dir,
            meta: std::sync::Mutex::new(Meta {
                last_used: now_s(),
                point: req.point,
                resolved: vec![None; n],
                launch: Default::default(),
                state: SessState::Ready,
                error: None,
                gen: 0,
                job: None,
                mounted: None,
                last_seek: None,
            }),
            rt: Arc::new(AsyncMutex::new(Runtime::default())),
            canceller: std::sync::Mutex::new(None),
        });
        if let Err(e) = sess.start(&self.cfg).await {
            sess.close(&self.cfg).await;
            return Err(e);
        }
        if caller_dropped.load(Ordering::SeqCst) {
            tracing::info!(session = %id, "caller disconnected during open; rolling back session");
            sess.close(&self.cfg).await;
            return Err(ApiError::new(
                axum::http::StatusCode::CONFLICT,
                "cancelled",
                "caller disconnected while opening session",
            ));
        }
        self.sessions.lock().unwrap_or_else(|e| e.into_inner()).insert(id, sess.clone());
        Ok(sess)
    }

    pub async fn close(&self, id: &str, reason: &str, actor: &str) -> ApiResult<()> {
        let sess = self
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id)
            .ok_or_else(|| ApiError::not_found("no such session"))?;
        // 先让占用会话的任务停下
        let job = sess.meta.lock().unwrap_or_else(|e| e.into_inner()).job.clone();
        if let Some(j) = job {
            let _ = crate::jobs::cancel(self, &j).await;
        }
        self.tokens.drop_session(id);
        sess.close(&self.cfg).await;
        self.audit.log(actor, Some(id), "session_close", serde_json::json!({ "reason": reason }));
        Ok(())
    }

    /// 每分钟一次：空闲超时、超过最长时限的会话关掉；过期令牌和任务记录清掉
    pub async fn sweep(&self) {
        self.tokens.expire();
        self.jobs.expire();
        let now = now_s();
        let victims: Vec<(String, &'static str)> = {
            let sessions = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            sessions
                .values()
                .filter_map(|s| {
                    // 正在流式下载（运行时锁被占着）或有任务的会话不算空闲
                    let m = s.meta.lock().unwrap_or_else(|e| e.into_inner());
                    let busy = m.job.is_some() || s.rt.try_lock().is_err();
                    if now.saturating_sub(s.created) > self.cfg.max_lifetime_s {
                        Some((s.id.clone(), "max_lifetime"))
                    } else if !busy && now.saturating_sub(m.last_used) > self.cfg.idle_timeout_s {
                        Some((s.id.clone(), "idle"))
                    } else {
                        None
                    }
                })
                .collect()
        };
        for (id, reason) in victims {
            tracing::info!(session = %id, reason, "closing session");
            let _ = self.close(&id, reason, "scrutatord").await;
        }
    }

    pub async fn close_all(&self) {
        let ids: Vec<String> = self.sessions.lock().unwrap_or_else(|e| e.into_inner()).keys().cloned().collect();
        for id in ids {
            let _ = self.close(&id, "shutdown", "scrutatord").await;
        }
    }
}

struct OpeningGuard {
    app: Arc<App>,
}

impl Drop for OpeningGuard {
    fn drop(&mut self) {
        let mut opening = self.app.opening.lock().unwrap_or_else(|e| e.into_inner());
        *opening = opening.saturating_sub(1);
    }
}

struct CallerDropGuard {
    flag: Arc<AtomicBool>,
    armed: bool,
}

impl Drop for CallerDropGuard {
    fn drop(&mut self) {
        if self.armed {
            self.flag.store(true, Ordering::SeqCst);
        }
    }
}

pub fn spawn_sweeper(app: Arc<App>) {
    tokio::spawn(async move {
        let mut t = tokio::time::interval(Duration::from_secs(60));
        loop {
            t.tick().await;
            app.sweep().await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::{DiskSpec, PointReq, Source};

    #[tokio::test]
    async fn open_failure_and_cancel_release_opening_slot() {
        let tmp = std::env::temp_dir().join(format!("scrutator-app-test-{}", crate::session::random_hex(6)));
        let mut cfg = Config::default();
        cfg.state_dir = tmp.join("state");
        cfg.work_dir = tmp.join("work");
        cfg.max_sessions = 1;
        cfg.scope.enabled = false;
        cfg.worker_bin = "/nonexistent/scrutator-worker".into();
        let app = Arc::new(App::new(cfg, Audit::open(None).unwrap()));

        let mk_req = || OpenReq {
            disks: vec![DiskSpec {
                id: "vda".into(),
                source: Source::Image { path: "/nonexistent/disk.raw".into(), format: Some("raw".into()) },
                point: None,
            }],
            point: PointReq::Latest,
            labels: BTreeMap::new(),
            holder_prefix: None,
            actor: "test".into(),
            skip_os_inspect: true,
        };

        // 第一次打开失败后，opening 计数必须归零，不能卡死后续打开
        assert!(app.open(mk_req()).await.is_err());
        assert_eq!(*app.opening.lock().unwrap_or_else(|e| e.into_inner()), 0);
        // 第二次依然能进入打开（不会报 limit），只是同样因 worker 不存在失败
        let err = app.open(mk_req()).await.err().unwrap();
        assert_ne!(err.code, "limit");
        assert_eq!(*app.opening.lock().unwrap_or_else(|e| e.into_inner()), 0);

        let _ = std::fs::remove_dir_all(&tmp);
    }
}
