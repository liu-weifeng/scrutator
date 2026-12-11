//! 盘的来源：CDP 链、镜像文件、外部 NBD 导出。
//!
//! CDP 链经 `cdplog` 命令行取恢复点信息、解析时间点，经 nbdkit-cdplog-plugin 导出某个序号上的
//! 只读视图（插件以 `holder=` 登记钉住点）。scrutator 不链接 libcdplog，不依赖链的格式细节。

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::io::AsyncReadExt;
use tokio::process::{Child, Command};

use crate::config::Config;
use crate::error::{ApiError, ApiResult};

/// 时间点。JSON：`"latest"`、`{"seq": n}`、`{"time_ns": t}`、`{"sync": id}`
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PointReq {
    Latest,
    Seq(u64),
    TimeNs(u64),
    Sync(u64),
}

impl Default for PointReq {
    fn default() -> Self {
        PointReq::Latest
    }
}

impl PointReq {
    fn cdplog_args(&self) -> Vec<String> {
        match self {
            PointReq::Latest => vec![],
            PointReq::Seq(n) => vec!["--seq".into(), n.to_string()],
            PointReq::TimeNs(t) => vec!["--time".into(), t.to_string()],
            PointReq::Sync(id) => vec!["--sync".into(), id.to_string()],
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Source {
    /// CDP 链目录（共享备份池上的链或灾备副本链）
    Cdp { dir: PathBuf },
    /// 镜像文件，只读打开；`format` 建议给出（raw、qcow2），不给时由 libguestfs 探测
    Image { path: PathBuf, #[serde(default)] format: Option<String> },
    /// 调用方自己导出的 NBD（Unix 套接字）
    Nbd { socket: PathBuf, #[serde(default)] export: String },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DiskSpec {
    /// 调用方给的盘标识（如 vda），原样返回
    pub id: String,
    pub source: Source,
    /// 只对 CDP 盘有效；不给时用会话的时间点
    #[serde(default)]
    pub point: Option<PointReq>,
}

/// 一块 CDP 盘实际打开的位置
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Resolved {
    pub seq: u64,
    /// 纳秒；只有 base 时为 0
    pub time_ns: u64,
}

async fn run_cdplog(cfg: &Config, args: &[String]) -> ApiResult<Vec<u8>> {
    let sub = args.first().map(String::as_str).unwrap_or("");
    let child = Command::new(&cfg.cdplog_bin)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| ApiError::source(format!("cannot run {}: {e}", cfg.cdplog_bin.display())))?;
    let timeout = Duration::from_secs(cfg.cdplog_timeout_s.max(1));
    let out = match tokio::time::timeout(timeout, child.wait_with_output()).await {
        Ok(Ok(o)) => o,
        Ok(Err(e)) => return Err(ApiError::source(format!("cdplog {sub} failed: {e}"))),
        Err(_) => {
            return Err(ApiError::source(format!(
                "cdplog {sub} timed out after {}s",
                timeout.as_secs()
            )));
        }
    };
    if !out.status.success() {
        return Err(ApiError::source(format!(
            "cdplog {sub} failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    Ok(out.stdout)
}

fn dir_arg(dir: &Path) -> ApiResult<String> {
    dir.to_str().map(str::to_string).ok_or_else(|| ApiError::bad_request("chain directory is not UTF-8"))
}

/// `cdplog points <dir> --json` 的原样输出
pub async fn points(cfg: &Config, dir: &Path) -> ApiResult<serde_json::Value> {
    let out = run_cdplog(cfg, &["points".into(), dir_arg(dir)?, "--json".into()]).await?;
    serde_json::from_slice(&out).map_err(|e| ApiError::source(format!("cdplog points: bad JSON: {e}")))
}

pub async fn resolve(cfg: &Config, dir: &Path, point: &PointReq) -> ApiResult<Resolved> {
    let mut args = vec!["resolve".to_string(), dir_arg(dir)?];
    args.extend(point.cdplog_args());
    args.push("--json".into());
    let out = run_cdplog(cfg, &args).await?;
    #[derive(Deserialize)]
    struct R {
        seq: u64,
        time: u64,
    }
    let r: R = serde_json::from_slice(&out).map_err(|e| ApiError::source(format!("cdplog resolve: bad JSON: {e}")))?;
    Ok(Resolved { seq: r.seq, time_ns: r.time })
}

pub async fn unpin(cfg: &Config, dir: &Path, holder: &str) {
    let Ok(d) = dir_arg(dir) else { return };
    if let Err(e) = run_cdplog(cfg, &["unpin".into(), d, holder.into()]).await {
        tracing::debug!(holder, "unpin: {}", e.message);
    }
}

/// 一个为 CDP 盘起的 nbdkit
pub struct NbdProc {
    pub child: Child,
    pub socket: PathBuf,
    pub dir: PathBuf,
    pub holder: String,
}

async fn kill_bounded(child: &mut Child) {
    let _ = child.start_kill();
    let _ = tokio::time::timeout(Duration::from_secs(5), child.wait()).await;
}

pub async fn spawn_nbdkit(cfg: &Config, dir: &Path, seq: u64, holder: &str, socket: &Path) -> ApiResult<NbdProc> {
    let pidfile = socket.with_extension("pid");
    let _ = std::fs::remove_file(socket);
    let _ = std::fs::remove_file(&pidfile);
    let mut child = Command::new(&cfg.nbdkit_bin)
        .arg("-r")
        .arg("-f")
        .arg("--exit-with-parent")
        .arg("-U")
        .arg(socket)
        .arg("-P")
        .arg(&pidfile)
        .arg(&cfg.cdplog_plugin)
        .arg(format!("dir={}", dir_arg(dir)?))
        .arg(format!("point=seq:{seq}"))
        .arg(format!("holder={holder}"))
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| ApiError::source(format!("cannot run {}: {e}", cfg.nbdkit_bin.display())))?;
    let mut stderr_pipe = child.stderr.take();
    // nbdkit 在套接字可用之后才写 pid 文件；同时检查 socket 存在
    for _ in 0..300 {
        if pidfile.exists() && socket.exists() {
            // 后台持续排空 stderr 避免长期运行写满管道阻塞 nbdkit，同时记录到进程日志
            if let Some(mut err) = stderr_pipe.take() {
                let h = holder.to_string();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    loop {
                        match err.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                let msg = String::from_utf8_lossy(&buf[..n]);
                                tracing::warn!(holder = %h, "nbdkit: {}", msg.trim());
                            }
                        }
                    }
                });
            }
            return Ok(NbdProc { child, socket: socket.to_path_buf(), dir: dir.to_path_buf(), holder: holder.into() });
        }
        if let Ok(Some(status)) = child.try_wait() {
            let mut msg = String::new();
            if let Some(mut err) = stderr_pipe.take() {
                let mut buf = Vec::new();
                let _ = tokio::time::timeout(Duration::from_secs(1), err.read_to_end(&mut buf)).await;
                msg = String::from_utf8_lossy(&buf).trim().to_string();
            }
            unpin(cfg, dir, holder).await;
            let detail = if msg.is_empty() { String::new() } else { format!(": {msg}") };
            return Err(ApiError::source(format!("nbdkit exited ({status}) for {}{detail}", dir.display())));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    kill_bounded(&mut child).await;
    unpin(cfg, dir, holder).await;
    Err(ApiError::source(format!("nbdkit did not become ready for {}", dir.display())))
}

impl NbdProc {
    /// 先 SIGTERM 让插件正常撤销钉住点，等不到再强杀（有界等待）；最后再撤一次钉住点兜底
    pub async fn stop(mut self, cfg: &Config) {
        if let Some(pid) = self.child.id() {
            unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) };
            if tokio::time::timeout(Duration::from_secs(5), self.child.wait()).await.is_err() {
                kill_bounded(&mut self.child).await;
            }
        }
        unpin(cfg, &self.dir, &self.holder).await;
        let _ = std::fs::remove_file(&self.socket);
        let _ = std::fs::remove_file(self.socket.with_extension("pid"));
    }
}

/// 钉住点名字只能含字母、数字、`.`、`_`、`-`（引擎的要求）
pub fn valid_holder_part(s: &str) -> bool {
    !s.is_empty() && s.len() <= 64 && s.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// `cdplog points --json` 里可选的点：原始段与 active 段内任意序号，其余段只有段末
#[derive(Clone, Debug, Default)]
pub struct Selectable {
    /// (首序号, 末序号, 段内任意点可选)，按序号升序
    ranges: Vec<(u64, u64, bool)>,
}

impl Selectable {
    pub fn from_points(v: &serde_json::Value) -> Selectable {
        let mut ranges = Vec::new();
        let u = |x: &serde_json::Value, k: &str| x.get(k).and_then(|v| v.as_u64());
        let segs = v.get("segments").and_then(|s| s.as_array()).cloned().unwrap_or_default();
        let first = segs
            .first()
            .and_then(|s| u(s, "first_seq"))
            .or_else(|| v.get("active").and_then(|a| u(a, "first_seq")));
        // 只有 base 的点：第一条记录之前
        if let Some(f) = first {
            if f > 0 {
                ranges.push((f - 1, f - 1, true));
            }
        }
        for s in &segs {
            if let (Some(a), Some(b)) = (u(s, "first_seq"), u(s, "last_seq")) {
                let any = s.get("any_seq").and_then(|x| x.as_bool()).unwrap_or(false);
                ranges.push((a, b, any));
            }
        }
        if let Some(a) = v.get("active") {
            if let (Some(f), Some(l)) = (u(a, "first_seq"), u(a, "last_seq")) {
                ranges.push((f, l, true));
            }
        }
        Selectable { ranges }
    }

    /// 不大于 `s` 的最大可选点
    pub fn at_or_below(&self, s: u64) -> Option<u64> {
        let mut best = None;
        for &(a, b, any) in &self.ranges {
            if a > s {
                break;
            }
            if s >= b {
                best = Some(b);
            } else if any {
                return Some(s);
            }
        }
        best
    }

    /// 大于 `s` 的最小可选点
    pub fn above(&self, s: u64) -> Option<u64> {
        for &(a, b, any) in &self.ranges {
            if b <= s {
                continue;
            }
            return Some(if any { a.max(s + 1) } else { b });
        }
        None
    }

    /// 严格位于 (lo, hi) 之间、靠近中点的一个可选点；没有时 lo 与 hi 已相邻
    pub fn midpoint(&self, lo: u64, hi: u64) -> Option<u64> {
        if hi <= lo + 1 {
            return None;
        }
        let m = lo + (hi - lo) / 2;
        if let Some(c) = self.at_or_below(m) {
            if c > lo {
                return Some(c);
            }
        }
        self.above(m).filter(|&c| c < hi)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sel() -> Selectable {
        // base 在 0；段 1..=10 任意；段 11..=20 只有段末；段 21..=30 只有段末；active 31..=40
        Selectable::from_points(&serde_json::json!({
            "segments": [
                {"first_seq": 1, "last_seq": 10, "any_seq": true},
                {"first_seq": 11, "last_seq": 20, "any_seq": false},
                {"first_seq": 21, "last_seq": 30, "any_seq": false}
            ],
            "active": {"first_seq": 31, "last_seq": 40}
        }))
    }

    #[test]
    fn point_json() {
        assert_eq!(serde_json::to_string(&PointReq::Latest).unwrap(), "\"latest\"");
        let p: PointReq = serde_json::from_str("{\"time_ns\": 5}").unwrap();
        assert_eq!(p, PointReq::TimeNs(5));
    }

    #[test]
    fn selectable_points() {
        let s = sel();
        assert_eq!(s.at_or_below(0), Some(0));
        assert_eq!(s.at_or_below(5), Some(5));
        assert_eq!(s.at_or_below(15), Some(10));
        assert_eq!(s.at_or_below(25), Some(20));
        assert_eq!(s.at_or_below(30), Some(30));
        assert_eq!(s.at_or_below(35), Some(35));
        assert_eq!(s.above(10), Some(20));
        assert_eq!(s.above(20), Some(30));
        assert_eq!(s.above(30), Some(31));
        assert_eq!(s.above(40), None);
    }

    #[test]
    fn bisect_midpoints() {
        let s = sel();
        assert_eq!(s.midpoint(0, 40), Some(20));
        assert_eq!(s.midpoint(10, 20), None); // 段内没有可选点
        assert_eq!(s.midpoint(20, 31), Some(30));
        assert_eq!(s.midpoint(2, 8), Some(5));
        assert_eq!(s.midpoint(5, 6), None);
    }

    #[test]
    fn holder_names() {
        assert!(valid_holder_part("frestore-host1"));
        assert!(!valid_holder_part("a/b"));
        assert!(!valid_holder_part(""));
    }
}
