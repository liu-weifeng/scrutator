//! 盘的来源：CDP 链、镜像文件、外部 NBD 导出。
//!
//! CDP 链经 `cdplog` 命令行取恢复点信息、解析时间点，经 nbdkit-cdplog-plugin 导出某个序号上的
//! 只读视图（插件以 `holder=` 登记钉住点）。scrutator 不链接 libcdplog，不依赖链的格式细节。

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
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
    run_cdplog_for(cfg, args, Duration::from_secs(cfg.cdplog_timeout_s.max(1))).await
}

async fn run_cdplog_for(cfg: &Config, args: &[String], timeout: Duration) -> ApiResult<Vec<u8>> {
    let sub = args.first().map(String::as_str).unwrap_or("");
    let child = Command::new(&cfg.cdplog_bin)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| ApiError::source(format!("cannot run {}: {e}", cfg.cdplog_bin.display())))?;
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

/// 一次写，`cdplog changes --json` 的一项
#[derive(Clone, Debug, Deserialize)]
pub struct ChangeRow {
    pub seq: u64,
}

/// 一簇写，`cdplog changes --cluster --json` 的一项
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct ClusterRow {
    pub first_seq: u64,
    pub last_seq: u64,
    pub first_time: u64,
    pub last_time: u64,
    pub count: u64,
    pub exact: bool,
    pub point_seq: u64,
    pub point_time: u64,
    pub idle: bool,
}

#[derive(Debug, Deserialize)]
pub struct ChangesOut {
    pub truncated: bool,
    #[serde(default)]
    pub changes: Vec<ChangeRow>,
    #[serde(default)]
    pub clusters: Vec<ClusterRow>,
}

pub struct ChangesReq<'a> {
    pub dir: &'a Path,
    pub from: u64,
    pub to: u64,
    /// 范围列表文件，一行一个 `<偏移> <长度>`
    pub ranges: &'a Path,
    pub limit: u64,
    /// 聚簇间隔和空闲门槛（毫秒）；不给时列出逐条的写
    pub cluster: Option<(u64, u64)>,
}

pub async fn changes(cfg: &Config, r: &ChangesReq<'_>) -> ApiResult<ChangesOut> {
    let mut args = vec!["changes".to_string(), dir_arg(r.dir)?];
    let mut opt = |k: &str, v: String| args.extend([k.to_string(), v]);
    opt("--from", r.from.to_string());
    opt("--to", r.to.to_string());
    opt("--ranges", dir_arg(r.ranges)?);
    opt("--limit", r.limit.to_string());
    if let Some((within, gap)) = r.cluster {
        opt("--cluster", within.to_string());
        opt("--gap", gap.to_string());
    }
    args.push("--json".into());
    let out = run_cdplog_for(cfg, &args, Duration::from_secs(cfg.cdplog_scan_timeout_s.max(1))).await?;
    serde_json::from_slice(&out).map_err(|e| ApiError::source(format!("cdplog changes: bad JSON: {e}")))
}

/// 几条链共有的同步点：`(编号, 时间)`，按时间升序。输入是各链 `cdplog points --json` 的输出。
pub fn common_syncs(points: &[serde_json::Value]) -> Vec<(u64, u64)> {
    let list = |v: &serde_json::Value| -> Vec<(u64, u64)> {
        let rows = v.get("sync_points").and_then(|s| s.as_array()).cloned().unwrap_or_default();
        rows.iter().filter_map(|p| Some((p.get("id")?.as_u64()?, p.get("time")?.as_u64()?))).collect()
    };
    let Some((first, rest)) = points.split_first() else { return Vec::new() };
    let mut out = list(first);
    for p in rest {
        let ids: std::collections::HashSet<u64> = list(p).into_iter().map(|x| x.0).collect();
        out.retain(|x| ids.contains(&x.0));
    }
    out.sort_by_key(|x| (x.1, x.0));
    out
}

/// 一个 nbdkit：一块盘的只读视图，或者整个会话的全部 CDP 盘（可换点）
pub struct NbdProc {
    pub child: Child,
    pub socket: PathBuf,
    /// 它登记的钉住点：链目录、持有者名
    pub pins: Vec<(PathBuf, String)>,
    /// 可换点的会话的控制口
    pub control: Option<PathBuf>,
}

/// 会话里第 `i` 块盘的导出名
pub fn export_name(i: usize) -> String {
    format!("d{i}")
}

async fn kill_bounded(child: &mut Child) {
    let _ = child.start_kill();
    let _ = tokio::time::timeout(Duration::from_secs(5), child.wait()).await;
}

/// 一块盘的只读视图
pub async fn spawn_nbdkit(cfg: &Config, dir: &Path, seq: u64, holder: &str, socket: &Path) -> ApiResult<NbdProc> {
    let args = vec![format!("dir={}", dir_arg(dir)?), format!("point=seq:{seq}"), format!("holder={holder}")];
    spawn_plugin(cfg, true, args, socket, vec![(dir.to_path_buf(), holder.to_string())], None).await
}

/// 可换点的会话里的一块盘
pub struct SessionDisk {
    pub export: String,
    pub dir: PathBuf,
    pub seq: u64,
    pub holder: String,
}

/// 一个 nbdkit 导出会话的全部 CDP 盘，各叠一层写吸收层，经控制口一起换点
pub async fn spawn_session(cfg: &Config, disks: &[SessionDisk], scratch: &Path, socket: &Path) -> ApiResult<NbdProc> {
    let control = socket.with_extension("ctl");
    let _ = std::fs::remove_file(&control);
    let mut args = vec![
        format!("scratch={}", dir_arg(scratch)?),
        format!("scratch-max={}M", cfg.scratch_max_mb.max(1)),
        format!("control={}", dir_arg(&control)?),
    ];
    for d in disks {
        args.push(format!("export={}", d.export));
        args.push(format!("dir={}", dir_arg(&d.dir)?));
        args.push(format!("point=seq:{}", d.seq));
        args.push(format!("holder={}", d.holder));
    }
    let pins = disks.iter().map(|d| (d.dir.clone(), d.holder.clone())).collect();
    spawn_plugin(cfg, false, args, socket, pins, Some(control)).await
}

async fn unpin_all(cfg: &Config, pins: &[(PathBuf, String)]) {
    for (dir, holder) in pins {
        unpin(cfg, dir, holder).await;
    }
}

async fn spawn_plugin(
    cfg: &Config,
    readonly: bool,
    args: Vec<String>,
    socket: &Path,
    pins: Vec<(PathBuf, String)>,
    control: Option<PathBuf>,
) -> ApiResult<NbdProc> {
    let label = pins.iter().map(|(d, _)| d.display().to_string()).collect::<Vec<_>>().join(", ");
    let pidfile = socket.with_extension("pid");
    let _ = std::fs::remove_file(socket);
    let _ = std::fs::remove_file(&pidfile);
    let mut cmd = Command::new(&cfg.nbdkit_bin);
    if readonly {
        cmd.arg("-r");
    }
    let mut child = cmd
        .arg("-f")
        .arg("--exit-with-parent")
        .arg("-U")
        .arg(socket)
        .arg("-P")
        .arg(&pidfile)
        .arg(&cfg.cdplog_plugin)
        .args(args)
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
                let h = label.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    loop {
                        match err.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                let msg = String::from_utf8_lossy(&buf[..n]);
                                tracing::warn!(chains = %h, "nbdkit: {}", msg.trim());
                            }
                        }
                    }
                });
            }
            return Ok(NbdProc { child, socket: socket.to_path_buf(), pins, control });
        }
        if let Ok(Some(status)) = child.try_wait() {
            let mut msg = String::new();
            if let Some(mut err) = stderr_pipe.take() {
                let mut buf = Vec::new();
                let _ = tokio::time::timeout(Duration::from_secs(1), err.read_to_end(&mut buf)).await;
                msg = String::from_utf8_lossy(&buf).trim().to_string();
            }
            unpin_all(cfg, &pins).await;
            let detail = if msg.is_empty() { String::new() } else { format!(": {msg}") };
            return Err(ApiError::source(format!("nbdkit exited ({status}) for {label}{detail}")));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    kill_bounded(&mut child).await;
    unpin_all(cfg, &pins).await;
    Err(ApiError::source(format!("nbdkit did not become ready for {label}")))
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
        unpin_all(cfg, &self.pins).await;
        let _ = std::fs::remove_file(&self.socket);
        let _ = std::fs::remove_file(self.socket.with_extension("pid"));
        if let Some(c) = &self.control {
            let _ = std::fs::remove_file(c);
        }
    }
}

/// 在会话的控制口上执行一条命令，返回 `ok` 后面的内容
pub async fn control(socket: &Path, line: &str, timeout: Duration) -> Result<String, String> {
    let talk = async {
        let mut s = UnixStream::connect(socket).await?;
        s.write_all(format!("{line}\n").as_bytes()).await?;
        let mut answer = String::new();
        BufReader::new(s).read_line(&mut answer).await?;
        Ok::<_, std::io::Error>(answer)
    };
    match tokio::time::timeout(timeout, talk).await {
        Ok(Ok(a)) => parse_answer(&a),
        Ok(Err(e)) => Err(format!("control socket: {e}")),
        Err(_) => Err(format!("no answer on the control socket after {}s", timeout.as_secs())),
    }
}

fn parse_answer(answer: &str) -> Result<String, String> {
    let a = answer.trim_end();
    match a.split_once(' ').unwrap_or((a, "")) {
        ("ok", rest) => Ok(rest.to_string()),
        ("error", rest) => Err(rest.to_string()),
        _ => Err(format!("unexpected answer '{a}'")),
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
    fn control_answers() {
        assert_eq!(parse_answer("ok\n"), Ok(String::new()));
        assert_eq!(parse_answer("ok 4\n"), Ok("4".into()));
        assert_eq!(parse_answer("error no such point\n"), Err("no such point".into()));
        assert!(parse_answer("").is_err());
    }

    #[test]
    fn sync_points_common_to_all_chains() {
        let v = |ids: &[(u64, u64)]| {
            let rows: Vec<_> = ids.iter().map(|(i, t)| serde_json::json!({"id": i, "seq": 1, "time": t})).collect();
            serde_json::json!({ "sync_points": rows })
        };
        let a = v(&[(3, 30), (1, 10), (2, 20)]);
        assert_eq!(common_syncs(std::slice::from_ref(&a)), vec![(1, 10), (2, 20), (3, 30)]);
        assert_eq!(common_syncs(&[a, v(&[(3, 31), (1, 11)])]), vec![(1, 10), (3, 30)]);
        assert!(common_syncs(&[]).is_empty());
    }

    #[test]
    fn changes_output() {
        let c: ChangesOut = serde_json::from_str(
            r#"{"truncated":false,"clusters":[{"first_seq":1,"last_seq":2,"first_time":10,"last_time":20,
                "count":2,"exact":true,"point_seq":4,"point_time":40,"idle":true}]}"#,
        )
        .unwrap();
        assert_eq!((c.clusters[0].point_seq, c.changes.len()), (4, 0));
        let c: ChangesOut = serde_json::from_str(
            r#"{"truncated":true,"changes":[{"seq":7,"time":1,"offset":0,"length":512,"exact":true}]}"#,
        )
        .unwrap();
        assert!(c.truncated && c.changes[0].seq == 7);
    }

    #[test]
    fn holder_names() {
        assert!(valid_holder_part("frestore-host1"));
        assert!(!valid_holder_part("a/b"));
        assert!(!valid_holder_part(""));
    }
}
