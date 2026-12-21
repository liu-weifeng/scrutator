//! 会话：一组盘、一个时间点、一个工作进程（一个 appliance）。
//!
//! 换时间点（seek）有两种做法（设计 §4.3）：
//! - 快速：appliance 不重启。工作进程卸载、停用卷组、写完缓存 → nbdkit 的控制口把全部 CDP 盘一起换过去并丢弃
//!   写吸收层 → 工作进程丢掉缓存、重新识别分区和卷组；
//! - 重启：先在新位置起 nbdkit（先钉新点）→ 关旧工作进程和旧 nbdkit（撤旧点）→ 起新工作进程。
//!
//! 快速的任何一步失败都退回重启，原因记在会话的 `last_seek` 里。

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use scrutator_proto::{Drive, LaunchReq, LaunchResult, Op, ResumeResult};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex as AsyncMutex;

use crate::config::Config;
use crate::error::{ApiError, ApiResult};
use crate::source::{self, DiskSpec, NbdProc, PointReq, Resolved, Source};
use crate::worker::{Canceller, WorkerClient};

pub fn now_s() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

pub fn random_hex(bytes: usize) -> String {
    use rand::RngCore;
    let mut b = vec![0u8; bytes];
    rand::thread_rng().fill_bytes(&mut b);
    b.iter().map(|x| format!("{x:02x}")).collect()
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SessState {
    Ready,
    /// 工作进程不可用，需要 seek 或关闭重开
    Broken,
}

/// 最近一次换点是怎么做的
#[derive(Clone, Debug, Serialize)]
pub struct SeekInfo {
    /// `fast` 或 `restart`
    pub method: &'static str,
    pub secs: f64,
    /// 本来可以快速换点却重启了的原因
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// 快速换点没成
enum FastError {
    /// 时间点本身有问题，什么都没动
    Refused(ApiError),
    /// 换的过程中失败。`moved`：盘已经换到新的位置
    Failed { message: String, moved: bool },
}

pub struct Meta {
    pub last_used: u64,
    pub point: PointReq,
    /// 与 disks 一一对应；非 CDP 盘为 None
    pub resolved: Vec<Option<Resolved>>,
    pub launch: LaunchResult,
    pub state: SessState,
    pub error: Option<String>,
    pub gen: u32,
    /// 正在占用会话的后台任务
    pub job: Option<String>,
    /// 当前挂载的文件系统和方式
    pub mounted: Option<(scrutator_proto::GuestBytes, String)>,
    pub last_seek: Option<SeekInfo>,
}

#[derive(Default)]
pub struct Runtime {
    pub worker: Option<WorkerClient>,
    pub nbd: Vec<NbdProc>,
}

pub struct Session {
    pub id: String,
    pub created: u64,
    pub actor: String,
    pub labels: BTreeMap<String, String>,
    pub holder_prefix: String,
    pub disks: Vec<DiskSpec>,
    /// 不做操作系统识别（打开时由调用方指定，换点重启 appliance 时沿用）
    pub skip_os_inspect: bool,
    /// 工作目录（0700）：nbdkit 套接字、命名管道、libguestfs 临时目录
    pub dir: PathBuf,
    pub meta: std::sync::Mutex<Meta>,
    pub rt: Arc<AsyncMutex<Runtime>>,
    pub canceller: std::sync::Mutex<Option<Canceller>>,
}

/// `state_dir/sessions/<id>.json`：守护进程重启后据此撤销遗留的钉住点、删工作目录
#[derive(Serialize, Deserialize)]
pub struct Record {
    pub id: String,
    pub dir: PathBuf,
    pub pins: Vec<(PathBuf, String)>,
}

#[derive(Serialize)]
pub struct DiskView {
    pub id: String,
    #[serde(rename = "type")]
    pub kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_ns: Option<u64>,
}

#[derive(Serialize)]
pub struct SessionView {
    pub id: String,
    pub created: u64,
    pub last_used: u64,
    pub actor: String,
    pub labels: BTreeMap<String, String>,
    pub state: SessState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub job: Option<String>,
    pub point: PointReq,
    pub disks: Vec<DiskView>,
    pub os: Vec<scrutator_proto::OsInfo>,
    pub filesystems: Vec<scrutator_proto::FsInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mounted: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_seek: Option<SeekInfo>,
}

/// 检查会话参数
pub fn validate(disks: &[DiskSpec], point: &PointReq) -> ApiResult<()> {
    if disks.is_empty() {
        return Err(ApiError::bad_request("no disks"));
    }
    if disks.len() > 16 {
        return Err(ApiError::bad_request("at most 16 disks"));
    }
    let cdp = disks.iter().filter(|d| matches!(d.source, Source::Cdp { .. })).count();
    for d in disks {
        if !matches!(d.source, Source::Cdp { .. }) && d.point.is_some() {
            return Err(ApiError::bad_request(format!("disk {}: point applies only to CDP disks", d.id)));
        }
        if let Source::Cdp { dir } | Source::Image { path: dir, .. } = &d.source {
            if !dir.is_absolute() {
                return Err(ApiError::bad_request(format!("disk {}: path must be absolute", d.id)));
            }
        }
    }
    // 序号只在一条链内有意义
    if matches!(point, PointReq::Seq(_)) && cdp > 1 && disks.iter().any(|d| matches!(d.source, Source::Cdp { .. }) && d.point.is_none()) {
        return Err(ApiError::bad_request("a seq applies to one chain: give each CDP disk its own point, or use time_ns or sync"));
    }
    Ok(())
}

struct Prepared {
    nbd: Vec<NbdProc>,
    resolved: Vec<Option<Resolved>>,
    drives: Vec<Drive>,
}

async fn stop_all(cfg: &Config, nbd: Vec<NbdProc>) {
    for n in nbd {
        n.stop(cfg).await;
    }
}

impl Session {
    pub fn view(&self) -> SessionView {
        let m = self.meta.lock().unwrap_or_else(|e| e.into_inner());
        let disks = self
            .disks
            .iter()
            .zip(m.resolved.iter())
            .map(|(d, r)| DiskView {
                id: d.id.clone(),
                kind: match d.source {
                    Source::Cdp { .. } => "cdp",
                    Source::Image { .. } => "image",
                    Source::Nbd { .. } => "nbd",
                },
                seq: r.map(|r| r.seq),
                time_ns: r.map(|r| r.time_ns),
            })
            .collect();
        SessionView {
            id: self.id.clone(),
            created: self.created,
            last_used: m.last_used,
            actor: self.actor.clone(),
            labels: self.labels.clone(),
            state: m.state.clone(),
            error: m.error.clone(),
            job: m.job.clone(),
            point: m.point,
            disks,
            os: m.launch.os.clone(),
            filesystems: m.launch.filesystems.clone(),
            mounted: m.mounted.as_ref().map(|(fs, mode)| serde_json::json!({ "fs": fs, "mode": mode })),
            last_seek: m.last_seek.clone(),
        }
    }

    pub fn touch(&self) {
        self.meta.lock().unwrap_or_else(|e| e.into_inner()).last_used = now_s();
    }

    pub fn mark_broken(&self, msg: impl Into<String>) {
        let mut m = self.meta.lock().unwrap_or_else(|e| e.into_inner());
        m.state = SessState::Broken;
        m.error = Some(msg.into());
    }

    pub async fn cancel_inflight(&self) {
        let c = self.canceller.lock().unwrap_or_else(|e| e.into_inner()).clone();
        if let Some(c) = c {
            c.cancel().await;
        }
    }

    /// 普通请求：会话被后台任务占用时拒绝
    pub fn check_free(&self) -> ApiResult<()> {
        let m = self.meta.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(j) = &m.job {
            return Err(ApiError::busy(format!("session is used by job {j}")));
        }
        if m.state == SessState::Broken {
            return Err(ApiError::new(
                axum::http::StatusCode::CONFLICT,
                "broken",
                format!("session is broken ({}); seek or close it", m.error.clone().unwrap_or_default()),
            ));
        }
        Ok(())
    }

    fn record_path(cfg: &Config, id: &str) -> PathBuf {
        cfg.sessions_dir().join(format!("{id}.json"))
    }

    fn write_record(&self, cfg: &Config, nbd: &[NbdProc]) {
        let rec = Record {
            id: self.id.clone(),
            dir: self.dir.clone(),
            pins: nbd.iter().flat_map(|n| n.pins.iter().cloned()).collect(),
        };
        let path = Self::record_path(cfg, &self.id);
        let tmp = path.with_extension("tmp");
        let r = serde_json::to_vec(&rec)
            .map_err(std::io::Error::other)
            .and_then(|b| std::fs::write(&tmp, b))
            .and_then(|_| std::fs::rename(&tmp, &path));
        if let Err(e) = r {
            tracing::warn!(session = %self.id, "cannot write session record: {e}");
        }
    }

    /// 各盘在时间点 `point` 上的位置；非 CDP 盘为 None
    pub async fn resolve_all(&self, cfg: &Config, point: PointReq) -> ApiResult<Vec<Option<Resolved>>> {
        let mut out = Vec::with_capacity(self.disks.len());
        for d in &self.disks {
            out.push(match &d.source {
                Source::Cdp { dir } => {
                    let r = source::resolve(cfg, dir, &d.point.unwrap_or(point)).await;
                    Some(r.map_err(|e| ApiError::new(e.status, e.code, format!("disk {}: {}", d.id, e.message)))?)
                }
                _ => None,
            });
        }
        Ok(out)
    }

    /// 在时间点 `point`、代次 `gen` 上准备各盘：CDP 盘解析位置并起 nbdkit（钉住新点）
    async fn prepare(&self, cfg: &Config, point: PointReq, gen: u32) -> ApiResult<Prepared> {
        let resolved = self.resolve_all(cfg, point).await?;
        let mut p = Prepared { nbd: Vec::new(), resolved, drives: Vec::new() };
        let holder = |i: usize| format!("{}-{}-{i}-g{gen}", self.holder_prefix, self.id);
        let nbd = |socket: &Path, export: String, writable: bool| Drive::Nbd {
            socket: socket.to_string_lossy().into_owned(),
            export,
            writable,
        };
        // 可换点：全部 CDP 盘由一个 nbdkit 导出
        let shared = self.dir.join(format!("cdp-g{gen}.sock"));
        if cfg.fast_seek {
            let mut list = Vec::new();
            for (i, d) in self.disks.iter().enumerate() {
                if let (Source::Cdp { dir }, Some(r)) = (&d.source, &p.resolved[i]) {
                    let export = source::export_name(i);
                    list.push(source::SessionDisk { export, dir: dir.clone(), seq: r.seq, holder: holder(i) });
                }
            }
            if !list.is_empty() {
                p.nbd.push(source::spawn_session(cfg, &list, &self.dir, &shared).await?);
            }
        }
        for (i, d) in self.disks.iter().enumerate() {
            let drive = match &d.source {
                Source::Cdp { .. } if cfg.fast_seek => nbd(&shared, source::export_name(i), true),
                Source::Cdp { dir } => {
                    let seq = p.resolved[i].map(|r| r.seq).unwrap_or(0);
                    let sock = self.dir.join(format!("d{i}-g{gen}.sock"));
                    match source::spawn_nbdkit(cfg, dir, seq, &holder(i), &sock).await {
                        Ok(n) => p.nbd.push(n),
                        Err(e) => {
                            stop_all(cfg, std::mem::take(&mut p.nbd)).await;
                            return Err(ApiError::new(e.status, e.code, format!("disk {}: {}", d.id, e.message)));
                        }
                    }
                    nbd(&sock, String::new(), false)
                }
                Source::Image { path, format } => {
                    Drive::File { path: path.to_string_lossy().into_owned(), format: format.clone() }
                }
                Source::Nbd { socket, export } => nbd(socket, export.clone(), false),
            };
            p.drives.push(drive);
        }
        Ok(p)
    }

    async fn launch(&self, cfg: &Config, drives: Vec<Drive>, gen: u32) -> ApiResult<(WorkerClient, LaunchResult)> {
        let unit = format!("scrutator-worker-{}-g{gen}", self.id);
        let mut w = WorkerClient::spawn(cfg, &unit)
            .map_err(|e| ApiError::internal(format!("cannot start worker {}: {e}", cfg.worker_bin.display())))?;
        let tmp = self.dir.join("tmp");
        let _ = std::fs::create_dir_all(&tmp);
        let req = LaunchReq {
            drives,
            memsize_mb: Some(cfg.appliance.memsize_mb),
            smp: Some(cfg.appliance.smp),
            tmpdir: Some(tmp.to_string_lossy().into_owned()),
            appliance_path: cfg.appliance.path.clone(),
            backend: cfg.appliance.backend.clone(),
            skip_os_inspect: self.skip_os_inspect,
        };
        let r = w.call(Op::Launch(req), Some(Duration::from_secs(cfg.launch_timeout_s))).await;
        match r {
            Ok(v) => {
                let lr: LaunchResult =
                    serde_json::from_value(v).map_err(|e| ApiError::internal(format!("bad launch result: {e}")))?;
                Ok((w, lr))
            }
            Err(e) => {
                w.shutdown().await;
                Err(e.into())
            }
        }
    }

    /// 第一次打开
    pub async fn start(&self, cfg: &Config) -> ApiResult<()> {
        let point = self.meta.lock().unwrap_or_else(|e| e.into_inner()).point;
        let mut rt = self.rt.lock().await;
        let p = self.prepare(cfg, point, 0).await?;
        self.write_record(cfg, &p.nbd);
        match self.launch(cfg, p.drives, 0).await {
            Ok((w, lr)) => {
                *self.canceller.lock().unwrap_or_else(|e| e.into_inner()) = Some(w.canceller());
                rt.worker = Some(w);
                rt.nbd = p.nbd;
                let mut m = self.meta.lock().unwrap_or_else(|e| e.into_inner());
                m.resolved = p.resolved;
                m.launch = lr;
                m.last_used = now_s();
                Ok(())
            }
            Err(e) => {
                stop_all(cfg, p.nbd).await;
                Err(e)
            }
        }
    }

    /// 换时间点。调用方已确认会话未被别的任务占用（或就是占用它的任务）。
    pub async fn seek(&self, cfg: &Config, point: PointReq) -> ApiResult<()> {
        let mut rt = self.rt.lock().await;
        self.seek_locked(cfg, &mut rt, point).await
    }

    fn seek_done(&self, method: &'static str, started: Instant, reason: Option<String>) {
        let secs = started.elapsed().as_secs_f64();
        let mut m = self.meta.lock().unwrap_or_else(|e| e.into_inner());
        m.last_seek = Some(SeekInfo { method, secs, reason });
        m.last_used = now_s();
    }

    /// 给控制口的 `seek` 命令：全部 CDP 盘一起换
    fn seek_command(resolved: &[Option<Resolved>]) -> String {
        let mut line = String::from("seek");
        for (i, r) in resolved.iter().enumerate() {
            if let Some(r) = r {
                line.push_str(&format!(" {} {}", source::export_name(i), r.seq));
            }
        }
        line
    }

    /// appliance 不重启，把盘的内容换到 `point`
    async fn fast_seek(&self, cfg: &Config, rt: &mut Runtime, point: PointReq) -> Result<(), FastError> {
        let timeout = Duration::from_secs(cfg.op_timeout_s);
        let failed = |moved: bool| move |message: String| FastError::Failed { message, moved };
        let text = |e: crate::worker::CallError| ApiError::from(e).message;
        // 先把时间点解析好：给错了就什么都不动
        let resolved = self.resolve_all(cfg, point).await.map_err(FastError::Refused)?;
        let gone = || failed(false)("the session has no worker or export".to_string());
        let w = rt.worker.as_mut().ok_or_else(gone)?;
        let ctl = rt.nbd.iter().find_map(|n| n.control.clone()).ok_or_else(gone)?;
        w.call(Op::Suspend, Some(timeout)).await.map_err(text).map_err(failed(false))?;
        // 超时的话不知道换没换，按换了算
        source::control(&ctl, &Self::seek_command(&resolved), timeout).await.map_err(failed(true))?;
        let v = w.call(Op::Resume, Some(timeout)).await.map_err(text).map_err(failed(true))?;
        let r: ResumeResult = serde_json::from_value(v).map_err(|e| failed(true)(e.to_string()))?;
        let mut m = self.meta.lock().unwrap_or_else(|e| e.into_inner());
        m.point = point;
        m.resolved = resolved;
        m.mounted = None;
        m.launch.filesystems = r.filesystems;
        if let Some(os) = r.os {
            m.launch.os = os;
        }
        Ok(())
    }

    /// 预先在 `[from, to]` 上建索引快照，之后在这个范围里来回换点更快。做不成不影响换点。
    pub async fn prepare_range(&self, cfg: &Config, rt: &mut Runtime, disk: usize, from: u64, to: u64) {
        let Some(ctl) = rt.nbd.iter().find_map(|n| n.control.clone()) else { return };
        let line = format!("prepare {} {from} {to} 32", source::export_name(disk));
        if let Err(e) = source::control(&ctl, &line, Duration::from_secs(cfg.op_timeout_s)).await {
            tracing::debug!(session = %self.id, "prepare: {e}");
        }
    }

    pub async fn seek_locked(&self, cfg: &Config, rt: &mut Runtime, point: PointReq) -> ApiResult<()> {
        let started = Instant::now();
        let mut reason = None;
        let ready = self.meta.lock().unwrap_or_else(|e| e.into_inner()).state == SessState::Ready;
        if ready && rt.worker.is_some() && rt.nbd.iter().any(|n| n.control.is_some()) {
            match self.fast_seek(cfg, rt, point).await {
                Ok(()) => {
                    self.seek_done("fast", started, None);
                    return Ok(());
                }
                Err(FastError::Refused(e)) => return Err(e),
                Err(FastError::Failed { message, moved }) => {
                    tracing::warn!(session = %self.id, "fast seek failed, restarting the appliance: {message}");
                    self.meta.lock().unwrap_or_else(|e| e.into_inner()).mounted = None;
                    reason = Some((message, moved));
                }
            }
        }
        let gen = self.meta.lock().unwrap_or_else(|e| e.into_inner()).gen + 1;
        // 先在新位置起 nbdkit：失败时旧的一套原样保留
        let p = match self.prepare(cfg, point, gen).await {
            Ok(p) => p,
            Err(e) => {
                // 快速换点把 appliance 停在一半：盘没动过就恢复原状，否则只能重开
                if let Some((why, moved)) = &reason {
                    let timeout = Some(Duration::from_secs(cfg.op_timeout_s));
                    let back = match rt.worker.as_mut() {
                        Some(w) if !moved => w.call(Op::Resume, timeout).await.is_ok(),
                        _ => false,
                    };
                    if !back {
                        self.mark_broken(format!("{why}; then: {}", e.message));
                    }
                }
                return Err(e);
            }
        };
        let reason = reason.map(|r| r.0);
        *self.canceller.lock().unwrap_or_else(|e| e.into_inner()) = None;
        if let Some(w) = rt.worker.take() {
            w.shutdown().await;
        }
        stop_all(cfg, std::mem::take(&mut rt.nbd)).await;
        rt.nbd = p.nbd;
        self.write_record(cfg, &rt.nbd);
        {
            let mut m = self.meta.lock().unwrap_or_else(|e| e.into_inner());
            m.gen = gen;
            m.point = point;
            m.resolved = p.resolved;
            m.mounted = None;
            m.last_used = now_s();
        }
        match self.launch(cfg, p.drives, gen).await {
            Ok((w, lr)) => {
                *self.canceller.lock().unwrap_or_else(|e| e.into_inner()) = Some(w.canceller());
                rt.worker = Some(w);
                let mut m = self.meta.lock().unwrap_or_else(|e| e.into_inner());
                m.launch = lr;
                m.state = SessState::Ready;
                m.error = None;
                drop(m);
                self.seek_done("restart", started, reason);
                Ok(())
            }
            Err(e) => {
                self.mark_broken(e.message.clone());
                Err(e)
            }
        }
    }

    /// 在已持有运行时锁的情况下调用工作进程
    pub async fn call_locked(&self, cfg: &Config, rt: &mut Runtime, op: Op) -> ApiResult<serde_json::Value> {
        let w = rt.worker.as_mut().ok_or_else(|| ApiError::busy("session has no worker; seek or reopen it"))?;
        let mount_fs = match &op {
            Op::Mount { fs } => Some(fs.clone()),
            _ => None,
        };
        let r = w.call(op, Some(Duration::from_secs(cfg.op_timeout_s))).await;
        self.touch();
        match r {
            Ok(v) => {
                if let Some(fs) = mount_fs {
                    let mode = v.get("mode").and_then(|m| m.as_str()).unwrap_or("").to_string();
                    self.meta.lock().unwrap_or_else(|e| e.into_inner()).mounted = Some((fs, mode));
                }
                Ok(v)
            }
            Err(crate::worker::CallError::Dead(msg)) => {
                self.mark_broken(msg.clone());
                Err(crate::worker::CallError::Dead(msg).into())
            }
            Err(e) => Err(e.into()),
        }
    }

    pub async fn call(&self, cfg: &Config, op: Op) -> ApiResult<serde_json::Value> {
        let mut rt = self.rt.lock().await;
        self.call_locked(cfg, &mut rt, op).await
    }

    /// 关闭：打断在途请求，关工作进程和 nbdkit（撤钉住点），删工作目录和记录
    pub async fn close(&self, cfg: &Config) {
        let c = self.canceller.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(c) = c {
            c.cancel().await;
        }
        let mut rt = self.rt.lock().await;
        if let Some(w) = rt.worker.take() {
            w.shutdown().await;
        }
        stop_all(cfg, std::mem::take(&mut rt.nbd)).await;
        let _ = std::fs::remove_dir_all(&self.dir);
        let _ = std::fs::remove_file(Self::record_path(cfg, &self.id));
    }

    /// 会话里的 CDP 盘：第几块盘、链目录
    pub fn cdp_disks(&self) -> Vec<(usize, &Path)> {
        self.disks
            .iter()
            .enumerate()
            .filter_map(|(i, d)| match &d.source {
                Source::Cdp { dir } => Some((i, dir.as_path())),
                _ => None,
            })
            .collect()
    }
}

/// 守护进程启动时：撤销上次遗留的钉住点、停掉残留的 worker scope、删遗留的工作目录。
/// 单次 unpin 限时 5 秒，避免备份池暂不可达时阻塞守护进程启动。
pub async fn cleanup_stale(cfg: &Config) {
    let dir = cfg.sessions_dir();
    let Ok(rd) = std::fs::read_dir(&dir) else { return };
    for e in rd.flatten() {
        let path = e.path();
        if path.extension().and_then(|x| x.to_str()) != Some("json") {
            let _ = std::fs::remove_file(&path);
            continue;
        }
        match std::fs::read(&path).ok().and_then(|b| serde_json::from_slice::<Record>(&b).ok()) {
            Some(rec) => {
                if cfg.scope.enabled {
                    stop_stale_scopes(&rec.id).await;
                }
                for (chain, holder) in &rec.pins {
                    if tokio::time::timeout(Duration::from_secs(5), source::unpin(cfg, chain, holder))
                        .await
                        .is_err()
                    {
                        tracing::warn!(session = %rec.id, holder = %holder, "stale unpin timed out during startup");
                    }
                }
                if rec.dir.starts_with(&cfg.work_dir) {
                    let _ = std::fs::remove_dir_all(&rec.dir);
                }
                tracing::info!(session = %rec.id, pins = rec.pins.len(), "cleaned up a stale session");
            }
            None => tracing::warn!(path = %path.display(), "unreadable session record removed"),
        }
        let _ = std::fs::remove_file(&path);
    }
    // 没有记录的工作目录也删掉
    if let Ok(rd) = std::fs::read_dir(&cfg.work_dir) {
        for e in rd.flatten() {
            let _ = std::fs::remove_dir_all(e.path());
        }
    }
}

async fn stop_stale_scopes(session_id: &str) {
    let pattern = format!("scrutator-worker-{session_id}-g*.scope");
    let Ok(mut child) = tokio::process::Command::new("systemctl")
        .args(["stop", "--no-block", &pattern])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
    else {
        return;
    };
    if tokio::time::timeout(Duration::from_secs(5), child.wait()).await.is_err() {
        let _ = child.start_kill();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cdp(id: &str) -> DiskSpec {
        DiskSpec { id: id.into(), source: Source::Cdp { dir: "/pool/a".into() }, point: None }
    }

    #[test]
    fn seq_needs_one_chain() {
        assert!(validate(&[cdp("vda")], &PointReq::Seq(5)).is_ok());
        assert!(validate(&[cdp("vda"), cdp("vdb")], &PointReq::Seq(5)).is_err());
        assert!(validate(&[cdp("vda"), cdp("vdb")], &PointReq::TimeNs(5)).is_ok());
        let mut a = cdp("vda");
        a.point = Some(PointReq::Seq(1));
        let mut b = cdp("vdb");
        b.point = Some(PointReq::Seq(2));
        assert!(validate(&[a, b], &PointReq::Seq(5)).is_ok());
    }

    #[test]
    fn seek_moves_all_cdp_disks_at_once() {
        let r = |seq| Some(Resolved { seq, time_ns: 0 });
        assert_eq!(Session::seek_command(&[r(5), None, r(9)]), "seek d0 5 d2 9");
    }

    #[test]
    fn point_only_on_cdp() {
        let d = DiskSpec {
            id: "x".into(),
            source: Source::Image { path: "/img".into(), format: None },
            point: Some(PointReq::Latest),
        };
        assert!(validate(&[d], &PointReq::Latest).is_err());
        let rel = DiskSpec { id: "y".into(), source: Source::Cdp { dir: "rel".into() }, point: None };
        assert!(validate(&[rel], &PointReq::Latest).is_err());
    }
}
