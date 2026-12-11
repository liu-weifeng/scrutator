//! 会话：一组盘、一个时间点、一个工作进程（一个 appliance）。
//!
//! 换时间点（seek）在这一版是"先在新位置起 nbdkit（先钉新点）→ 关旧工作进程和旧 nbdkit（撤旧点）→
//! 起新工作进程"。不重启 appliance 的换点要等原型验证（设计 §4.3、§10 第 2 项）。

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use scrutator_proto::{Drive, LaunchReq, LaunchResult, Op};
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
            pins: nbd.iter().map(|n| (n.dir.clone(), n.holder.clone())).collect(),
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

    /// 在时间点 `point`、代次 `gen` 上准备各盘：CDP 盘解析位置并起 nbdkit（钉住新点）
    async fn prepare(&self, cfg: &Config, point: PointReq, gen: u32) -> ApiResult<Prepared> {
        let mut p = Prepared { nbd: Vec::new(), resolved: Vec::new(), drives: Vec::new() };
        for (i, d) in self.disks.iter().enumerate() {
            let r: ApiResult<()> = async {
                match &d.source {
                    Source::Cdp { dir } => {
                        let pt = d.point.unwrap_or(point);
                        let res = source::resolve(cfg, dir, &pt).await?;
                        let holder = format!("{}-{}-{i}-g{gen}", self.holder_prefix, self.id);
                        let sock = self.dir.join(format!("d{i}-g{gen}.sock"));
                        let n = source::spawn_nbdkit(cfg, dir, res.seq, &holder, &sock).await?;
                        p.drives.push(Drive::Nbd { socket: sock.to_string_lossy().into_owned(), export: String::new() });
                        p.nbd.push(n);
                        p.resolved.push(Some(res));
                    }
                    Source::Image { path, format } => {
                        p.drives.push(Drive::File { path: path.to_string_lossy().into_owned(), format: format.clone() });
                        p.resolved.push(None);
                    }
                    Source::Nbd { socket, export } => {
                        p.drives.push(Drive::Nbd { socket: socket.to_string_lossy().into_owned(), export: export.clone() });
                        p.resolved.push(None);
                    }
                }
                Ok(())
            }
            .await;
            if let Err(e) = r {
                stop_all(cfg, std::mem::take(&mut p.nbd)).await;
                return Err(ApiError::new(e.status, e.code, format!("disk {}: {}", d.id, e.message)));
            }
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

    pub async fn seek_locked(&self, cfg: &Config, rt: &mut Runtime, point: PointReq) -> ApiResult<()> {
        let gen = self.meta.lock().unwrap_or_else(|e| e.into_inner()).gen + 1;
        // 先在新位置起 nbdkit：失败时旧的一套原样保留
        let p = self.prepare(cfg, point, gen).await?;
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

    /// 只有一块 CDP 盘时返回它的链目录（文件历史二分要求如此）
    pub fn single_cdp_dir(&self) -> Option<&Path> {
        let mut it = self.disks.iter().filter_map(|d| match &d.source {
            Source::Cdp { dir } => Some(dir.as_path()),
            _ => None,
        });
        let first = it.next()?;
        if it.next().is_some() {
            None
        } else {
            Some(first)
        }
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
