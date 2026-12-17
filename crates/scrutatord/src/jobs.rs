//! 后台任务（设计 §5.3、§5.4）：
//! - `bisect`：给出判断条件和一好一坏两个时间点，找到条件成立与不成立相邻的两个可选点；
//! - `history`：按文件现在占用的磁盘块，查它在哪些时候被写过（ext 系列与 XFS）；
//! - `diff`：一个目录在两个时间点之间的差别；
//! - `find`：按名字查找。
//!
//! 任务执行期间会话被占用（普通请求返回 busy）。二分结束后会话停在"好"的那一侧，对比结束后回到原来的时间点。

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use scrutator_proto::{BlocksResult, Entry, GuestBytes, ListResult, Op, ReadResult, StatResult};
use serde::{Deserialize, Serialize};

use crate::app::App;
use crate::error::{ApiError, ApiResult};
use crate::session::{now_s, random_hex, Runtime, Session};
use crate::source::{self, ClusterRow, PointReq, Selectable};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Predicate {
    /// 文件存在
    Exists,
    /// 文件大小等于
    SizeEq { size: i64 },
    /// 文件内容的 SHA-256 等于（十六进制）
    Sha256 { value: String },
    /// 文件内容包含这段文字（按 UTF-8 字节比较）；只读前 max_bytes 字节，默认 64 MiB
    Contains { text: String, #[serde(default)] max_bytes: Option<u64> },
}

#[derive(Clone, Debug, Deserialize)]
pub struct BisectReq {
    pub fs: GuestBytes,
    pub path: GuestBytes,
    pub predicate: Predicate,
    /// 条件成立的时间点
    pub good: PointReq,
    /// 条件不成立的时间点（早于或晚于 good 都可以）
    pub bad: PointReq,
    /// 多块 CDP 盘时怎么推进
    #[serde(default)]
    pub over: Over,
}

/// 一块 CDP 盘时按序号二分，不看这一项
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Over {
    /// 按时间。各盘取同一时刻，适合只在一块盘上的文件系统
    #[default]
    Time,
    /// 只在各盘共有的同步点里找。文件系统跨多块盘时用它
    Sync,
}

#[derive(Clone, Debug, Deserialize)]
pub struct HistoryReq {
    pub fs: GuestBytes,
    pub path: GuestBytes,
    /// 默认从最早的记录起
    #[serde(default)]
    pub from: Option<PointReq>,
    #[serde(default)]
    pub to: PointReq,
    /// 相隔不到这么久的写算一簇
    #[serde(default = "default_cluster_ms")]
    pub cluster_ms: u64,
    /// 多久没有写算空闲
    #[serde(default = "default_gap_ms")]
    pub gap_ms: u64,
}

fn default_cluster_ms() -> u64 {
    5000
}

fn default_gap_ms() -> u64 {
    200
}

#[derive(Clone, Debug, Deserialize)]
pub struct DiffReq {
    pub fs: GuestBytes,
    pub dir: GuestBytes,
    pub a: PointReq,
    pub b: PointReq,
    #[serde(default = "default_depth")]
    pub max_depth: u32,
    /// 每一侧最多看多少项
    #[serde(default = "default_entries")]
    pub max_entries: usize,
}

#[derive(Clone, Debug, Deserialize)]
pub struct FindReq {
    pub fs: GuestBytes,
    pub dir: GuestBytes,
    /// 名字，可以用 `*` 和 `?`
    pub name: GuestBytes,
    /// 只对 ASCII 字母有效
    #[serde(default)]
    pub ignore_case: bool,
    #[serde(default = "default_depth")]
    pub max_depth: u32,
    #[serde(default = "default_entries")]
    pub max_entries: usize,
    /// 最多返回多少个结果
    #[serde(default = "default_results")]
    pub limit: usize,
}

fn default_depth() -> u32 {
    16
}

fn default_entries() -> usize {
    100_000
}

fn default_results() -> usize {
    1000
}

const MAX_DEPTH: u32 = 64;
const MAX_ENTRIES: usize = 500_000;
const MAX_RESULTS: usize = 10_000;
/// 一次历史查询最多列多少条写
const MAX_CHANGES: u64 = 100_000;

#[derive(Clone, Debug)]
pub enum JobReq {
    Bisect(BisectReq),
    History(HistoryReq),
    Diff(DiffReq),
    Find(FindReq),
}

impl JobReq {
    fn kind(&self) -> &'static str {
        match self {
            JobReq::Bisect(_) => "bisect",
            JobReq::History(_) => "history",
            JobReq::Diff(_) => "diff",
            JobReq::Find(_) => "find",
        }
    }

    /// 审计里记的内容
    fn detail(&self) -> serde_json::Value {
        match self {
            JobReq::Bisect(r) => serde_json::json!({ "fs": r.fs, "path": r.path, "predicate": r.predicate }),
            JobReq::History(r) => serde_json::json!({ "fs": r.fs, "path": r.path }),
            JobReq::Diff(r) => serde_json::json!({ "fs": r.fs, "dir": r.dir, "a": r.a, "b": r.b }),
            JobReq::Find(r) => serde_json::json!({ "fs": r.fs, "dir": r.dir, "name": r.name }),
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct Step {
    pub point: PointReq,
    /// 第一块 CDP 盘的位置
    pub seq: u64,
    pub time_ns: u64,
    pub value: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    pub secs: f64,
}

#[derive(Clone, Debug, Serialize)]
pub struct JobView {
    pub id: String,
    pub session: String,
    pub kind: &'static str,
    /// running / done / failed / cancelled
    pub status: String,
    pub started: u64,
    pub finished: Option<u64>,
    pub steps: Vec<Step>,
    /// 已经看过的目录项数（对比、查找）
    pub visited: u64,
    pub result: Option<serde_json::Value>,
    pub error: Option<String>,
}

pub struct Job {
    pub view: std::sync::Mutex<JobView>,
    pub cancel: AtomicBool,
}

impl Job {
    fn check(&self) -> ApiResult<()> {
        if self.cancel.load(Ordering::SeqCst) {
            return Err(ApiError::new(axum::http::StatusCode::CONFLICT, "cancelled", "cancelled"));
        }
        Ok(())
    }

    /// 等到任务被取消
    async fn cancelled(&self) -> ApiError {
        loop {
            if let Err(e) = self.check() {
                return e;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    fn push(&self, s: &Step) {
        self.view.lock().unwrap_or_else(|e| e.into_inner()).steps.push(s.clone());
    }
}

#[derive(Default)]
pub struct Jobs {
    map: std::sync::Mutex<HashMap<String, Arc<Job>>>,
}

impl Jobs {
    pub fn get(&self, id: &str) -> Option<Arc<Job>> {
        self.map.lock().unwrap_or_else(|e| e.into_inner()).get(id).cloned()
    }

    /// 结束超过一小时的任务记录删掉
    pub fn expire(&self) {
        let cutoff = now_s().saturating_sub(3600);
        self.map
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|_, j| j.view.lock().unwrap_or_else(|e| e.into_inner()).finished.map(|f| f > cutoff).unwrap_or(true));
    }
}

/// 在当前挂载点上判断条件
async fn evaluate(app: &App, sess: &Session, rt: &mut Runtime, req: &BisectReq) -> (bool, Option<String>) {
    let cfg = &app.cfg;
    if let Err(e) = sess.call_locked(cfg, rt, Op::Mount { fs: req.fs.clone() }).await {
        return (false, Some(format!("filesystem not mountable here: {}", e.message)));
    }
    let stat = match sess.call_locked(cfg, rt, Op::Stat { fs: req.fs.clone(), path: req.path.clone() }).await {
        Ok(v) => match serde_json::from_value::<StatResult>(v) {
            Ok(s) => s.stat,
            Err(e) => return (false, Some(e.to_string())),
        },
        Err(e) if e.code == "not_found" => return (false, Some("file does not exist".into())),
        Err(e) => return (false, Some(e.message)),
    };
    match &req.predicate {
        Predicate::Exists => (true, None),
        Predicate::SizeEq { size } => (stat.size == *size, None),
        Predicate::Sha256 { value } => {
            if stat.ftype != "file" {
                return (false, Some("not a regular file".into()));
            }
            match sess.call_locked(cfg, rt, Op::Checksum { fs: req.fs.clone(), path: req.path.clone(), kind: "sha256".into() }).await {
                Ok(v) => {
                    let got = v.get("value").and_then(|x| x.as_str()).unwrap_or("").to_ascii_lowercase();
                    (got == value.to_ascii_lowercase(), None)
                }
                Err(e) => (false, Some(e.message)),
            }
        }
        Predicate::Contains { text, max_bytes } => {
            if stat.ftype != "file" {
                return (false, Some("not a regular file".into()));
            }
            let needle = text.as_bytes();
            if needle.is_empty() {
                return (true, None);
            }
            let limit = max_bytes.unwrap_or(64 << 20);
            let chunk: u32 = 1 << 20;
            let mut carry: Vec<u8> = Vec::new();
            let mut off = 0u64;
            while off < limit {
                let r = sess
                    .call_locked(cfg, rt, Op::Read { fs: req.fs.clone(), path: req.path.clone(), offset: off, len: chunk })
                    .await;
                let rr: ReadResult = match r.and_then(|v| serde_json::from_value(v).map_err(|e| ApiError::internal(e.to_string()))) {
                    Ok(x) => x,
                    Err(e) => return (false, Some(e.message)),
                };
                let data = B64.decode(rr.data.as_bytes()).unwrap_or_default();
                carry.extend_from_slice(&data);
                if contains(&carry, needle) {
                    return (true, None);
                }
                // 只留可能跨块的尾巴
                let keep = needle.len().saturating_sub(1).min(carry.len());
                carry.drain(..carry.len() - keep);
                off += data.len() as u64;
                if rr.eof || data.is_empty() {
                    return (false, None);
                }
            }
            (false, Some(format!("only the first {limit} bytes were searched")))
        }
    }
}

fn contains(hay: &[u8], needle: &[u8]) -> bool {
    hay.windows(needle.len()).any(|w| w == needle)
}

async fn probe(app: &App, sess: &Session, rt: &mut Runtime, req: &BisectReq, point: PointReq) -> ApiResult<Step> {
    let t = Instant::now();
    sess.seek_locked(&app.cfg, rt, point).await?;
    let at = sess.meta.lock().unwrap_or_else(|e| e.into_inner()).resolved.iter().flatten().next().copied();
    let (value, note) = evaluate(app, sess, rt, req).await;
    let (seq, time_ns) = at.map(|r| (r.seq, r.time_ns)).unwrap_or((0, 0));
    Ok(Step { point, seq, time_ns, value, note, secs: t.elapsed().as_secs_f64() })
}

/// 开始一个任务
pub async fn start(app: Arc<App>, sess: Arc<Session>, req: JobReq, actor: String) -> ApiResult<Arc<Job>> {
    let needs_cdp = !matches!(req, JobReq::Find(_));
    if needs_cdp && sess.cdp_disks().is_empty() {
        return Err(ApiError::bad_request("this needs a CDP disk in the session"));
    }
    if matches!(req, JobReq::Bisect(_) | JobReq::Diff(_)) && sess.disks.iter().any(|d| d.point.is_some()) {
        return Err(ApiError::bad_request("not available in a session with per-disk points"));
    }
    if let JobReq::Diff(r) = &req {
        let seq = matches!(r.a, PointReq::Seq(_)) || matches!(r.b, PointReq::Seq(_));
        if seq && sess.cdp_disks().len() > 1 {
            return Err(ApiError::bad_request("a seq applies to one chain: use time_ns or sync"));
        }
    }
    let id = random_hex(8);
    {
        let mut m = sess.meta.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(j) = &m.job {
            return Err(ApiError::busy(format!("session is used by job {j}")));
        }
        m.job = Some(id.clone());
    }
    let kind = req.kind();
    let job = Arc::new(Job {
        view: std::sync::Mutex::new(JobView {
            id: id.clone(),
            session: sess.id.clone(),
            kind,
            status: "running".into(),
            started: now_s(),
            finished: None,
            steps: Vec::new(),
            visited: 0,
            result: None,
            error: None,
        }),
        cancel: AtomicBool::new(false),
    });
    app.jobs.map.lock().unwrap_or_else(|e| e.into_inner()).insert(id.clone(), job.clone());
    let detail = serde_json::json!({ "job": id, "request": req.detail() });
    app.audit.log(&actor, Some(&sess.id), &format!("{kind}_start"), detail);

    let j = job.clone();
    tokio::spawn(async move {
        let r = match &req {
            JobReq::Bisect(r) => run_bisect(&app, &sess, &j, r).await,
            JobReq::History(r) => run_history(&app, &sess, &j, r).await,
            JobReq::Diff(r) => run_diff(&app, &sess, &j, r).await,
            JobReq::Find(r) => run_find(&app, &sess, &j, r).await,
        };
        {
            let mut v = j.view.lock().unwrap_or_else(|e| e.into_inner());
            v.finished = Some(now_s());
            match r {
                Ok(result) => {
                    v.status = "done".into();
                    v.result = Some(result);
                }
                Err(e) if j.cancel.load(Ordering::SeqCst) => {
                    v.status = "cancelled".into();
                    v.error = Some(e.message);
                }
                Err(e) => {
                    v.status = "failed".into();
                    v.error = Some(e.message);
                }
            }
        }
        sess.meta.lock().unwrap_or_else(|e| e.into_inner()).job = None;
        sess.touch();
        let v = j.view.lock().unwrap_or_else(|e| e.into_inner()).clone();
        // 二分的结果很短，其余的可能有上万项，只记概要
        let result = if kind == "bisect" { v.result } else { None };
        let detail = serde_json::json!({
            "job": v.id, "status": v.status, "steps": v.steps.len(), "visited": v.visited, "result": result,
        });
        app.audit.log(&actor, Some(&sess.id), &format!("{kind}_end"), detail);
    });
    Ok(job)
}

// ---------------------------------------------------------------------------
// 二分
// ---------------------------------------------------------------------------

/// 二分的一端：它在轴上的位置，以及各盘在那里的序号
#[derive(Clone, Debug)]
struct Mark {
    key: u64,
    seqs: Vec<Option<u64>>,
}

/// 沿什么推进
enum Axis {
    /// 一条链的序号
    Seq(Selectable),
    /// 时间（纳秒）
    Time,
    /// 各盘共有的同步点，`(编号, 时间)`，按时间升序；位置是下标
    Sync(Vec<(u64, u64)>),
}

impl Axis {
    /// lo 与 hi 之间取一个点；没有时两端已经相邻
    async fn middle(
        &self,
        app: &App,
        sess: &Session,
        job: &Job,
        lo: &mut Mark,
        hi: &mut Mark,
    ) -> ApiResult<Option<(Mark, PointReq)>> {
        match self {
            Axis::Seq(sel) => {
                Ok(sel.midpoint(lo.key, hi.key).map(|s| (Mark { key: s, seqs: vec![Some(s)] }, PointReq::Seq(s))))
            }
            Axis::Sync(list) => {
                if hi.key <= lo.key + 1 {
                    return Ok(None);
                }
                let i = lo.key + (hi.key - lo.key) / 2;
                Ok(Some((Mark { key: i, seqs: Vec::new() }, PointReq::Sync(list[i as usize].0))))
            }
            Axis::Time => loop {
                if hi.key <= lo.key + 1 {
                    return Ok(None);
                }
                job.check()?;
                let key = lo.key + (hi.key - lo.key) / 2;
                let seqs = seqs_at(app, sess, PointReq::TimeNs(key)).await?.0;
                // 与一端是同一批写：内容一样，不用换过去看
                if seqs == lo.seqs {
                    lo.key = key;
                } else if seqs == hi.seqs {
                    hi.key = key;
                } else {
                    return Ok(Some((Mark { key, seqs }, PointReq::TimeNs(key))));
                }
            },
        }
    }
}

/// 各盘在某个时间点的序号，以及其中最晚的时间
async fn seqs_at(app: &App, sess: &Session, point: PointReq) -> ApiResult<(Vec<Option<u64>>, u64)> {
    let r = sess.resolve_all(&app.cfg, point).await?;
    let time = r.iter().flatten().map(|x| x.time_ns).max().unwrap_or(0);
    Ok((r.iter().map(|x| x.map(|x| x.seq)).collect(), time))
}

async fn run_bisect(app: &App, sess: &Session, job: &Job, req: &BisectReq) -> ApiResult<serde_json::Value> {
    let cfg = &app.cfg;
    let disks: Vec<(usize, PathBuf)> = sess.cdp_disks().into_iter().map(|(i, d)| (i, d.to_path_buf())).collect();
    let mut points = Vec::with_capacity(disks.len());
    for (_, dir) in &disks {
        points.push(source::points(cfg, dir).await?);
    }
    let single = disks.len() == 1;
    let axis = match req.over {
        _ if single => Axis::Seq(Selectable::from_points(&points[0])),
        Over::Time => Axis::Time,
        Over::Sync => Axis::Sync(source::common_syncs(&points)),
    };
    let mut ends = Vec::with_capacity(2);
    for p in [req.good, req.bad] {
        ends.push(match &axis {
            Axis::Seq(_) => {
                let s = source::resolve(cfg, &disks[0].1, &p).await?.seq;
                (Mark { key: s, seqs: vec![Some(s)] }, PointReq::Seq(s))
            }
            Axis::Time => {
                let (seqs, last) = seqs_at(app, sess, p).await?;
                let t = if let PointReq::TimeNs(t) = p { t } else { last };
                // 换成按时间表示之后，各盘的位置以时间为准
                let seqs = if matches!(p, PointReq::TimeNs(_)) {
                    seqs
                } else {
                    seqs_at(app, sess, PointReq::TimeNs(t)).await?.0
                };
                (Mark { key: t, seqs }, PointReq::TimeNs(t))
            }
            Axis::Sync(list) => {
                let t = match p {
                    PointReq::Sync(id) => list.iter().find(|x| x.0 == id).map(|x| x.1),
                    _ => Some(seqs_at(app, sess, p).await?.1),
                };
                let i = t.and_then(|t| list.partition_point(|x| x.1 <= t).checked_sub(1));
                let i = i.ok_or_else(|| ApiError::bad_request("no sync point shared by all disks at or before that point"))?;
                (Mark { key: i as u64, seqs: Vec::new() }, PointReq::Sync(list[i].0))
            }
        });
    }
    let (bad, good) = (ends.pop(), ends.pop());
    let (Some((mut good, good_at)), Some((mut bad, bad_at))) = (good, bad) else {
        return Err(ApiError::internal("bisect ends"));
    };
    if good.key == bad.key || (!good.seqs.is_empty() && good.seqs == bad.seqs) {
        return Err(ApiError::bad_request("good and bad resolve to the same point"));
    }
    let mut rt = sess.rt.lock().await;

    let mut good_step = probe(app, sess, &mut rt, req, good_at).await?;
    job.push(&good_step);
    if !good_step.value {
        return Err(ApiError::bad_request(format!(
            "the condition does not hold at the good point (seq {}){}",
            good_step.seq,
            good_step.note.as_deref().map(|n| format!(": {n}")).unwrap_or_default()
        )));
    }
    job.check()?;
    let mut bad_step = probe(app, sess, &mut rt, req, bad_at).await?;
    job.push(&bad_step);
    if bad_step.value {
        return Err(ApiError::bad_request(format!("the condition still holds at the bad point (seq {})", bad_step.seq)));
    }
    if single {
        let (lo, hi) = (good.key.min(bad.key), good.key.max(bad.key));
        sess.prepare_range(cfg, &mut rt, disks[0].0, lo, hi).await;
    }

    for _ in 0..128 {
        job.check()?;
        let next = if good.key < bad.key {
            axis.middle(app, sess, job, &mut good, &mut bad).await?
        } else {
            axis.middle(app, sess, job, &mut bad, &mut good).await?
        };
        let Some((mark, point)) = next else { break };
        let s = probe(app, sess, &mut rt, req, point).await?;
        job.push(&s);
        // 判断到一半被取消的结果不算数
        job.check()?;
        if s.value {
            (good, good_step) = (mark, s);
        } else {
            (bad, bad_step) = (mark, s);
        }
    }
    // 会话停在好的一侧
    let here = sess.meta.lock().unwrap_or_else(|e| e.into_inner()).point;
    if here != good_step.point {
        sess.seek_locked(cfg, &mut rt, good_step.point).await?;
    }
    let exact = match &axis {
        Axis::Seq(_) => good.key.abs_diff(bad.key) == 1,
        // 相邻的两个时刻之间只隔一次写才算确切
        Axis::Time => {
            let moved: u64 = good.seqs.iter().zip(&bad.seqs).map(|(a, b)| a.unwrap_or(0).abs_diff(b.unwrap_or(0))).sum();
            moved == 1
        }
        Axis::Sync(_) => false,
    };
    let note = match &axis {
        _ if exact => None,
        Axis::Sync(_) => Some("the two points are adjacent sync points; the change happened somewhere between them"),
        _ => Some(
            "the two points are adjacent selectable points; the change happened somewhere between them (thinned history)",
        ),
    };
    let end = |s: &Step| serde_json::json!({ "point": s.point, "seq": s.seq, "time_ns": s.time_ns });
    Ok(serde_json::json!({
        "last_good": end(&good_step), "first_bad": end(&bad_step), "exact": exact, "note": note,
    }))
}

// ---------------------------------------------------------------------------
// 按块查历史
// ---------------------------------------------------------------------------

/// 一个候选时间
#[derive(Debug, Serialize, PartialEq)]
struct Candidate {
    /// 盘标识
    disk: String,
    #[serde(flatten)]
    writes: ClusterRow,
    /// 写到了文件内容所在的块；false 表示只写了 inode 或父目录所在的块，可能是同一块里别的文件
    content: bool,
    /// 建议打开的时间点
    point: PointReq,
}

/// `data` 是写到内容块的序号，升序
fn candidates(disk: &str, single: bool, clusters: Vec<ClusterRow>, data: &[u64]) -> Vec<Candidate> {
    clusters
        .into_iter()
        .map(|c| {
            let i = data.partition_point(|s| *s < c.first_seq);
            Candidate {
                disk: disk.to_string(),
                content: data.get(i).is_some_and(|s| *s <= c.last_seq),
                point: if single { PointReq::Seq(c.point_seq) } else { PointReq::TimeNs(c.point_time) },
                writes: c,
            }
        })
        .collect()
}

async fn run_history(app: &App, sess: &Session, job: &Job, req: &HistoryReq) -> ApiResult<serde_json::Value> {
    let cfg = &app.cfg;
    let v = sess.call(cfg, Op::Blocks { fs: req.fs.clone(), path: req.path.clone() }).await?;
    let blocks: BlocksResult = serde_json::from_value(v).map_err(|e| ApiError::internal(e.to_string()))?;
    let cdp = sess.cdp_disks();
    let single = cdp.len() == 1;
    let mut notes = blocks.notes.clone();
    notes.push("only writes to the blocks the file occupies at the session's point are found".into());
    if blocks.ranges.iter().any(|r| !cdp.iter().any(|(i, _)| *i == r.drive)) {
        notes.push("part of the file is on a disk without history".into());
    }
    let (mut out, mut truncated) = (Vec::new(), false);
    for (i, dir) in cdp {
        let list = |data_only: bool| -> String {
            let rows = blocks.ranges.iter().filter(|r| r.drive == i && (!data_only || r.kind == "data"));
            rows.map(|r| format!("{} {}\n", r.offset, r.length)).collect()
        };
        let (all, data) = (list(false), list(true));
        if all.is_empty() {
            continue;
        }
        let from = match &req.from {
            Some(p) => source::resolve(cfg, dir, p).await?.seq,
            None => 0,
        };
        let to = source::resolve(cfg, dir, &req.to).await?.seq;
        let file = sess.dir.join(format!("ranges-{i}"));
        let query = |cluster| source::ChangesReq { dir, from, to, ranges: &file, limit: MAX_CHANGES, cluster };
        let write = |text: &str| {
            std::fs::write(&file, text).map_err(|e| ApiError::internal(format!("{}: {e}", file.display())))
        };
        write(&all)?;
        let by_cluster = query(Some((req.cluster_ms, req.gap_ms)));
        let clusters = tokio::select! {
            r = source::changes(cfg, &by_cluster) => r?,
            e = job.cancelled() => return Err(e),
        };
        let mut seqs = Vec::new();
        if !data.is_empty() {
            write(&data)?;
            let each = query(None);
            let found = tokio::select! {
                r = source::changes(cfg, &each) => r?,
                e = job.cancelled() => return Err(e),
            };
            seqs = found.changes.iter().map(|c| c.seq).collect();
        }
        let _ = std::fs::remove_file(&file);
        truncated |= clusters.truncated;
        out.extend(candidates(&sess.disks[i].id, single, clusters.clusters, &seqs));
    }
    out.sort_by_key(|c| c.writes.last_time);
    Ok(serde_json::json!({ "candidates": out, "truncated": truncated, "notes": notes }))
}

// ---------------------------------------------------------------------------
// 遍历：对比与查找
// ---------------------------------------------------------------------------

/// 从哪里起、看多少
struct Scope<'a> {
    fs: &'a GuestBytes,
    root: &'a [u8],
    depth: u32,
    entries: usize,
}

#[derive(Default)]
struct Walked {
    /// 起点不存在
    missing: bool,
    /// 列全了的目录
    listed: HashSet<Vec<u8>>,
    /// 因为上限没有看完
    truncated: bool,
}

fn join(dir: &[u8], name: &[u8]) -> Vec<u8> {
    let mut p = dir.to_vec();
    if p.last() != Some(&b'/') {
        p.push(b'/');
    }
    p.extend_from_slice(name);
    p
}

fn parent(path: &[u8]) -> &[u8] {
    match path.iter().rposition(|c| *c == b'/') {
        Some(0) | None => b"/",
        Some(i) => &path[..i],
    }
}

/// 去掉末尾多余的斜杠，根除外
fn trim_dir(dir: &[u8]) -> Vec<u8> {
    let n = dir.iter().rposition(|c| *c != b'/').map(|i| i + 1).unwrap_or(0);
    if n == 0 {
        b"/".to_vec()
    } else {
        dir[..n].to_vec()
    }
}

/// 按层遍历，每一项交给 `visit`（路径、目录项），它返回 false 就停。不进入符号链接。
async fn walk<F>(
    app: &App,
    sess: &Session,
    rt: &mut Runtime,
    job: &Job,
    lim: &Scope<'_>,
    mut visit: F,
) -> ApiResult<Walked>
where
    F: FnMut(Vec<u8>, &Entry) -> bool,
{
    let mut out = Walked::default();
    let mut queue = VecDeque::from([(trim_dir(lim.root), 1u32)]);
    let mut seen = 0usize;
    while let Some((dir, depth)) = queue.pop_front() {
        let mut offset = 0u64;
        loop {
            job.check()?;
            let op = Op::List { fs: lim.fs.clone(), dir: GuestBytes(dir.clone()), offset, limit: 1000 };
            let v = match sess.call_locked(&app.cfg, rt, op).await {
                Ok(v) => v,
                Err(e) if e.code == "not_found" && depth == 1 => {
                    out.missing = true;
                    return Ok(out);
                }
                Err(e) => return Err(ApiError::new(e.status, e.code, format!("{}: {}", String::from_utf8_lossy(&dir), e.message))),
            };
            let page: ListResult = serde_json::from_value(v).map_err(|e| ApiError::internal(e.to_string()))?;
            for e in &page.entries {
                if seen >= lim.entries {
                    out.truncated = true;
                    return Ok(out);
                }
                seen += 1;
                let path = join(&dir, e.name.as_bytes());
                if e.ftype == "dir" {
                    if depth < lim.depth {
                        queue.push_back((path.clone(), depth + 1));
                    } else {
                        out.truncated = true;
                    }
                }
                if !visit(path, e) {
                    out.truncated = true;
                    return Ok(out);
                }
            }
            job.view.lock().unwrap_or_else(|e| e.into_inner()).visited += page.entries.len() as u64;
            offset += page.entries.len() as u64;
            if page.entries.is_empty() || offset >= page.total {
                break;
            }
        }
        out.listed.insert(dir);
    }
    Ok(out)
}

/// 对比用的属性
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
struct Attr {
    ftype: String,
    size: i64,
    mtime: i64,
    mtime_nsec: i64,
}

#[derive(Debug, Serialize, PartialEq)]
struct DiffItem {
    path: GuestBytes,
    /// `added`、`removed`、`changed`
    change: &'static str,
    a: Option<Attr>,
    b: Option<Attr>,
}

/// 只比较两边都列全了的目录里的项：没看完的地方不会被当成新增或删除。
/// 新增或删除的目录只报目录本身。
fn compare(
    a: &BTreeMap<Vec<u8>, Attr>,
    a_listed: &HashSet<Vec<u8>>,
    b: &BTreeMap<Vec<u8>, Attr>,
    b_listed: &HashSet<Vec<u8>>,
) -> Vec<DiffItem> {
    let both = |p: &[u8]| a_listed.contains(parent(p)) && b_listed.contains(parent(p));
    let item = |p: &[u8], change, a: Option<&Attr>, b: Option<&Attr>| DiffItem {
        path: GuestBytes(p.to_vec()),
        change,
        a: a.cloned(),
        b: b.cloned(),
    };
    let mut out = Vec::new();
    for (p, x) in a.iter().filter(|(p, _)| both(p)) {
        match b.get(p) {
            None => out.push(item(p, "removed", Some(x), None)),
            // 目录的大小和时间随里面的项变，不单独报
            Some(y) if x != y && !(x.ftype == "dir" && y.ftype == "dir") => {
                out.push(item(p, "changed", Some(x), Some(y)))
            }
            Some(_) => {}
        }
    }
    for (p, y) in b.iter().filter(|(p, _)| both(p) && !a.contains_key(*p)) {
        out.push(item(p, "added", None, Some(y)));
    }
    out.sort_by(|x, y| x.path.cmp(&y.path));
    out
}

async fn run_diff(app: &App, sess: &Session, job: &Job, req: &DiffReq) -> ApiResult<serde_json::Value> {
    let mut rt = sess.rt.lock().await;
    let back = sess.meta.lock().unwrap_or_else(|e| e.into_inner()).point;
    let r = diff_sides(app, sess, &mut rt, job, req).await;
    // 不管成没成，都回到原来的时间点
    let here = sess.meta.lock().unwrap_or_else(|e| e.into_inner()).point;
    if here != back {
        sess.seek_locked(&app.cfg, &mut rt, back).await?;
    }
    r
}

async fn diff_sides(
    app: &App,
    sess: &Session,
    rt: &mut Runtime,
    job: &Job,
    req: &DiffReq,
) -> ApiResult<serde_json::Value> {
    let lim = Scope {
        fs: &req.fs,
        root: req.dir.as_bytes(),
        depth: req.max_depth.clamp(1, MAX_DEPTH),
        entries: req.max_entries.clamp(1, MAX_ENTRIES),
    };
    let mut sides = Vec::with_capacity(2);
    for point in [req.a, req.b] {
        job.check()?;
        sess.seek_locked(&app.cfg, rt, point).await?;
        let mut items = BTreeMap::new();
        let w = walk(app, sess, rt, job, &lim, |path, e| {
            let (size, mtime, mtime_nsec) =
                e.stat.as_ref().map(|s| (s.size, s.mtime, s.mtime_nsec)).unwrap_or_default();
            items.insert(path, Attr { ftype: e.ftype.clone(), size, mtime, mtime_nsec });
            true
        })
        .await?;
        sides.push((items, w));
    }
    let [(a, wa), (b, wb)] = &sides[..] else { return Err(ApiError::internal("diff sides")) };
    let mut items = compare(a, &wa.listed, b, &wb.listed);
    let count = |k: &str| items.iter().filter(|i| i.change == k).count();
    let counts = serde_json::json!({
        "added": count("added"), "removed": count("removed"), "changed": count("changed"),
    });
    let cut = items.len() > MAX_RESULTS;
    items.truncate(MAX_RESULTS);
    Ok(serde_json::json!({
        "items": items, "counts": counts,
        "a_missing": wa.missing, "b_missing": wb.missing,
        "truncated": cut || wa.truncated || wb.truncated,
    }))
}

/// `*` 匹配任意一串字节，`?` 匹配一个字节
fn glob(pat: &[u8], name: &[u8], ignore_case: bool) -> bool {
    let same = |a: u8, b: u8| a == b || (ignore_case && a.eq_ignore_ascii_case(&b));
    let (mut p, mut n) = (0, 0);
    // 最近一个 `*` 的位置，以及它当时匹配到哪里
    let mut star: Option<(usize, usize)> = None;
    while n < name.len() {
        if p < pat.len() && pat[p] == b'*' {
            star = Some((p, n));
            p += 1;
        } else if p < pat.len() && (pat[p] == b'?' || same(pat[p], name[n])) {
            p += 1;
            n += 1;
        } else if let Some((sp, sn)) = star {
            star = Some((sp, sn + 1));
            p = sp + 1;
            n = sn + 1;
        } else {
            return false;
        }
    }
    pat[p..].iter().all(|c| *c == b'*')
}

async fn run_find(app: &App, sess: &Session, job: &Job, req: &FindReq) -> ApiResult<serde_json::Value> {
    if req.name.as_bytes().is_empty() {
        return Err(ApiError::bad_request("name is empty"));
    }
    let lim = Scope {
        fs: &req.fs,
        root: req.dir.as_bytes(),
        depth: req.max_depth.clamp(1, MAX_DEPTH),
        entries: req.max_entries.clamp(1, MAX_ENTRIES),
    };
    let limit = req.limit.clamp(1, MAX_RESULTS);
    let mut rt = sess.rt.lock().await;
    let mut items = Vec::new();
    let w = walk(app, sess, &mut rt, job, &lim, |path, e| {
        if glob(req.name.as_bytes(), e.name.as_bytes(), req.ignore_case) {
            items.push(serde_json::json!({ "path": GuestBytes(path), "ftype": e.ftype, "stat": e.stat }));
        }
        items.len() < limit
    })
    .await?;
    if w.missing {
        return Err(ApiError::not_found("no such directory"));
    }
    Ok(serde_json::json!({ "items": items, "truncated": w.truncated }))
}

/// 取消：置标志并打断工作进程当前的请求
pub async fn cancel(app: &App, id: &str) -> ApiResult<()> {
    let job = app.jobs.get(id).ok_or_else(|| ApiError::not_found("no such job"))?;
    job.cancel.store(true, Ordering::SeqCst);
    let sid = job.view.lock().unwrap_or_else(|e| e.into_inner()).session.clone();
    if let Some(sess) = app.session(&sid) {
        sess.cancel_inflight().await;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn substring() {
        assert!(contains(b"hello world", b"o w"));
        assert!(!contains(b"hello", b"world"));
        assert!(!contains(b"ab", b"abc"));
    }

    #[test]
    fn globs() {
        for (p, n, want) in [
            ("*.log", "a.log", true),
            ("*.log", "a.log.1", false),
            ("a?c*", "abcde", true),
            ("a*b*c", "aXbYbZc", true),
            ("a*b*c", "aXbYbZ", false),
            ("*", "", true),
            ("abc", "ABC", false),
        ] {
            assert_eq!(glob(p.as_bytes(), n.as_bytes(), false), want, "{p} {n}");
        }
        assert!(glob(b"abc*", b"ABCd", true));
    }

    #[test]
    fn paths() {
        assert_eq!(join(b"/", b"etc"), b"/etc");
        assert_eq!(join(b"/etc", b"x"), b"/etc/x");
        assert_eq!((parent(b"/etc"), parent(b"/etc/x")), (&b"/"[..], &b"/etc"[..]));
        assert_eq!((trim_dir(b"/etc//"), trim_dir(b"/"), trim_dir(b"")), (b"/etc".to_vec(), b"/".to_vec(), b"/".to_vec()));
    }

    #[test]
    fn compare_ignores_what_was_not_listed() {
        let at = |t: &str, m: i64| Attr { ftype: t.into(), size: 1, mtime: m, mtime_nsec: 0 };
        let side = |v: &[(&str, Attr)]| -> BTreeMap<Vec<u8>, Attr> {
            v.iter().map(|(p, a)| (p.as_bytes().to_vec(), a.clone())).collect()
        };
        let dirs = |v: &[&str]| -> HashSet<Vec<u8>> { v.iter().map(|d| d.as_bytes().to_vec()).collect() };
        let a = side(&[("/d", at("dir", 1)), ("/d/x", at("file", 1)), ("/gone", at("file", 1)), ("/f", at("file", 1)), ("/big/1", at("file", 1))]);
        let b = side(&[("/d", at("dir", 9)), ("/d/x", at("file", 2)), ("/f", at("file", 1)), ("/new", at("dir", 1)), ("/new/y", at("file", 1))]);
        // /big 只在 a 那边列全；/new 只在 b 那边有
        let got = compare(&a, &dirs(&["/", "/d", "/big"]), &b, &dirs(&["/", "/d", "/new"]));
        let got: Vec<(String, &str)> = got.iter().map(|i| (i.path.lossy(), i.change)).collect();
        let want = [("/d/x", "changed"), ("/gone", "removed"), ("/new", "added")];
        assert_eq!(got, want.map(|(p, c)| (p.to_string(), c)));
    }

    #[test]
    fn candidates_tell_content_from_metadata() {
        let row = |a: u64, b: u64| ClusterRow {
            first_seq: a,
            last_seq: b,
            first_time: a * 10,
            last_time: b * 10,
            count: 1,
            exact: true,
            point_seq: b + 1,
            point_time: b * 10 + 5,
            idle: true,
        };
        let got = candidates("vda", true, vec![row(1, 5), row(10, 12), row(20, 20)], &[3, 20]);
        assert_eq!(got.iter().map(|c| c.content).collect::<Vec<_>>(), [true, false, true]);
        assert_eq!(got[0].point, PointReq::Seq(6));
        assert_eq!(candidates("vda", false, vec![row(1, 5)], &[])[0].point, PointReq::TimeNs(55));
        let v = serde_json::to_value(&got[0]).unwrap();
        assert_eq!((v["first_seq"].as_u64(), v["disk"].as_str()), (Some(1), Some("vda")));
    }

    #[test]
    fn job_request_defaults() {
        let h: HistoryReq = serde_json::from_str(r#"{"fs":"/dev/sda1","path":"/a"}"#).unwrap();
        assert_eq!((h.cluster_ms, h.gap_ms, h.to), (5000, 200, PointReq::Latest));
        let b: BisectReq = serde_json::from_str(
            r#"{"fs":"/dev/sda1","path":"/a","predicate":{"kind":"exists"},"good":"latest","bad":{"sync":3},"over":"sync"}"#,
        )
        .unwrap();
        assert_eq!(b.over, Over::Sync);
    }

    #[test]
    fn predicate_json() {
        let p: Predicate = serde_json::from_str(r#"{"kind":"contains","text":"ERROR"}"#).unwrap();
        assert!(matches!(p, Predicate::Contains { max_bytes: None, .. }));
        let p: Predicate = serde_json::from_str(r#"{"kind":"exists"}"#).unwrap();
        assert!(matches!(p, Predicate::Exists));
    }
}
