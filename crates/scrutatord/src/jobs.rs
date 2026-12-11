//! 后台任务：文件历史二分（设计 §5.3 方法二）。
//!
//! 用户给出判断条件和一好一坏两个时间点，在两点之间按序号二分，找到条件成立与不成立相邻的两个可选点。
//! 本版要求会话里恰好一块 CDP 盘；精简段区间里只能取段末，结果相应粗一些。
//! 任务执行期间会话被占用（普通请求返回 busy），结束后会话停在"好"的那一侧。

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use scrutator_proto::{GuestBytes, Op, ReadResult, StatResult};
use serde::{Deserialize, Serialize};

use crate::app::App;
use crate::error::{ApiError, ApiResult};
use crate::session::{now_s, random_hex, Runtime, Session};
use crate::source::{self, PointReq, Selectable};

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
}

#[derive(Clone, Debug, Serialize)]
pub struct Step {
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
    pub result: Option<serde_json::Value>,
    pub error: Option<String>,
}

pub struct Job {
    pub view: std::sync::Mutex<JobView>,
    pub cancel: AtomicBool,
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

async fn probe(app: &App, sess: &Session, rt: &mut Runtime, req: &BisectReq, seq: u64) -> ApiResult<Step> {
    let t = Instant::now();
    sess.seek_locked(&app.cfg, rt, PointReq::Seq(seq)).await?;
    let time_ns = sess
        .meta
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .resolved
        .iter()
        .flatten()
        .next()
        .map(|r| r.time_ns)
        .unwrap_or(0);
    let (value, note) = evaluate(app, sess, rt, req).await;
    Ok(Step { seq, time_ns, value, note, secs: t.elapsed().as_secs_f64() })
}

/// 开始一个二分任务
pub async fn start_bisect(app: Arc<App>, sess: Arc<Session>, req: BisectReq, actor: String) -> ApiResult<Arc<Job>> {
    let dir = sess
        .single_cdp_dir()
        .ok_or_else(|| ApiError::not_implemented("file history currently needs exactly one CDP disk in the session"))?
        .to_path_buf();
    if sess.disks.iter().any(|d| d.point.is_some()) {
        return Err(ApiError::bad_request("file history does not support per-disk points"));
    }
    let id = random_hex(8);
    {
        let mut m = sess.meta.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(j) = &m.job {
            return Err(ApiError::busy(format!("session is used by job {j}")));
        }
        m.job = Some(id.clone());
    }
    let job = Arc::new(Job {
        view: std::sync::Mutex::new(JobView {
            id: id.clone(),
            session: sess.id.clone(),
            kind: "bisect",
            status: "running".into(),
            started: now_s(),
            finished: None,
            steps: Vec::new(),
            result: None,
            error: None,
        }),
        cancel: AtomicBool::new(false),
    });
    app.jobs.map.lock().unwrap_or_else(|e| e.into_inner()).insert(id.clone(), job.clone());
    app.audit.log(
        &actor,
        Some(&sess.id),
        "bisect_start",
        serde_json::json!({ "job": id, "fs": req.fs, "path": req.path, "predicate": req.predicate }),
    );

    let j = job.clone();
    tokio::spawn(async move {
        let r = run_bisect(&app, &sess, &j, &req, &dir).await;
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
        app.audit.log(
            &actor,
            Some(&sess.id),
            "bisect_end",
            serde_json::json!({ "job": v.id, "status": v.status, "steps": v.steps.len(), "result": v.result }),
        );
    });
    Ok(job)
}

async fn run_bisect(app: &App, sess: &Session, job: &Job, req: &BisectReq, dir: &std::path::Path) -> ApiResult<serde_json::Value> {
    let cfg = &app.cfg;
    let pts = source::points(cfg, dir).await?;
    let sel = Selectable::from_points(&pts);
    let good = source::resolve(cfg, dir, &req.good).await?.seq;
    let bad = source::resolve(cfg, dir, &req.bad).await?.seq;
    if good == bad {
        return Err(ApiError::bad_request("good and bad resolve to the same point"));
    }
    let mut rt = sess.rt.lock().await;
    let cancelled = || {
        if job.cancel.load(Ordering::SeqCst) {
            Err(ApiError::new(axum::http::StatusCode::CONFLICT, "cancelled", "cancelled"))
        } else {
            Ok(())
        }
    };
    let push = |s: &Step| job.view.lock().unwrap_or_else(|e| e.into_inner()).steps.push(s.clone());

    let g = probe(app, sess, &mut rt, req, good).await?;
    push(&g);
    if !g.value {
        return Err(ApiError::bad_request(format!(
            "the condition does not hold at the good point (seq {good}){}",
            g.note.as_deref().map(|n| format!(": {n}")).unwrap_or_default()
        )));
    }
    cancelled()?;
    let b = probe(app, sess, &mut rt, req, bad).await?;
    push(&b);
    if b.value {
        return Err(ApiError::bad_request(format!("the condition still holds at the bad point (seq {bad})")));
    }

    let (mut good_step, mut bad_step) = (g, b);
    for _ in 0..128 {
        cancelled()?;
        let (lo, hi) = (good_step.seq.min(bad_step.seq), good_step.seq.max(bad_step.seq));
        let Some(mid) = sel.midpoint(lo, hi) else { break };
        let s = probe(app, sess, &mut rt, req, mid).await?;
        push(&s);
        if s.value {
            good_step = s;
        } else {
            bad_step = s;
        }
    }
    // 会话停在好的一侧
    if sess.meta.lock().unwrap_or_else(|e| e.into_inner()).resolved.iter().flatten().next().map(|r| r.seq) != Some(good_step.seq) {
        sess.seek_locked(cfg, &mut rt, PointReq::Seq(good_step.seq)).await?;
    }
    let (lo, hi) = (good_step.seq.min(bad_step.seq), good_step.seq.max(bad_step.seq));
    let exact = hi == lo + 1;
    Ok(serde_json::json!({
        "last_good": { "seq": good_step.seq, "time_ns": good_step.time_ns },
        "first_bad": { "seq": bad_step.seq, "time_ns": bad_step.time_ns },
        "exact": exact,
        "note": if exact { None } else { Some("the two points are adjacent selectable points; the change happened somewhere between them (thinned history)") },
    }))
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
    fn predicate_json() {
        let p: Predicate = serde_json::from_str(r#"{"kind":"contains","text":"ERROR"}"#).unwrap();
        assert!(matches!(p, Predicate::Contains { max_bytes: None, .. }));
        let p: Predicate = serde_json::from_str(r#"{"kind":"exists"}"#).unwrap();
        assert!(matches!(p, Predicate::Exists));
    }
}
