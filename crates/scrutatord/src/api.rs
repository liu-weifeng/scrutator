//! 对外接口 v1（经 Unix 套接字；下载另可经 TCP）。说明见 docs/api.md。
//!
//! 调用方身份由请求头 `X-Scrutator-Actor` 给出，只用于审计；权限由调用方（管理平台）判断。

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::response::Response;
use axum::routing::{get, post};
use axum::{Json, Router};
use scrutator_proto::{GuestBytes, Op};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::app::{App, OpenReq};
use crate::download::{self, DownloadReq, Plan, Token};
use crate::error::{ApiError, ApiResult};
use crate::jobs::{self, BisectReq, DiffReq, FindReq, HistoryReq, JobReq};
use crate::session::{now_s, SessState, Session};
use crate::source::{self, DiskSpec, PointReq};

type S = State<Arc<App>>;

fn actor(h: &HeaderMap) -> String {
    h.get("x-scrutator-actor")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.chars().take(128).collect())
        .unwrap_or_else(|| "unknown".into())
}

fn session(app: &App, id: &str) -> ApiResult<Arc<Session>> {
    app.session(id).ok_or_else(|| ApiError::not_found("no such session"))
}

pub fn router(app: Arc<App>) -> Router {
    Router::new()
        .route("/v1/version", get(version))
        .route("/v1/cdp/points", post(cdp_points))
        .route("/v1/cdp/resolve", post(cdp_resolve))
        .route("/v1/sessions", post(open).get(list_sessions))
        .route("/v1/sessions/{id}", get(get_session).delete(close))
        .route("/v1/sessions/{id}/seek", post(seek))
        .route("/v1/sessions/{id}/mount", post(mount))
        .route("/v1/sessions/{id}/list", post(list))
        .route("/v1/sessions/{id}/stat", post(stat))
        .route("/v1/sessions/{id}/preview", post(preview))
        .route("/v1/sessions/{id}/checksum", post(checksum))
        .route("/v1/sessions/{id}/content", post(content))
        .route("/v1/sessions/{id}/downloads", post(create_download))
        .route("/v1/sessions/{id}/bisect", post(bisect))
        .route("/v1/sessions/{id}/history", post(history))
        .route("/v1/sessions/{id}/diff", post(diff))
        .route("/v1/sessions/{id}/find", post(find))
        .route("/v1/jobs/{id}", get(get_job).delete(cancel_job))
        .merge(download_router())
        .with_state(app)
}

/// 只有下载的路由，供 TCP 监听使用
pub fn download_router() -> Router<Arc<App>> {
    Router::new().route("/dl/{token}", get(fetch_download))
}

async fn version() -> Json<Value> {
    Json(json!({
        "name": "scrutator",
        "version": env!("CARGO_PKG_VERSION"),
        "api": 1,
        "features": ["cdp", "image", "nbd", "browse", "download", "bisect", "fast_seek", "history", "diff", "find"],
        "not_yet": ["snap", "activity"],
    }))
}

#[derive(Deserialize)]
struct DirReq {
    dir: std::path::PathBuf,
}

async fn cdp_points(State(app): S, Json(r): Json<DirReq>) -> ApiResult<Json<Value>> {
    if !r.dir.is_absolute() {
        return Err(ApiError::bad_request("dir must be absolute"));
    }
    Ok(Json(source::points(&app.cfg, &r.dir).await?))
}

#[derive(Deserialize)]
struct ResolveReq {
    dir: std::path::PathBuf,
    #[serde(default)]
    point: PointReq,
    /// 吸附方式；本版只支持 exact（空闲间隙、应用一致点要等引擎的 cdplog_resolve 吸附）
    #[serde(default)]
    snap: Option<String>,
}

fn check_snap(snap: &Option<String>) -> ApiResult<()> {
    match snap.as_deref() {
        None | Some("exact") => Ok(()),
        Some(other) => Err(ApiError::not_implemented(format!("snap '{other}' needs engine support that is not there yet"))),
    }
}

async fn cdp_resolve(State(app): S, Json(r): Json<ResolveReq>) -> ApiResult<Json<Value>> {
    if !r.dir.is_absolute() {
        return Err(ApiError::bad_request("dir must be absolute"));
    }
    check_snap(&r.snap)?;
    let res = source::resolve(&app.cfg, &r.dir, &r.point).await?;
    Ok(Json(json!({ "seq": res.seq, "time_ns": res.time_ns, "snap": "exact" })))
}

#[derive(Deserialize)]
struct OpenBody {
    disks: Vec<DiskSpec>,
    #[serde(default)]
    point: PointReq,
    #[serde(default)]
    snap: Option<String>,
    #[serde(default)]
    labels: BTreeMap<String, String>,
    #[serde(default)]
    holder_prefix: Option<String>,
    #[serde(default)]
    skip_os_inspect: bool,
}

async fn open(State(app): S, h: HeaderMap, Json(b): Json<OpenBody>) -> ApiResult<Json<Value>> {
    check_snap(&b.snap)?;
    let actor = actor(&h);
    let detail = json!({ "disks": b.disks, "point": b.point, "labels": b.labels, "skip_os_inspect": b.skip_os_inspect });
    let sess = app
        .open(OpenReq {
            disks: b.disks,
            point: b.point,
            labels: b.labels,
            holder_prefix: b.holder_prefix,
            actor: actor.clone(),
            skip_os_inspect: b.skip_os_inspect,
        })
        .await;
    match sess {
        Ok(s) => {
            app.audit.log(&actor, Some(&s.id), "session_open", detail);
            Ok(Json(serde_json::to_value(s.view()).unwrap_or_default()))
        }
        Err(e) => {
            app.audit.log(&actor, None, "session_open_failed", json!({ "request": detail, "error": e.message }));
            Err(e)
        }
    }
}

async fn list_sessions(State(app): S) -> Json<Value> {
    let v: Vec<_> = app.sessions.lock().unwrap_or_else(|e| e.into_inner()).values().map(|s| s.view()).collect();
    Json(serde_json::to_value(v).unwrap_or_default())
}

async fn get_session(State(app): S, Path(id): Path<String>) -> ApiResult<Json<Value>> {
    Ok(Json(serde_json::to_value(session(&app, &id)?.view()).unwrap_or_default()))
}

async fn close(State(app): S, h: HeaderMap, Path(id): Path<String>) -> ApiResult<Json<Value>> {
    app.close(&id, "requested", &actor(&h)).await?;
    Ok(Json(json!({})))
}

#[derive(Deserialize)]
struct SeekBody {
    point: PointReq,
    #[serde(default)]
    snap: Option<String>,
}

async fn seek(State(app): S, h: HeaderMap, Path(id): Path<String>, Json(b): Json<SeekBody>) -> ApiResult<Json<Value>> {
    check_snap(&b.snap)?;
    let s = session(&app, &id)?;
    // 损坏的会话也允许 seek（它会重起工作进程），只拒绝被任务占用的
    let job = s.meta.lock().unwrap_or_else(|e| e.into_inner()).job.clone();
    if let Some(j) = job {
        return Err(ApiError::busy(format!("session is used by job {j}")));
    }
    app.tokens.drop_session(&id);
    s.seek(&app.cfg, b.point).await?;
    app.audit.log(&actor(&h), Some(&id), "seek", json!({ "point": b.point }));
    Ok(Json(serde_json::to_value(s.view()).unwrap_or_default()))
}

#[derive(Deserialize)]
struct FsBody {
    fs: GuestBytes,
}

async fn mount(State(app): S, Path(id): Path<String>, Json(b): Json<FsBody>) -> ApiResult<Json<Value>> {
    let s = session(&app, &id)?;
    s.check_free()?;
    Ok(Json(s.call(&app.cfg, Op::Mount { fs: b.fs }).await?))
}

#[derive(Deserialize)]
struct ListBody {
    fs: GuestBytes,
    dir: GuestBytes,
    #[serde(default)]
    offset: u64,
    #[serde(default = "default_limit")]
    limit: u32,
}

fn default_limit() -> u32 {
    200
}

async fn list(State(app): S, h: HeaderMap, Path(id): Path<String>, Json(b): Json<ListBody>) -> ApiResult<Json<Value>> {
    let s = session(&app, &id)?;
    s.check_free()?;
    // 每个目录只在取第一页时记一次
    if b.offset == 0 {
        app.audit.log(&actor(&h), Some(&id), "list", json!({ "fs": b.fs, "dir": b.dir }));
    }
    Ok(Json(s.call(&app.cfg, Op::List { fs: b.fs, dir: b.dir, offset: b.offset, limit: b.limit.min(1000) }).await?))
}

#[derive(Deserialize)]
struct PathBody {
    fs: GuestBytes,
    path: GuestBytes,
}

async fn stat(State(app): S, Path(id): Path<String>, Json(b): Json<PathBody>) -> ApiResult<Json<Value>> {
    let s = session(&app, &id)?;
    s.check_free()?;
    Ok(Json(s.call(&app.cfg, Op::Stat { fs: b.fs, path: b.path }).await?))
}

#[derive(Deserialize)]
struct PreviewBody {
    fs: GuestBytes,
    path: GuestBytes,
    #[serde(default)]
    offset: u64,
    #[serde(default = "default_preview")]
    len: u32,
}

fn default_preview() -> u32 {
    64 * 1024
}

async fn preview(State(app): S, h: HeaderMap, Path(id): Path<String>, Json(b): Json<PreviewBody>) -> ApiResult<Json<Value>> {
    let s = session(&app, &id)?;
    s.check_free()?;
    app.audit.log(&actor(&h), Some(&id), "preview", json!({ "fs": b.fs, "path": b.path, "offset": b.offset }));
    let len = b.len.min(1024 * 1024);
    Ok(Json(s.call(&app.cfg, Op::Read { fs: b.fs, path: b.path, offset: b.offset, len }).await?))
}

#[derive(Deserialize)]
struct ChecksumBody {
    fs: GuestBytes,
    path: GuestBytes,
    #[serde(default = "default_sum")]
    kind: String,
}

fn default_sum() -> String {
    "sha256".into()
}

async fn checksum(State(app): S, Path(id): Path<String>, Json(b): Json<ChecksumBody>) -> ApiResult<Json<Value>> {
    let s = session(&app, &id)?;
    s.check_free()?;
    Ok(Json(s.call(&app.cfg, Op::Checksum { fs: b.fs, path: b.path, kind: b.kind }).await?))
}

/// 单个文件的内容直接作为响应体（供调用方写回虚拟机），不经令牌
async fn content(State(app): S, h: HeaderMap, Path(id): Path<String>, Json(b): Json<PathBody>) -> ApiResult<Response> {
    let s = session(&app, &id)?;
    s.check_free()?;
    let actor = actor(&h);
    let req = DownloadReq { fs: b.fs.clone(), items: vec![b.path.clone()], format: download::Format::Auto };
    let (plan, filename) = download::plan(&app, &s, &req).await?;
    if !matches!(plan, Plan::File { .. }) {
        return Err(ApiError::bad_request("content is only for a regular file"));
    }
    app.audit.log(&actor, Some(&id), "content", json!({ "fs": b.fs, "path": b.path }));
    let tok = Token { session: id, fs: b.fs, plan, filename, expires: now_s() + 60, actor };
    download::respond(app.clone(), s, tok).await
}

async fn create_download(State(app): S, h: HeaderMap, Path(id): Path<String>, Json(b): Json<DownloadReq>) -> ApiResult<Json<Value>> {
    let s = session(&app, &id)?;
    s.check_free()?;
    let actor = actor(&h);
    let (plan, filename) = download::plan(&app, &s, &b).await?;
    let size = match &plan {
        Plan::File { size, .. } => Some(*size),
        Plan::Files { items } => Some(items.iter().map(|(_, st)| st.size.max(0) as u64).sum::<u64>()),
        Plan::Dir { .. } => None,
    };
    let expires = now_s() + app.cfg.download_token_ttl_s;
    let token = app.tokens.insert(Token {
        session: id.clone(),
        fs: b.fs.clone(),
        plan,
        filename: filename.clone(),
        expires,
        actor: actor.clone(),
    });
    app.audit.log(&actor, Some(&id), "download_token", json!({ "fs": b.fs, "items": b.items, "filename": filename }));
    Ok(Json(json!({
        "token": token,
        "path": format!("/dl/{token}"),
        "expires": expires,
        "filename": filename,
        "content_bytes": size,
    })))
}

async fn fetch_download(State(app): S, Path(token): Path<String>) -> ApiResult<Response> {
    let tok = app.tokens.take(&token).ok_or_else(|| ApiError::not_found("no such download, or it expired"))?;
    let s = session(&app, &tok.session)?;
    let ready = {
        let m = s.meta.lock().unwrap_or_else(|e| e.into_inner());
        m.state == SessState::Ready && m.job.is_none()
    };
    if !ready {
        return Err(ApiError::busy("session is not ready"));
    }
    app.audit.log(&tok.actor, Some(&tok.session), "download_start", json!({ "filename": tok.filename }));
    download::respond(app.clone(), s, tok).await
}

async fn start_job(app: Arc<App>, h: &HeaderMap, id: &str, req: JobReq) -> ApiResult<Json<Value>> {
    let s = session(&app, id)?;
    s.check_free()?;
    // 这两种会换时间点，之前给出的下载令牌不再对应原来的内容
    if matches!(req, JobReq::Bisect(_) | JobReq::Diff(_)) {
        app.tokens.drop_session(id);
    }
    let job = jobs::start(app.clone(), s, req, actor(h)).await?;
    let v = job.view.lock().unwrap_or_else(|e| e.into_inner()).clone();
    Ok(Json(serde_json::to_value(v).unwrap_or_default()))
}

async fn bisect(State(app): S, h: HeaderMap, Path(id): Path<String>, Json(b): Json<BisectReq>) -> ApiResult<Json<Value>> {
    start_job(app, &h, &id, JobReq::Bisect(b)).await
}

async fn history(State(app): S, h: HeaderMap, Path(id): Path<String>, Json(b): Json<HistoryReq>) -> ApiResult<Json<Value>> {
    start_job(app, &h, &id, JobReq::History(b)).await
}

async fn diff(State(app): S, h: HeaderMap, Path(id): Path<String>, Json(b): Json<DiffReq>) -> ApiResult<Json<Value>> {
    start_job(app, &h, &id, JobReq::Diff(b)).await
}

async fn find(State(app): S, h: HeaderMap, Path(id): Path<String>, Json(b): Json<FindReq>) -> ApiResult<Json<Value>> {
    start_job(app, &h, &id, JobReq::Find(b)).await
}

async fn get_job(State(app): S, Path(id): Path<String>) -> ApiResult<Json<Value>> {
    let job = app.jobs.get(&id).ok_or_else(|| ApiError::not_found("no such job"))?;
    let v = job.view.lock().unwrap_or_else(|e| e.into_inner()).clone();
    Ok(Json(serde_json::to_value(v).unwrap_or_default()))
}

async fn cancel_job(State(app): S, Path(id): Path<String>) -> ApiResult<Json<Value>> {
    jobs::cancel(&app, &id).await?;
    Ok(Json(json!({})))
}
