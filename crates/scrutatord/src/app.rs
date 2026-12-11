//! 守护进程的全局状态：会话表、下载令牌、后台任务、审计；会话的开关、限额与超时回收。

use std::collections::{BTreeMap, HashMap};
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
        self.sessions.lock().unwrap().get(id).cloned()
    }

    pub async fn open(&self, req: OpenReq) -> ApiResult<Arc<Session>> {
        session::validate(&req.disks, &req.point)?;
        let prefix = req.holder_prefix.clone().unwrap_or_else(|| self.cfg.holder_prefix.clone());
        if !valid_holder_part(&prefix) || prefix.len() > 40 {
            return Err(ApiError::bad_request("holder_prefix: letters, digits, '.', '_' and '-' only, at most 40"));
        }
        {
            let sessions = self.sessions.lock().unwrap();
            let mut opening = self.opening.lock().unwrap();
            if sessions.len() + *opening >= self.cfg.max_sessions {
                return Err(ApiError::limit(format!("this host already has {} sessions", self.cfg.max_sessions)));
            }
            *opening += 1;
        }
        let r = self.open_inner(req, prefix).await;
        *self.opening.lock().unwrap() -= 1;
        r
    }

    async fn open_inner(&self, req: OpenReq, prefix: String) -> ApiResult<Arc<Session>> {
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
            }),
            rt: Arc::new(AsyncMutex::new(Runtime::default())),
            canceller: std::sync::Mutex::new(None),
        });
        if let Err(e) = sess.start(&self.cfg).await {
            sess.close(&self.cfg).await;
            return Err(e);
        }
        self.sessions.lock().unwrap().insert(id, sess.clone());
        Ok(sess)
    }

    pub async fn close(&self, id: &str, reason: &str, actor: &str) -> ApiResult<()> {
        let sess = self.sessions.lock().unwrap().remove(id).ok_or_else(|| ApiError::not_found("no such session"))?;
        // 先让占用会话的任务停下
        let job = sess.meta.lock().unwrap().job.clone();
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
            let sessions = self.sessions.lock().unwrap();
            sessions
                .values()
                .filter_map(|s| {
                    // 正在流式下载（运行时锁被占着）或有任务的会话不算空闲
                    let m = s.meta.lock().unwrap();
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
        let ids: Vec<String> = self.sessions.lock().unwrap().keys().cloned().collect();
        for id in ids {
            let _ = self.close(&id, "shutdown", "scrutatord").await;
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
