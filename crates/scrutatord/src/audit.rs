//! 审计：一行一个 JSON 事件，写到配置的文件（调用方收集后入库），同时写进程日志。
//! 只记目录级的浏览（每次列目录一条，不记翻页），以及下载、写回所需的读取、二分任务。

use std::io::Write;
use std::path::Path;

pub struct Audit {
    file: Option<std::sync::Mutex<std::fs::File>>,
}

impl Audit {
    pub fn open(path: Option<&Path>) -> std::io::Result<Audit> {
        let file = match path {
            Some(p) => {
                if let Some(d) = p.parent() {
                    std::fs::create_dir_all(d)?;
                }
                Some(std::sync::Mutex::new(std::fs::OpenOptions::new().create(true).append(true).open(p)?))
            }
            None => None,
        };
        Ok(Audit { file })
    }

    pub fn log(&self, actor: &str, session: Option<&str>, action: &str, detail: serde_json::Value) {
        let ev = serde_json::json!({
            "time": crate::session::now_s(),
            "actor": actor,
            "session": session,
            "action": action,
            "detail": detail,
        });
        tracing::info!(target: "scrutator::audit", "{ev}");
        if let Some(f) = &self.file {
            let mut f = f.lock().unwrap_or_else(|e| e.into_inner());
            if let Err(e) = writeln!(f, "{ev}") {
                tracing::error!("cannot write audit log: {e}");
            }
        }
    }
}
