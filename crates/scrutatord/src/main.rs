//! scrutatord：按时间点读取虚拟机磁盘里的文件。
//!
//! 用法：scrutatord [--config /etc/scrutator/scrutatord.json]
//! 设计：ferrostack docs/vm-cdp-file-restore-design.md；接口：docs/api.md。

mod api;
mod app;
mod audit;
mod config;
mod download;
mod error;
mod jobs;
mod session;
mod source;
mod worker;

use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Arc;

use tracing_subscriber::EnvFilter;

fn main() -> std::process::ExitCode {
    let mut config = PathBuf::from("/etc/scrutator/scrutatord.json");
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--config" => match args.next() {
                Some(p) => config = p.into(),
                None => {
                    eprintln!("--config needs a value");
                    return std::process::ExitCode::from(2);
                }
            },
            "-h" | "--help" => {
                println!("usage: scrutatord [--config <file>]");
                return std::process::ExitCode::SUCCESS;
            }
            other => {
                eprintln!("unknown argument '{other}'");
                return std::process::ExitCode::from(2);
            }
        }
    }
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .with_target(false)
        .init();
    let cfg = match config::Config::load(&config) {
        Ok(c) => c,
        Err(e) => {
            tracing::error!("config: {e}");
            return std::process::ExitCode::from(2);
        }
    };
    let rt = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(r) => r,
        Err(e) => {
            tracing::error!("tokio: {e}");
            return std::process::ExitCode::FAILURE;
        }
    };
    match rt.block_on(run(cfg)) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!("{e}");
            std::process::ExitCode::FAILURE
        }
    }
}

async fn run(cfg: config::Config) -> Result<(), String> {
    for d in [&cfg.state_dir, &cfg.sessions_dir(), &cfg.work_dir] {
        std::fs::create_dir_all(d).map_err(|e| format!("{}: {e}", d.display()))?;
    }
    let _ = std::fs::set_permissions(&cfg.work_dir, std::fs::Permissions::from_mode(0o700));
    session::cleanup_stale(&cfg).await;

    let audit = audit::Audit::open(cfg.audit_log.as_deref()).map_err(|e| format!("audit log: {e}"))?;
    let app = Arc::new(app::App::new(cfg.clone(), audit));
    app::spawn_sweeper(app.clone());

    let _ = std::fs::remove_file(&cfg.socket);
    if let Some(d) = cfg.socket.parent() {
        std::fs::create_dir_all(d).map_err(|e| format!("{}: {e}", d.display()))?;
    }
    let ul = tokio::net::UnixListener::bind(&cfg.socket).map_err(|e| format!("{}: {e}", cfg.socket.display()))?;
    std::fs::set_permissions(&cfg.socket, std::fs::Permissions::from_mode(cfg.socket_mode))
        .map_err(|e| format!("{}: {e}", cfg.socket.display()))?;
    tracing::info!(socket = %cfg.socket.display(), "scrutatord listening");

    let (shutdown_tx, mut shutdown_rx_unix) = tokio::sync::watch::channel(false);
    let mut download_task = None;
    if let Some(addr) = &cfg.download_listen {
        let tl = tokio::net::TcpListener::bind(addr).await.map_err(|e| format!("{addr}: {e}"))?;
        tracing::info!(%addr, "download listener");
        let r = api::download_router().with_state(app.clone());
        let mut dl_rx = shutdown_tx.subscribe();
        download_task = Some(tokio::spawn(async move {
            let sig = async move {
                while !*dl_rx.borrow() {
                    if dl_rx.changed().await.is_err() {
                        break;
                    }
                }
            };
            if let Err(e) = axum::serve(tl, r).with_graceful_shutdown(sig).await {
                tracing::error!("download listener: {e}");
            }
        }));
    }

    tokio::spawn(async move {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async { match term.as_mut() { Some(t) => { t.recv().await; } None => std::future::pending::<()>().await } } => {}
        }
        let _ = shutdown_tx.send(true);
    });

    let unix_sig = async move {
        while !*shutdown_rx_unix.borrow() {
            if shutdown_rx_unix.changed().await.is_err() {
                break;
            }
        }
    };
    axum::serve(ul, api::router(app.clone()))
        .with_graceful_shutdown(unix_sig)
        .await
        .map_err(|e| format!("serve: {e}"))?;
    tracing::info!("shutting down; closing sessions");
    app.close_all().await;
    if let Some(h) = download_task {
        let _ = tokio::time::timeout(std::time::Duration::from_secs(10), h).await;
    }
    let _ = std::fs::remove_file(&cfg.socket);
    Ok(())
}
