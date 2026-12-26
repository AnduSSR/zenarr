mod gateway;
mod supervisor;

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result};
use clap::Parser;
use parking_lot::Mutex;
use tokio::sync::broadcast;

use crate::gateway::{AppState, build_router, spawn_zenoh_ws_bridge};
use crate::supervisor::PluginSupervisor;
use zenarr_sdk::{init_tracing, open_router_session};

#[derive(Debug, Parser)]
#[command(name = "zenarr-core", about = "ZenArr Supervisor, Embedded Zenoh Router & Gateway")]
struct Args {
    /// HTTP/WebSocket bind address for the unified UI & API
    #[arg(long, env = "ZENARR_HTTP_BIND", default_value = "0.0.0.0:8484")]
    http_bind: SocketAddr,

    /// Unix domain socket path for intra-container micro-plugin Zenoh IPC
    #[arg(long, env = "ZENARR_UNIX_SOCKET", default_value = "/tmp/zenarr/zenoh.sock")]
    unix_socket: PathBuf,

    /// Optional TCP Zenoh router listen endpoint (use "none" to disable)
    #[arg(long, env = "ZENARR_TCP_LISTEN", default_value = "tcp/127.0.0.1:7447")]
    tcp_listen: String,

    /// Persistent configuration & SQLite directory (`/config` on TrueNAS)
    #[arg(long, env = "ZENARR_CONFIG_DIR", default_value = "/tmp/zenarr/config")]
    config_dir: PathBuf,

    /// Unified ZFS media + torrents dataset directory (`/data` on TrueNAS)
    #[arg(long, env = "ZENARR_DATA_DIR", default_value = "/tmp/zenarr/data")]
    data_dir: PathBuf,

    /// Directory containing compiled `zenarr-plugin-*` micro-plugin binaries
    #[arg(long, env = "ZENARR_PLUGIN_DIR")]
    plugin_dir: Option<PathBuf>,

    /// Directory containing built React/Vite frontend static assets
    #[arg(long, env = "ZENARR_WEB_DIR", default_value = "./web/dist")]
    web_dir: PathBuf,
}

/// Returns a Unix-socket path whose parent directory is writable by the current
/// user. TrueNAS/Docker tmpfs mounts are root-owned (0755) unless `mode=1777`
/// is set, so fall back to `<config_dir>/run/zenoh.sock` rather than crash.
fn resolve_socket_path(preferred: &std::path::Path, config_dir: &std::path::Path) -> PathBuf {
    fn dir_writable(dir: &std::path::Path) -> bool {
        if std::fs::create_dir_all(dir).is_err() {
            return false;
        }
        let probe = dir.join(format!(".zenarr-probe-{}", std::process::id()));
        let ok = std::fs::write(&probe, b"").is_ok();
        let _ = std::fs::remove_file(&probe);
        ok
    }
    if let Some(parent) = preferred.parent() {
        if dir_writable(parent) {
            return preferred.to_path_buf();
        }
    }
    let fallback = config_dir.join("run").join("zenoh.sock");
    tracing::warn!(
        preferred = %preferred.display(),
        fallback = %fallback.display(),
        "Zenoh socket directory not writable; using fallback (set tmpfs mode=1777 to avoid this)"
    );
    if let Some(parent) = fallback.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    fallback
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing("zenarr-core");
    let args = Args::parse();

    std::fs::create_dir_all(args.config_dir.join("db"))?;
    std::fs::create_dir_all(args.config_dir.join("plugins"))?;
    std::fs::create_dir_all(args.data_dir.join("torrents/incomplete"))?;
    std::fs::create_dir_all(args.data_dir.join("torrents/movies"))?;
    std::fs::create_dir_all(args.data_dir.join("torrents/tv"))?;
    std::fs::create_dir_all(args.data_dir.join("media/movies"))?;
    std::fs::create_dir_all(args.data_dir.join("media/tv"))?;

    let tcp_opt = if args.tcp_listen == "none" || args.tcp_listen.is_empty() {
        None
    } else {
        Some(args.tcp_listen.clone())
    };

    let unix_socket = resolve_socket_path(&args.unix_socket, &args.config_dir);
    let session = open_router_session(&unix_socket, tcp_opt.as_deref()).await?;
    let zenoh_endpoint = format!("unixsock-stream/{}", unix_socket.display());
    tracing::info!(
        unix_endpoint = %zenoh_endpoint,
        tcp_endpoint = ?tcp_opt,
        shm = zenarr_sdk::can_use_zenoh_shm(),
        "Embedded Eclipse Zenoh 1.10 Router started"
    );

    let plugin_dir = match args.plugin_dir {
        Some(dir) => dir,
        None => std::env::current_exe()?
            .parent()
            .context("cannot resolve current executable parent dir")?
            .to_path_buf(),
    };

    let supervisor = PluginSupervisor::new(
        session.clone(),
        zenoh_endpoint.clone(),
        &plugin_dir,
        &args.config_dir,
        &args.data_dir,
    );
    supervisor.start_all().await?;

    let (ws_tx, _) = broadcast::channel(512);
    let state = AppState {
        session: session.clone(),
        supervisor: Arc::clone(&supervisor),
        zenoh_endpoint,
        tcp_endpoint: tcp_opt,
        config_dir: args.config_dir,
        data_dir: args.data_dir,
        web_dir: args.web_dir,
        started_at: Instant::now(),
        ws_tx,
        event_history: Arc::new(Mutex::new(VecDeque::with_capacity(256))),
    };

    spawn_zenoh_ws_bridge(&state);
    let app = build_router(state);

    let listener = tokio::net::TcpListener::bind(args.http_bind).await?;
    tracing::info!(http = %args.http_bind, "ZenArr Unified Gateway listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = tokio::signal::ctrl_c().await;
            tracing::info!("shutting down supervised micro-plugins...");
            supervisor.shutdown_all().await;
        })
        .await?;

    let _ = session.close().await;
    Ok(())
}
