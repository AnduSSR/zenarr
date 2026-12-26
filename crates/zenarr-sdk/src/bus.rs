//! Eclipse Zenoh 1.10 IPC (`unixsock-stream`) + POSIX Shared Memory (`shared_memory`) helpers.

use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use chrono::Utc;
use serde::{Serialize, de::DeserializeOwned};
use uuid::Uuid;
use zenoh::bytes::Encoding;
use zenoh::query::{ConsolidationMode, Query, QueryTarget};
use zenoh::{Config, Session};

use crate::schemas::{BusResponse, ZenohEventEnvelope};

/// Checks whether the OS `RLIMIT_MEMLOCK` is large enough for Zenoh 1.10's POSIX SHM pools.
///
/// `zenoh-shm` calls `mlock()` on every SHM pool creation *and* every peer segment mapping.
/// On Linux/TrueNAS Docker containers without `ulimits.memlock = -1`, `Max locked memory` defaults
/// to 64 KiB – 8 MiB per UID across all processes, causing `mlock()` to fail with `OS error 12`
/// (`ENOMEM`) and silently drop replies larger than `message_size_threshold`.
pub fn can_use_zenoh_shm() -> bool {
    if let Ok(v) = std::env::var("ZENARR_SHM") {
        let v = v.trim().to_ascii_lowercase();
        if matches!(v.as_str(), "0" | "false" | "off" | "no") {
            return false;
        }
        if matches!(v.as_str(), "force") {
            return true;
        }
    }

    if let Ok(limits) = std::fs::read_to_string("/proc/self/limits") {
        for line in limits.lines() {
            if let Some(rest) = line.strip_prefix("Max locked memory") {
                if let Some(soft) = rest.split_whitespace().next() {
                    if soft.eq_ignore_ascii_case("unlimited") {
                        return true;
                    }
                    if let Ok(bytes) = soft.parse::<u64>() {
                        // Require >= 512 MiB memlock headroom for 6 processes cross-mapping pools
                        return bytes >= 512 * 1024 * 1024;
                    }
                }
                return false;
            }
        }
    }
    false
}

fn shm_transport_json(shm_enabled: bool) -> serde_json::Value {
    if shm_enabled {
        serde_json::json!({
            "enabled": true,
            "mode": "lazy",
            "transport_optimization": {
                "enabled": true,
                "pool_size": 4194304,
                "message_size_threshold": 4096,
                "messages": ["put", "query", "reply"]
            }
        })
    } else {
        serde_json::json!({
            "enabled": false
        })
    }
}

/// Opens an embedded Zenoh 1.10 Router listening on a Unix Domain Stream Socket
/// (and optional TCP port), enabling POSIX Shared Memory when `RLIMIT_MEMLOCK` permits.
pub async fn open_router_session(
    unix_socket_path: &Path,
    tcp_listen: Option<&str>,
) -> Result<Session> {
    if let Some(parent) = unix_socket_path.parent() {
        std::fs::create_dir_all(parent).with_context(|| {
            format!(
                "failed to create Zenoh Unix socket parent dir {}",
                parent.display()
            )
        })?;
    }
    if unix_socket_path.exists() {
        let _ = std::fs::remove_file(unix_socket_path);
    }

    let unix_locator = format!("unixsock-stream/{}", unix_socket_path.display());
    let mut endpoints = vec![unix_locator];
    if let Some(tcp) = tcp_listen {
        if !tcp.trim().is_empty() && tcp != "none" {
            endpoints.push(tcp.to_string());
        }
    }

    let shm_enabled = can_use_zenoh_shm();
    let cfg_json = serde_json::json!({
        "mode": "router",
        "listen": {
            "endpoints": endpoints
        },
        "scouting": {
            "multicast": { "enabled": false },
            "gossip": { "enabled": true }
        },
        "transport": {
            "shared_memory": shm_transport_json(shm_enabled)
        }
    });

    let config = Config::from_json5(&cfg_json.to_string())
        .map_err(|e| anyhow!("invalid Zenoh router config: {e}"))?;
    zenoh::open(config)
        .await
        .map_err(|e| anyhow!("failed to open Zenoh router session: {e}"))
}

/// Opens a Zenoh 1.10 Client session for an out-of-process micro-plugin,
/// connecting over `unixsock-stream` (+ POSIX Shared Memory when `RLIMIT_MEMLOCK` permits).
pub async fn open_plugin_session(endpoint: &str) -> Result<Session> {
    let shm_enabled = can_use_zenoh_shm();
    let cfg_json = serde_json::json!({
        "mode": "client",
        "connect": {
            "endpoints": [endpoint]
        },
        "scouting": {
            "multicast": { "enabled": false }
        },
        "transport": {
            "shared_memory": shm_transport_json(shm_enabled)
        }
    });

    let config = Config::from_json5(&cfg_json.to_string())
        .map_err(|e| anyhow!("invalid Zenoh plugin client config: {e}"))?;
    zenoh::open(config)
        .await
        .map_err(|e| anyhow!("failed to connect micro-plugin to Zenoh router at {endpoint}: {e}"))
}

/// Performs a typed RPC request over a Zenoh Queryable (`session.get`).
pub async fn zenoh_query<Req, Resp>(
    session: &Session,
    key_expr: &str,
    payload: Option<&Req>,
    timeout: Duration,
) -> Result<Resp>
where
    Req: Serialize + ?Sized,
    Resp: DeserializeOwned,
{
    let mut builder = session
        .get(key_expr)
        .target(QueryTarget::BestMatching)
        .consolidation(ConsolidationMode::None)
        .timeout(timeout);

    if let Some(body) = payload {
        let bytes = serde_json::to_vec(body)?;
        builder = builder.payload(bytes).encoding(Encoding::APPLICATION_JSON);
    }

    let replies = builder
        .await
        .map_err(|e| anyhow!("Zenoh get({key_expr}) failed: {e}"))?;

    while let Ok(reply) = replies.recv_async().await {
        match reply.result() {
            Ok(sample) => {
                let raw = sample.payload().to_bytes();
                let env: BusResponse<Resp> = serde_json::from_slice(&raw).with_context(|| {
                    format!(
                        "invalid BusResponse JSON from {key_expr}: {}",
                        String::from_utf8_lossy(&raw)
                    )
                })?;
                if env.ok {
                    if let Some(data) = env.data {
                        return Ok(data);
                    }
                    bail!("empty data in ok response from {key_expr}");
                } else {
                    bail!(
                        "{}",
                        env.error
                            .unwrap_or_else(|| format!("plugin error on {key_expr}"))
                    );
                }
            }
            Err(err) => {
                let raw = err.payload().to_bytes();
                bail!(
                    "Zenoh reply error from {key_expr}: {}",
                    String::from_utf8_lossy(&raw)
                );
            }
        }
    }

    bail!("no active micro-plugin answered Zenoh query '{key_expr}' (check plugin liveliness)")
}

/// Raw JSON passthrough query used by the `zenarr-core` HTTP gateway.
pub async fn zenoh_query_json(
    session: &Session,
    key_expr: &str,
    payload: Option<serde_json::Value>,
    timeout: Duration,
) -> Result<serde_json::Value> {
    zenoh_query::<serde_json::Value, serde_json::Value>(
        session,
        key_expr,
        payload.as_ref(),
        timeout,
    )
    .await
}

pub fn decode_query_payload<T: DeserializeOwned>(query: &Query) -> Result<T> {
    let zbytes = query
        .payload()
        .ok_or_else(|| anyhow!("missing JSON payload on Zenoh query '{}'", query.key_expr()))?;
    let bytes = zbytes.to_bytes();
    serde_json::from_slice(&bytes).with_context(|| {
        format!(
            "failed to deserialize payload on '{}': {}",
            query.key_expr(),
            String::from_utf8_lossy(&bytes)
        )
    })
}

pub fn decode_optional_payload<T: DeserializeOwned + Default>(query: &Query) -> Result<T> {
    match query.payload() {
        Some(zbytes) => {
            let bytes = zbytes.to_bytes();
            if bytes.is_empty() {
                Ok(T::default())
            } else {
                Ok(serde_json::from_slice(&bytes)?)
            }
        }
        None => Ok(T::default()),
    }
}

pub async fn reply_ok<T: Serialize>(query: &Query, key_expr: &str, data: &T) {
    let env = BusResponse::success(data);
    if let Ok(bytes) = serde_json::to_vec(&env) {
        if let Err(e) = query
            .reply(key_expr, bytes)
            .encoding(Encoding::APPLICATION_JSON)
            .await
        {
            tracing::warn!(key_expr, error = %e, "failed sending Zenoh query reply");
        }
    }
}

pub async fn reply_err(query: &Query, key_expr: &str, msg: impl Into<String>) {
    let env: BusResponse<serde_json::Value> = BusResponse::err(msg);
    if let Ok(bytes) = serde_json::to_vec(&env) {
        let _ = query
            .reply(key_expr, bytes)
            .encoding(Encoding::APPLICATION_JSON)
            .await;
    }
}

pub async fn reply_result<T: Serialize>(query: &Query, key_expr: &str, res: Result<T>) {
    match res {
        Ok(val) => reply_ok(query, key_expr, &val).await,
        Err(err) => reply_err(query, key_expr, format!("{err:#}")).await,
    }
}

/// Publishes a structured domain event onto the Zenoh bus (`zenarr/events/**`).
pub async fn publish_event<T: Serialize>(
    session: &Session,
    key_expr: &str,
    plugin_id: &str,
    summary: impl Into<String>,
    data: &T,
) -> Result<()> {
    let envelope = ZenohEventEnvelope {
        event_id: Uuid::new_v4().to_string(),
        timestamp: Utc::now().to_rfc3339(),
        key_expr: key_expr.to_string(),
        plugin_id: plugin_id.to_string(),
        summary: summary.into(),
        data,
    };
    let bytes = serde_json::to_vec(&envelope)?;
    session
        .put(key_expr, bytes)
        .encoding(Encoding::APPLICATION_JSON)
        .await
        .map_err(|e| anyhow!("Zenoh put({key_expr}) failed: {e}"))
}

/// Reads a Linux process's Resident Set Size (RSS) in KiB from `/proc/<pid>/statm`.
pub fn read_proc_rss_kib(pid: u32) -> u64 {
    let path = format!("/proc/{pid}/statm");
    if let Ok(contents) = std::fs::read_to_string(path) {
        if let Some(rss_pages) = contents
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse::<u64>().ok())
        {
            return rss_pages * 4; // 4 KiB page size on x86_64/aarch64 Linux
        }
    }
    0
}

pub fn init_tracing(service_name: &str) {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,librqbit=warn,zenoh=warn"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .compact()
        .try_init();
    tracing::info!(service = service_name, pid = std::process::id(), "initialized service");
}

pub fn open_sqlite_wal(db_path: &Path) -> Result<rusqlite::Connection> {
    if let Some(parent) = db_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let conn = rusqlite::Connection::open(db_path)
        .with_context(|| format!("failed opening SQLite database {}", db_path.display()))?;
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;
         PRAGMA foreign_keys = ON;
         PRAGMA busy_timeout = 5000;",
    )?;
    Ok(conn)
}
