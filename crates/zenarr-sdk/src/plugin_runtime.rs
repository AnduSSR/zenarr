//! Shared lifecycle harness for every out-of-process ZenArr micro-plugin.

use std::path::Path;
use std::time::Instant;

use anyhow::{Context, Result, anyhow};
use zenoh::Session;
use zenoh::liveliness::LivelinessToken;
use zenoh::query::Queryable;

use crate::bus::{publish_event, read_proc_rss_kib, reply_ok};
use crate::keys;
use crate::schemas::PluginManifest;

pub struct PluginRuntimeGuards {
    pub _liveliness: LivelinessToken,
    pub _info_queryable: Queryable<()>,
    pub _ping_queryable: Queryable<()>,
}

pub struct PluginIdentity {
    pub id: String,
    pub name: String,
    pub role: String,
    pub replaces: String,
    pub capabilities: Vec<String>,
}

pub async fn register_plugin_runtime(
    session: &Session,
    endpoint: &str,
    db_path: &Path,
    identity: PluginIdentity,
) -> Result<PluginRuntimeGuards> {
    let started_at = Instant::now();
    let pid = std::process::id();
    let liveliness_key = keys::plugin_liveliness(&identity.id);
    let info_key = keys::plugin_info(&identity.id);
    let ping_key = keys::plugin_ping(&identity.id);

    let liveliness = session
        .liveliness()
        .declare_token(&liveliness_key)
        .await
        .map_err(|e| anyhow!("failed declaring liveliness token {liveliness_key}: {e}"))?;

    let info_key_clone = info_key.clone();
    let endpoint_str = endpoint.to_string();
    let db_path_str = db_path.display().to_string();
    let plugin_id = identity.id.clone();

    let info_queryable = session
        .declare_queryable(&info_key)
        .callback(move |query| {
            let manifest = PluginManifest {
                id: identity.id.clone(),
                name: identity.name.clone(),
                role: identity.role.clone(),
                replaces: identity.replaces.clone(),
                version: env!("CARGO_PKG_VERSION").to_string(),
                pid,
                rss_kib: read_proc_rss_kib(pid),
                uptime_secs: started_at.elapsed().as_secs(),
                transport: endpoint_str.clone(),
                shm_enabled: true,
                db_path: db_path_str.clone(),
                capabilities: identity.capabilities.clone(),
            };
            let key = info_key_clone.clone();
            tokio::spawn(async move {
                reply_ok(&query, &key, &manifest).await;
            });
        })
        .await
        .map_err(|e| anyhow!("failed declaring info queryable {info_key}: {e}"))?;

    let ping_key_clone = ping_key.clone();
    let ping_queryable = session
        .declare_queryable(&ping_key)
        .callback(move |query| {
            let key = ping_key_clone.clone();
            tokio::spawn(async move {
                reply_ok(&query, &key, &"pong").await;
            });
        })
        .await
        .map_err(|e| anyhow!("failed declaring ping queryable {ping_key}: {e}"))?;

    let _ = publish_event(
        session,
        &format!("zenarr/events/system/plugin_online"),
        &plugin_id,
        format!("Micro-plugin '{plugin_id}' online (PID {pid}) over Zenoh Unix socket + SHM"),
        &serde_json::json!({ "plugin_id": plugin_id, "pid": pid }),
    )
    .await
    .context("startup event publish");

    Ok(PluginRuntimeGuards {
        _liveliness: liveliness,
        _info_queryable: info_queryable,
        _ping_queryable: ping_queryable,
    })
}
