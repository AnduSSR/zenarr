//! Out-of-process micro-plugin supervisor with Zenoh Liveliness & `/proc` RSS monitoring.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use chrono::Utc;
use parking_lot::Mutex;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use zenoh::Session;
use zenoh::bytes::Encoding;
use zenoh::sample::SampleKind;

use zenarr_sdk::{
    PluginLogLine, SupervisedPluginStatus, keys, read_proc_rss_kib, zenoh_query,
};

#[derive(Debug, Clone)]
pub struct PluginSpec {
    pub id: String,
    pub name: String,
    pub replaces: String,
    pub binary_name: String,
    pub binary_path: PathBuf,
    pub capabilities: Vec<String>,
}

struct ManagedPluginProcess {
    spec: PluginSpec,
    enabled: bool,
    alive_on_zenoh: bool,
    child: Option<Child>,
    pid: Option<u32>,
    started_at: Option<Instant>,
    restart_count: u32,
    ping_rtt_us: Option<u64>,
}

pub struct PluginSupervisor {
    session: Session,
    zenoh_endpoint: String,
    config_dir: PathBuf,
    data_dir: PathBuf,
    plugins: Mutex<HashMap<String, ManagedPluginProcess>>,
    plugin_order: Vec<String>,
    logs: Mutex<VecDeque<PluginLogLine>>,
}

impl PluginSupervisor {
    pub fn new(
        session: Session,
        zenoh_endpoint: String,
        plugin_dir: &Path,
        config_dir: &Path,
        data_dir: &Path,
    ) -> Arc<Self> {
        let builtin = vec![
            (
                "prowlarr",
                "ZenArr Indexer Mesh",
                "Prowlarr",
                "zenarr-plugin-prowlarr",
                vec!["Torznab XML/JSON", "Open Catalog + Loopback Swarm", "Reactive RSS Sync"],
            ),
            (
                "qbittorrent",
                "ZenArr BitTorrent Engine",
                "qBittorrent",
                "zenarr-plugin-qbittorrent",
                vec!["Embedded librqbit v9", "DHT + uTP + Peer Wire", "1 Hz Zenoh SHM Telemetry"],
            ),
            (
                "radarr",
                "ZenArr Movie Manager",
                "Radarr",
                "zenarr-plugin-radarr",
                vec!["Quality Profiles & Scoring", "Auto-Grab Choreography", "ZFS Atomic Hardlinker"],
            ),
            (
                "sonarr",
                "ZenArr TV Series Manager",
                "Sonarr",
                "zenarr-plugin-sonarr",
                vec!["SxxExx & Season Pack Parser", "Episode Air Calendar", "ZFS Atomic Hardlinker"],
            ),
            (
                "seerr",
                "ZenArr Discovery & Requests",
                "Seerr (Overseerr/Jellyseerr)",
                "zenarr-plugin-seerr",
                vec!["Unified Movie & TV Discovery", "Users & Auto-Approve Quotas", "Jellyfin/Plex/Emby Sync"],
            ),
        ];

        let mut map = HashMap::new();
        let mut order = Vec::new();

        for (id, name, replaces, bin, caps) in builtin {
            let binary_path = plugin_dir.join(bin);
            order.push(id.to_string());
            map.insert(
                id.to_string(),
                ManagedPluginProcess {
                    spec: PluginSpec {
                        id: id.to_string(),
                        name: name.to_string(),
                        replaces: replaces.to_string(),
                        binary_name: bin.to_string(),
                        binary_path,
                        capabilities: caps.into_iter().map(String::from).collect(),
                    },
                    enabled: true,
                    alive_on_zenoh: false,
                    child: None,
                    pid: None,
                    started_at: None,
                    restart_count: 0,
                    ping_rtt_us: None,
                },
            );
        }

        // Also discover external 3rd-party `zenarr-plugin-*` executables in `/config/plugins`
        let custom_dir = config_dir.join("plugins");
        if let Ok(entries) = std::fs::read_dir(&custom_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if let Some(fname) = path.file_name().and_then(|s| s.to_str()) {
                    if let Some(id) = fname.strip_prefix("zenarr-plugin-") {
                        if !map.contains_key(id) && path.is_file() {
                            order.push(id.to_string());
                            map.insert(
                                id.to_string(),
                                ManagedPluginProcess {
                                    spec: PluginSpec {
                                        id: id.to_string(),
                                        name: format!("Custom Plugin ({id})"),
                                        replaces: "3rd-Party Extension".to_string(),
                                        binary_name: fname.to_string(),
                                        binary_path: path,
                                        capabilities: vec!["External Zenoh Micro-Plugin".to_string()],
                                    },
                                    enabled: true,
                                    alive_on_zenoh: false,
                                    child: None,
                                    pid: None,
                                    started_at: None,
                                    restart_count: 0,
                                    ping_rtt_us: None,
                                },
                            );
                        }
                    }
                }
            }
        }

        Arc::new(Self {
            session,
            zenoh_endpoint,
            config_dir: config_dir.to_path_buf(),
            data_dir: data_dir.to_path_buf(),
            plugins: Mutex::new(map),
            plugin_order: order,
            logs: Mutex::new(VecDeque::with_capacity(400)),
        })
    }

    pub async fn start_all(self: &Arc<Self>) -> Result<()> {
        self.spawn_liveliness_watcher();

        let ids = self.plugin_order.clone();
        for id in ids {
            if let Err(err) = self.spawn_plugin(&id) {
                tracing::error!(plugin = %id, error = %err, "failed to launch micro-plugin");
            }
        }

        self.spawn_watchdog_loop();
        Ok(())
    }

    fn spawn_plugin(self: &Arc<Self>, plugin_id: &str) -> Result<()> {
        let mut guard = self.plugins.lock();
        let entry = guard
            .get_mut(plugin_id)
            .ok_or_else(|| anyhow!("unknown plugin '{plugin_id}'"))?;

        if !entry.spec.binary_path.exists() {
            bail!(
                "plugin binary not found at {}",
                entry.spec.binary_path.display()
            );
        }

        // Terminate any existing child handle first
        if let Some(mut old_child) = entry.child.take() {
            let _ = old_child.start_kill();
        }

        let mut cmd = Command::new(&entry.spec.binary_path);
        cmd.env("ZENARR_ENDPOINT", &self.zenoh_endpoint)
            .env("ZENARR_CONFIG_DIR", &self.config_dir)
            .env("ZENARR_DATA_DIR", &self.data_dir)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        if let Ok(tmdb) = std::env::var("TMDB_API_KEY") {
            cmd.env("TMDB_API_KEY", tmdb);
        }

        let mut child = cmd.spawn().with_context(|| {
            format!(
                "failed spawning micro-plugin {}",
                entry.spec.binary_path.display()
            )
        })?;

        let pid = child.id();
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();

        entry.pid = pid;
        entry.started_at = Some(Instant::now());
        entry.child = Some(child);
        entry.enabled = true;
        drop(guard);

        tracing::info!(plugin = %plugin_id, pid = ?pid, "spawned out-of-process micro-plugin");

        if let Some(out) = stdout {
            self.pipe_stream(plugin_id.to_string(), "stdout", out);
        }
        if let Some(err) = stderr {
            self.pipe_stream(plugin_id.to_string(), "stderr", err);
        }

        Ok(())
    }

    fn pipe_stream<R>(self: &Arc<Self>, plugin_id: String, stream_name: &'static str, reader: R)
    where
        R: tokio::io::AsyncRead + Unpin + Send + 'static,
    {
        let sup = Arc::clone(self);
        tokio::spawn(async move {
            let mut lines = BufReader::new(reader).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let entry = PluginLogLine {
                    plugin_id: plugin_id.clone(),
                    timestamp: Utc::now().to_rfc3339(),
                    stream: stream_name.to_string(),
                    line,
                };
                {
                    let mut logs = sup.logs.lock();
                    if logs.len() >= 350 {
                        logs.pop_front();
                    }
                    logs.push_back(entry.clone());
                }
                if let Ok(bytes) = serde_json::to_vec(&entry) {
                    let _ = sup
                        .session
                        .put(keys::plugin_logs(&plugin_id), bytes)
                        .encoding(Encoding::APPLICATION_JSON)
                        .await;
                }
            }
        });
    }

    fn spawn_liveliness_watcher(self: &Arc<Self>) {
        let sup = Arc::clone(self);
        tokio::spawn(async move {
            let sub = match sup
                .session
                .liveliness()
                .declare_subscriber(keys::LIVELINESS_WILDCARD)
                .await
            {
                Ok(s) => s,
                Err(e) => {
                    tracing::error!(error = %e, "failed declaring Zenoh liveliness subscriber");
                    return;
                }
            };

            // Initial query for already-alive tokens
            if let Ok(replies) = sup
                .session
                .liveliness()
                .get(keys::LIVELINESS_WILDCARD)
                .await
            {
                while let Ok(reply) = replies.recv_async().await {
                    if let Ok(sample) = reply.result() {
                        sup.apply_liveliness(sample.key_expr().as_str(), true);
                    }
                }
            }

            while let Ok(sample) = sub.recv_async().await {
                let alive = matches!(sample.kind(), SampleKind::Put);
                sup.apply_liveliness(sample.key_expr().as_str(), alive);
            }
        });
    }

    fn apply_liveliness(&self, key_expr: &str, alive: bool) {
        if let Some(plugin_id) = key_expr.strip_prefix("zenarr/liveliness/plugin/") {
            let mut guard = self.plugins.lock();
            if let Some(entry) = guard.get_mut(plugin_id) {
                entry.alive_on_zenoh = alive;
            }
            tracing::info!(plugin = %plugin_id, alive, "Zenoh liveliness state changed");
        }
    }

    fn spawn_watchdog_loop(self: &Arc<Self>) {
        let sup = Arc::clone(self);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(3));
            loop {
                interval.tick().await;
                let mut to_respawn = Vec::new();
                let mut to_ping = Vec::new();

                {
                    let mut guard = sup.plugins.lock();
                    for (id, entry) in guard.iter_mut() {
                        if let Some(child) = entry.child.as_mut() {
                            if let Ok(Some(exit_status)) = child.try_wait() {
                                tracing::warn!(
                                    plugin = %id,
                                    status = %exit_status,
                                    "micro-plugin process exited"
                                );
                                entry.child = None;
                                entry.pid = None;
                                entry.started_at = None;
                                entry.alive_on_zenoh = false;
                                if entry.enabled {
                                    entry.restart_count += 1;
                                    to_respawn.push(id.clone());
                                }
                            }
                        } else if entry.enabled {
                            entry.restart_count += 1;
                            to_respawn.push(id.clone());
                        }

                        if entry.alive_on_zenoh {
                            to_ping.push(id.clone());
                        } else {
                            entry.ping_rtt_us = None;
                        }
                    }
                }

                for id in to_respawn {
                    let _ = sup.spawn_plugin(&id);
                }

                // Measure live microsecond IPC RTT over Zenoh Unix socket
                for id in to_ping {
                    let t0 = Instant::now();
                    let ping_key = keys::plugin_ping(&id);
                    let res = zenoh_query::<(), String>(
                        &sup.session,
                        &ping_key,
                        None,
                        Duration::from_millis(800),
                    )
                    .await;
                    if res.is_ok() {
                        let rtt = t0.elapsed().as_micros() as u64;
                        let mut guard = sup.plugins.lock();
                        if let Some(entry) = guard.get_mut(&id) {
                            entry.ping_rtt_us = Some(rtt);
                        }
                    }
                }
            }
        });
    }

    pub async fn control_plugin(self: &Arc<Self>, plugin_id: &str, action: &str) -> Result<()> {
        match action {
            "stop" => {
                let child_to_kill = {
                    let mut guard = self.plugins.lock();
                    let entry = guard
                        .get_mut(plugin_id)
                        .ok_or_else(|| anyhow!("unknown plugin '{plugin_id}'"))?;
                    entry.enabled = false;
                    entry.pid = None;
                    entry.started_at = None;
                    entry.ping_rtt_us = None;
                    entry.child.take()
                };
                if let Some(mut child) = child_to_kill {
                    let _ = child.kill().await;
                }
                Ok(())
            }
            "start" => self.spawn_plugin(plugin_id),
            "restart" => {
                {
                    let mut guard = self.plugins.lock();
                    if let Some(entry) = guard.get_mut(plugin_id) {
                        entry.restart_count += 1;
                    }
                }
                self.spawn_plugin(plugin_id)
            }
            other => bail!("unsupported supervisor action '{other}'"),
        }
    }

    pub fn snapshot(&self) -> Vec<SupervisedPluginStatus> {
        let guard = self.plugins.lock();
        self.plugin_order
            .iter()
            .filter_map(|id| {
                let p = guard.get(id)?;
                let rss_kib = p.pid.map(read_proc_rss_kib).unwrap_or(0);
                Some(SupervisedPluginStatus {
                    id: p.spec.id.clone(),
                    name: p.spec.name.clone(),
                    replaces: p.spec.replaces.clone(),
                    binary: p.spec.binary_name.clone(),
                    enabled: p.enabled,
                    alive_on_zenoh: p.alive_on_zenoh,
                    process_running: p.pid.is_some(),
                    pid: p.pid,
                    rss_kib,
                    restart_count: p.restart_count,
                    uptime_secs: p
                        .started_at
                        .map(|t| t.elapsed().as_secs())
                        .unwrap_or(0),
                    ping_rtt_us: p.ping_rtt_us,
                    capabilities: p.spec.capabilities.clone(),
                })
            })
            .collect()
    }

    pub fn recent_logs(&self) -> Vec<PluginLogLine> {
        self.logs.lock().iter().cloned().collect()
    }

    pub async fn shutdown_all(&self) {
        let mut children = Vec::new();
        {
            let mut guard = self.plugins.lock();
            for entry in guard.values_mut() {
                entry.enabled = false;
                if let Some(child) = entry.child.take() {
                    children.push(child);
                }
            }
        }
        for mut child in children {
            let _ = child.kill().await;
        }
    }
}
