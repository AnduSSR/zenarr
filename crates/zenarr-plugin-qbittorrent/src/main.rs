//! `zenarr-plugin-qbittorrent` — Out-of-process BitTorrent Engine Micro-Plugin.
//!
//! Supervises a genuine headless `qbittorrent-nox` (`libtorrent-rasterbar`) daemon over localhost
//! WebAPI v2 for full private/public tracker compatibility (FileList, Torznab, TCP + μTP, PEX,
//! DHT, UPnP, fastresume persistence), while keeping `librqbit` v9 for `.torrent`/magnet pre-flight
//! validation, the offline Creative Commons loopback swarm, and bare-metal fallback when
//! `qbittorrent-nox` is not installed.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::Utc;
use clap::Parser;
use librqbit::api::TorrentIdOrHash;
use librqbit::{
    AddTorrent, AddTorrentOptions, Api, CreateTorrentOptions, DhtSessionConfig, ListenerMode,
    ListenerOptions, Magnet, Session, SessionOptions, TorrentStatsState, torrent_from_bytes,
};
use parking_lot::Mutex;
use reqwest::multipart::{Form, Part};
use rusqlite::{Connection, OptionalExtension, params};
use serde::Deserialize;
use serde_json::json;
use zenoh::bytes::Encoding;

use zenarr_sdk::{
    DemoSeedInfo, MediaReference, PluginIdentity, TorrentActionKind, TorrentActionRequest,
    TorrentAddRequest, TorrentCompletedEvent, TorrentStatus, TorrentTelemetrySnapshot,
    decode_query_payload, init_tracing, keys, open_plugin_session, open_sqlite_wal, publish_event,
    register_plugin_runtime, reply_result,
};

#[derive(Debug, Parser)]
struct Args {
    #[arg(long, env = "ZENARR_ENDPOINT", default_value = "unixsock-stream//tmp/zenarr/zenoh.sock")]
    endpoint: String,
    #[arg(long, env = "ZENARR_CONFIG_DIR", default_value = "/tmp/zenarr/config")]
    config_dir: PathBuf,
    #[arg(long, env = "ZENARR_DATA_DIR", default_value = "/tmp/zenarr/data")]
    data_dir: PathBuf,
    #[arg(long, env = "ZENARR_BT_PORT", default_value_t = 0)]
    bt_port: u16,
    #[arg(long, env = "ZENARR_BT_DHT", default_value_t = false)]
    enable_dht: bool,
    #[arg(long, env = "ZENARR_QBIT_INTERNAL_PORT", default_value_t = 18085)]
    internal_webui_port: u16,
}

#[derive(Debug, Clone)]
struct PersistedTorrentMeta {
    info_hash: String,
    name: String,
    category: String,
    save_path: String,
    media_ref: Option<MediaReference>,
    added_at: String,
    completed_at: Option<String>,
}

struct NoxBackend {
    base_url: String,
    version: String,
    bt_port: u16,
    tracker_diag_cache: Mutex<HashMap<String, (Instant, Option<String>)>>,
    files_cache: Mutex<HashMap<String, Vec<String>>>,
}

struct QBitState {
    nox: Option<Arc<NoxBackend>>,
    http: reqwest::Client,
    api: Api,
    dl_session: Arc<Session>,
    db: Mutex<Connection>,
    data_dir: PathBuf,
    enable_dht: bool,
    demo_seeds: Vec<DemoSeedInfo>,
    _seeder_session: Arc<Session>,
}

#[derive(Debug, Deserialize)]
struct NoxTorrentInfo {
    #[serde(default)]
    hash: String,
    #[serde(default)]
    infohash_v1: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    size: u64,
    #[serde(default)]
    total_size: u64,
    #[serde(default)]
    completed: u64,
    #[serde(default)]
    amount_left: i64,
    #[serde(default)]
    uploaded: u64,
    #[serde(default)]
    dlspeed: u64,
    #[serde(default)]
    upspeed: u64,
    #[serde(default)]
    progress: f64,
    #[serde(default)]
    eta: i64,
    #[serde(default)]
    state: String,
    #[serde(default)]
    category: String,
    #[serde(default)]
    save_path: String,
    #[serde(default)]
    content_path: String,
    #[serde(default)]
    num_seeds: i64,
    #[serde(default)]
    num_leechs: i64,
    #[serde(default)]
    num_complete: i64,
}

#[derive(Debug, Deserialize)]
struct NoxTrackerEntry {
    #[serde(default)]
    url: String,
    #[serde(default)]
    status: i32,
    #[serde(default)]
    tier: i32,
    #[serde(default)]
    num_seeds: i64,
    #[serde(default)]
    num_peers: i64,
    #[serde(default)]
    msg: String,
}

#[derive(Debug, Deserialize)]
struct NoxFileEntry {
    name: String,
    #[serde(default)]
    size: u64,
}

enum ResolvedTorrentInput {
    Bytes {
        raw: Vec<u8>,
        info_hash: String,
        parsed_name: Option<String>,
    },
    Magnet {
        uri: String,
        info_hash: String,
        parsed_name: Option<String>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing("zenarr-plugin-qbittorrent");
    let args = Args::parse();

    let torrents_root = args.data_dir.join("torrents");
    std::fs::create_dir_all(torrents_root.join("movies"))?;
    std::fs::create_dir_all(torrents_root.join("tv"))?;
    std::fs::create_dir_all(torrents_root.join("general"))?;

    let db_path = args.config_dir.join("db/qbittorrent.db");
    let conn = open_sqlite_wal(&db_path)?;
    init_db(&conn)?;

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .user_agent("ZenArr/0.1")
        .build()?;

    let effective_bt_port = if args.bt_port == 0 { 6881 } else { args.bt_port };
    let nox = maybe_start_qbittorrent_nox(
        &http,
        &args.config_dir,
        &torrents_root,
        args.internal_webui_port,
        effective_bt_port,
        args.enable_dht,
    )
    .await?;

    // Embedded librqbit session:
    // - When qbittorrent-nox is active, bind loopback ephemeral port (127.0.0.1:0) solely for
    //   offline open-media demo swarm transfers so qbittorrent-nox owns 0.0.0.0:<bt_port> (TCP+μTP).
    // - When qbittorrent-nox is absent (e.g. bare `cargo run` dev host), bind 0.0.0.0:<bt_port>.
    let rqbit_listen: SocketAddr = if nox.is_some() {
        "127.0.0.1:0".parse()?
    } else {
        format!("0.0.0.0:{}", args.bt_port).parse()?
    };
    let dl_opts = SessionOptions {
        dht: if nox.is_none() && args.enable_dht {
            Some(DhtSessionConfig {
                persistence: None,
                ..Default::default()
            })
        } else {
            None
        },
        disable_trackers: false,
        fastresume: false,
        persistence: None,
        listen: Some(ListenerOptions {
            mode: ListenerMode::TcpOnly,
            listen_addr: rqbit_listen,
            ipv4_only: true,
            ..Default::default()
        }),
        disable_local_service_discovery: true,
        ipv4_only: true,
        client_name_and_version: Some("ZenArr-rqbit/0.1 (librqbit 9.1)".to_string()),
        ..Default::default()
    };

    let dl_session = Session::new_with_opts(torrents_root.clone(), dl_opts)
        .await
        .context("failed initializing librqbit session")?;
    let api = Api::new(Arc::clone(&dl_session), None);

    // Local loopback seeder vault for instant end-to-end Creative Commons demo transfers
    let vault_dir = args.config_dir.join("open-media-seed-vault");
    std::fs::create_dir_all(&vault_dir)?;
    let (seeder_session, demo_seeds) = bootstrap_open_media_swarm(&vault_dir).await?;

    let engine_caps = if let Some(ref nb) = nox {
        vec![
            format!("qbittorrent-nox ({})", nb.version),
            "libtorrent-tcp-utp-pex-dht".to_string(),
            "private-tracker-compatible".to_string(),
            "zenoh-telemetry".to_string(),
        ]
    } else {
        vec![
            "librqbit-v9".to_string(),
            "peer-wire-tcp".to_string(),
            "sha1-piece-verify".to_string(),
            "zenoh-telemetry".to_string(),
        ]
    };

    let session = open_plugin_session(&args.endpoint).await?;
    let _guards = register_plugin_runtime(
        &session,
        &args.endpoint,
        &db_path,
        PluginIdentity {
            id: "qbittorrent".to_string(),
            name: "ZenArr BitTorrent Engine".to_string(),
            role: "download_client".to_string(),
            replaces: "qBittorrent".to_string(),
            capabilities: engine_caps,
        },
    )
    .await?;

    let state = Arc::new(QBitState {
        nox,
        http,
        api,
        dl_session,
        db: Mutex::new(conn),
        data_dir: args.data_dir.clone(),
        enable_dht: args.enable_dht,
        demo_seeds,
        _seeder_session: seeder_session,
    });

    // 1. Queryable: zenarr/torrent/list
    let st_list = Arc::clone(&state);
    let _q_list = session
        .declare_queryable(keys::torrent::LIST)
        .callback(move |query| {
            let st = Arc::clone(&st_list);
            tokio::spawn(async move {
                let res = st.collect_torrents().await;
                reply_result(&query, keys::torrent::LIST, res).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 2. Queryable: zenarr/torrent/add
    let st_add = Arc::clone(&state);
    let sess_add = session.clone();
    let _q_add = session
        .declare_queryable(keys::torrent::ADD)
        .callback(move |query| {
            let st = Arc::clone(&st_add);
            let z = sess_add.clone();
            tokio::spawn(async move {
                let res = async {
                    let req: TorrentAddRequest = decode_query_payload(&query)?;
                    st.add_torrent(&z, req).await
                }
                .await;
                reply_result(&query, keys::torrent::ADD, res).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 3. Queryable: zenarr/torrent/action
    let st_act = Arc::clone(&state);
    let _q_act = session
        .declare_queryable(keys::torrent::ACTION)
        .callback(move |query| {
            let st = Arc::clone(&st_act);
            tokio::spawn(async move {
                let res = async {
                    let req: TorrentActionRequest = decode_query_payload(&query)?;
                    st.perform_action(req).await
                }
                .await;
                reply_result(&query, keys::torrent::ACTION, res).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 4. Queryable: zenarr/torrent/config
    let st_cfg = Arc::clone(&state);
    let _q_cfg = session
        .declare_queryable(keys::torrent::CONFIG)
        .callback(move |query| {
            let st = Arc::clone(&st_cfg);
            tokio::spawn(async move {
                let cfg = if let Some(ref nb) = st.nox {
                    json!({
                        "engine": format!("qBittorrent-nox {} (libtorrent TCP+μTP)", nb.version),
                        "listen_addr": format!("0.0.0.0:{}", nb.bt_port),
                        "dht_enabled": st.enable_dht,
                        "torrents_root": st.data_dir.join("torrents").display().to_string(),
                        "categories": ["movies", "tv", "general"],
                        "loopback_swarm_seeds": st.demo_seeds.len(),
                    })
                } else {
                    json!({
                        "engine": "librqbit 9.1.0 (Pure Rust fallback)",
                        "listen_addr": st.dl_session.listen_addr().map(|a| a.to_string()),
                        "dht_enabled": st.enable_dht,
                        "torrents_root": st.data_dir.join("torrents").display().to_string(),
                        "categories": ["movies", "tv", "general"],
                        "loopback_swarm_seeds": st.demo_seeds.len(),
                    })
                };
                reply_result(&query, keys::torrent::CONFIG, Ok(cfg)).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 5. Queryable: zenarr/torrent/create_demo_seed
    let st_demo = Arc::clone(&state);
    let _q_demo = session
        .declare_queryable(keys::torrent::CREATE_DEMO_SEED)
        .callback(move |query| {
            let st = Arc::clone(&st_demo);
            tokio::spawn(async move {
                reply_result(
                    &query,
                    keys::torrent::CREATE_DEMO_SEED,
                    Ok(st.demo_seeds.clone()),
                )
                .await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 6. 800 ms Telemetry & Completion Watcher Task
    let st_mon = Arc::clone(&state);
    let sess_mon = session.clone();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(800));
        loop {
            ticker.tick().await;
            if let Err(err) = st_mon.tick_telemetry_and_completions(&sess_mon).await {
                tracing::warn!(error = %err, "torrent monitor tick error");
            }
        }
    });

    tracing::info!(
        engine = state
            .nox
            .as_ref()
            .map(|n| format!("qbittorrent-nox {}", n.version))
            .unwrap_or_else(|| "librqbit-9.1".to_string()),
        bt_port = state.active_listen_port(),
        open_seeds = state.demo_seeds.len(),
        "zenarr-plugin-qbittorrent ready on Zenoh bus"
    );

    tokio::signal::ctrl_c().await?;
    Ok(())
}

async fn maybe_start_qbittorrent_nox(
    http: &reqwest::Client,
    config_dir: &Path,
    torrents_root: &Path,
    webui_port: u16,
    bt_port: u16,
    enable_dht: bool,
) -> Result<Option<Arc<NoxBackend>>> {
    if std::env::var("ZENARR_QBIT_BACKEND")
        .ok()
        .is_some_and(|v| v.eq_ignore_ascii_case("librqbit"))
    {
        return Ok(None);
    }

    let profile_dir = config_dir.join("qbittorrent-engine");
    let qbit_conf_dir = profile_dir.join("qBittorrent/config");
    let cache_dir = profile_dir.join(".cache");
    std::fs::create_dir_all(&qbit_conf_dir)?;
    std::fs::create_dir_all(&cache_dir)?;

    let probe = std::process::Command::new("qbittorrent-nox")
        .arg("--version")
        .env("HOME", &profile_dir)
        .env("XDG_CONFIG_HOME", &profile_dir)
        .env("XDG_DATA_HOME", &profile_dir)
        .env("XDG_CACHE_HOME", &cache_dir)
        .output();

    let has_nox = match probe {
        Ok(ref o) if o.status.success() => true,
        Ok(ref o) => {
            tracing::warn!(
                status = ?o.status,
                stderr = %String::from_utf8_lossy(&o.stderr).trim(),
                "qbittorrent-nox --version failed; falling back to embedded librqbit engine"
            );
            false
        }
        Err(ref e) => {
            tracing::info!(error = %e, "qbittorrent-nox not found on PATH; using embedded librqbit engine");
            false
        }
    };
    if !has_nox {
        return Ok(None);
    }

    let conf_path = qbit_conf_dir.join("qBittorrent.conf");
    let default_save = torrents_root.join("general");

    if !conf_path.exists() {
        let initial_conf = format!(
            "[LegalNotice]\nAccepted=true\n\n\
             [BitTorrent]\n\
             Session\\Port={bt_port}\n\
             Session\\DefaultSavePath={}\n\
             Session\\TempPathEnabled=false\n\n\
             [Preferences]\n\
             WebUI\\Address=127.0.0.1\n\
             WebUI\\Port={webui_port}\n\
             WebUI\\LocalHostAuth=false\n\
             WebUI\\AuthSubnetWhitelistEnabled=true\n\
             WebUI\\AuthSubnetWhitelist=127.0.0.0/8\n\
             WebUI\\CSRFProtection=false\n\
             WebUI\\HostHeaderValidation=false\n",
            default_save.display()
        );
        std::fs::write(&conf_path, initial_conf)?;
    }

    let mut child = tokio::process::Command::new("qbittorrent-nox")
        .arg(format!("--profile={}", profile_dir.display()))
        .arg(format!("--webui-port={webui_port}"))
        .env("HOME", &profile_dir)
        .env("XDG_CONFIG_HOME", &profile_dir)
        .env("XDG_DATA_HOME", &profile_dir)
        .env("XDG_CACHE_HOME", &cache_dir)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .context("failed spawning headless qbittorrent-nox")?;

    let base_url = format!("http://127.0.0.1:{webui_port}");
    let ver_url = format!("{base_url}/api/v2/app/version");
    let mut version = String::new();
    for _ in 0..50 {
        if let Ok(resp) = http.get(&ver_url).send().await {
            if resp.status().is_success() {
                version = resp.text().await.unwrap_or_default().trim().to_string();
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    if version.is_empty() {
        bail!("qbittorrent-nox did not respond on {ver_url} within 10s");
    }

    // Enforce runtime port, TCP+μTP, UPnP, DHT/PeX on every boot even if profile already existed
    let prefs = json!({
        "listen_port": bt_port,
        "random_port": false,
        "upnp": true,
        "dht": enable_dht,
        "pex": true,
        "lsd": false,
        "bittorrent_protocol": 0, // 0 = TCP and μTP
        "anonymous_mode": false,
        "auto_tmm_enabled": false,
        "save_path": default_save.to_string_lossy(),
    });
    let _ = http
        .post(format!("{base_url}/api/v2/app/setPreferences"))
        .form(&[("json", prefs.to_string())])
        .send()
        .await;

    // Watch child exit so zenarr-core supervisor self-heals if qbittorrent-nox ever dies
    tokio::spawn(async move {
        let status = child.wait().await;
        tracing::error!(?status, "headless qbittorrent-nox exited; exiting micro-plugin for supervisor respawn");
        std::process::exit(1);
    });

    tracing::info!(
        version = %version,
        bt_port,
        webui = %base_url,
        "started headless qbittorrent-nox BitTorrent engine"
    );

    Ok(Some(Arc::new(NoxBackend {
        base_url,
        version,
        bt_port,
        tracker_diag_cache: Mutex::new(HashMap::new()),
        files_cache: Mutex::new(HashMap::new()),
    })))
}

fn init_db(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS torrents_meta (
            info_hash TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            category TEXT NOT NULL,
            save_path TEXT NOT NULL,
            media_ref_json TEXT,
            added_at TEXT NOT NULL,
            completed_at TEXT,
            completion_emitted INTEGER NOT NULL DEFAULT 0,
            engine TEXT NOT NULL DEFAULT 'nox'
        );",
    )?;
    let _ = conn.execute(
        "ALTER TABLE torrents_meta ADD COLUMN engine TEXT NOT NULL DEFAULT 'nox'",
        [],
    );
    Ok(())
}

async fn resolve_torrent_input(
    http: &reqwest::Client,
    req: &TorrentAddRequest,
) -> Result<ResolvedTorrentInput> {
    if let Some(ref b64) = req.torrent_bytes_b64 {
        let raw = BASE64
            .decode(b64.trim())
            .context("invalid base64 torrent_bytes_b64")?;
        let parsed = torrent_from_bytes(&raw)
            .map_err(|e| anyhow!("invalid bencoded .torrent bytes: {e}"))?;
        let info_hash = parsed.info_hash.as_string().to_ascii_lowercase();
        let parsed_name = parsed
            .info
            .data
            .name
            .as_ref()
            .map(|b| String::from_utf8_lossy(b.as_ref()).into_owned())
            .filter(|s| !s.is_empty());
        return Ok(ResolvedTorrentInput::Bytes {
            raw,
            info_hash,
            parsed_name,
        });
    }

    let Some(ref raw_url) = req.magnet_or_url else {
        bail!("either torrent_bytes_b64 or magnet_or_url must be provided");
    };
    let url = raw_url.trim();
    if url.starts_with("http://") || url.starts_with("https://") {
        let resp = http
            .get(url)
            .send()
            .await
            .context("failed downloading .torrent file from indexer")?;
        if !resp.status().is_success() {
            bail!("indexer .torrent download returned HTTP {}", resp.status());
        }
        let raw = resp.bytes().await?.to_vec();
        let parsed = torrent_from_bytes(&raw).map_err(|e| {
            let preview: String = String::from_utf8_lossy(&raw)
                .chars()
                .take(140)
                .collect::<String>()
                .replace('\n', " ");
            anyhow!("indexer did not return a valid .torrent file ({e}): {preview}")
        })?;
        let info_hash = parsed.info_hash.as_string().to_ascii_lowercase();
        let parsed_name = parsed
            .info
            .data
            .name
            .as_ref()
            .map(|b| String::from_utf8_lossy(b.as_ref()).into_owned())
            .filter(|s| !s.is_empty());
        return Ok(ResolvedTorrentInput::Bytes {
            raw,
            info_hash,
            parsed_name,
        });
    }

    let magnet = Magnet::parse(url).with_context(|| format!("invalid magnet URI '{url}'"))?;
    let id20 = magnet
        .as_id20()
        .ok_or_else(|| anyhow!("magnet URI does not contain a v1 btih info_hash"))?;
    let info_hash = id20.as_string().to_ascii_lowercase();
    let uri = if url.len() == 40 {
        format!("magnet:?xt=urn:btih:{info_hash}")
    } else {
        url.to_string()
    };
    Ok(ResolvedTorrentInput::Magnet {
        uri,
        info_hash,
        parsed_name: magnet.name,
    })
}

impl QBitState {
    fn active_listen_port(&self) -> Option<u16> {
        if let Some(ref nb) = self.nox {
            Some(nb.bt_port)
        } else {
            self.dl_session.listen_addr().map(|a| a.port())
        }
    }

    fn load_meta_map(&self) -> Result<HashMap<String, PersistedTorrentMeta>> {
        let db = self.db.lock();
        let mut stmt = db.prepare(
            "SELECT info_hash, name, category, save_path, media_ref_json, added_at, completed_at
             FROM torrents_meta",
        )?;
        let rows = stmt.query_map([], |r| {
            let media_json: Option<String> = r.get(4)?;
            let media_ref = media_json
                .as_deref()
                .and_then(|s| serde_json::from_str::<MediaReference>(s).ok());
            Ok(PersistedTorrentMeta {
                info_hash: r.get(0)?,
                name: r.get(1)?,
                category: r.get(2)?,
                save_path: r.get(3)?,
                media_ref,
                added_at: r.get(5)?,
                completed_at: r.get(6)?,
            })
        })?;
        let mut map = HashMap::new();
        for row in rows {
            let m = row?;
            map.insert(m.info_hash.clone(), m);
        }
        Ok(map)
    }

    async fn fetch_nox_tracker_diag(&self, nb: &NoxBackend, hash: &str, swarm_seeds: i64) -> Option<String> {
        {
            let cache = nb.tracker_diag_cache.lock();
            if let Some((ts, cached)) = cache.get(hash) {
                if ts.elapsed() < Duration::from_secs(10) {
                    return cached.clone();
                }
            }
        }

        let url = format!("{}/api/v2/torrents/trackers?hash={hash}", nb.base_url);
        let entries: Vec<NoxTrackerEntry> = match self.http.get(&url).send().await {
            Ok(r) if r.status().is_success() => r.json().await.unwrap_or_default(),
            _ => return None,
        };

        let mut diag: Option<String> = None;
        let mut any_working = false;
        let mut any_contacting = false;
        let mut max_tr_seeds = swarm_seeds;

        for tr in &entries {
            if tr.tier < 0 || tr.url.starts_with("**") {
                continue;
            }
            if tr.num_seeds > max_tr_seeds {
                max_tr_seeds = tr.num_seeds;
            }
            match tr.status {
                2 => any_working = true,
                1 | 3 => any_contacting = true,
                4 => {
                    let msg = tr.msg.trim();
                    diag = Some(if msg.is_empty() {
                        format!("Tracker rejected/unreachable ({})", tr.url)
                    } else {
                        format!("Tracker error: {msg}")
                    });
                }
                _ => {}
            }
            if diag.is_none() && !tr.msg.trim().is_empty() && tr.status != 2 {
                diag = Some(format!("Tracker: {}", tr.msg.trim()));
            }
        }

        if diag.is_none() {
            if any_working && max_tr_seeds == 0 {
                let total_peers: i64 = entries
                    .iter()
                    .filter(|t| t.tier >= 0)
                    .map(|t| t.num_peers.max(0))
                    .max()
                    .unwrap_or(0);
                if total_peers == 0 {
                    diag = Some("Tracker OK — 0 active seeders right now".to_string());
                }
            } else if any_contacting && !any_working {
                diag = Some("Contacting tracker...".to_string());
            }
        }

        nb.tracker_diag_cache
            .lock()
            .insert(hash.to_string(), (Instant::now(), diag.clone()));
        diag
    }

    async fn fetch_nox_files(&self, nb: &NoxBackend, hash: &str) -> Vec<String> {
        {
            let cache = nb.files_cache.lock();
            if let Some(files) = cache.get(hash) {
                if !files.is_empty() {
                    return files.clone();
                }
            }
        }
        let url = format!("{}/api/v2/torrents/files?hash={hash}", nb.base_url);
        let entries: Vec<NoxFileEntry> = match self.http.get(&url).send().await {
            Ok(r) if r.status().is_success() => r.json().await.unwrap_or_default(),
            _ => Vec::new(),
        };
        let mut names: Vec<(bool, bool, u64, String)> = entries
            .into_iter()
            .map(|f| {
                let p = Path::new(&f.name);
                let video = zenarr_sdk::is_video_path(p);
                let non_sample = video && !zenarr_sdk::is_sample_path(p);
                (non_sample, video, f.size, f.name)
            })
            .collect();
        names.sort_by(|a, b| (b.0, b.1, b.2).cmp(&(a.0, a.1, a.2)));
        let ordered: Vec<String> = names.into_iter().map(|(_, _, _, n)| n).collect();
        if !ordered.is_empty() {
            nb.files_cache
                .lock()
                .insert(hash.to_string(), ordered.clone());
        }
        ordered
    }

    async fn collect_nox_torrents(
        &self,
        nb: &NoxBackend,
        meta_map: &HashMap<String, PersistedTorrentMeta>,
    ) -> Result<Vec<TorrentStatus>> {
        let url = format!("{}/api/v2/torrents/info", nb.base_url);
        let items: Vec<NoxTorrentInfo> = self
            .http
            .get(&url)
            .send()
            .await
            .context("failed querying local qbittorrent-nox WebAPI")?
            .json()
            .await
            .context("invalid JSON from local qbittorrent-nox /api/v2/torrents/info")?;

        let mut out = Vec::with_capacity(items.len());
        for (idx, item) in items.into_iter().enumerate() {
            let info_hash = if !item.hash.is_empty() {
                item.hash.to_ascii_lowercase()
            } else {
                item.infohash_v1.to_ascii_lowercase()
            };
            if info_hash.is_empty() {
                continue;
            }
            let persisted = meta_map.get(&info_hash);

            let total_bytes = if item.size > 0 {
                item.size
            } else {
                item.total_size
            };
            let is_finished = total_bytes > 0 && (item.amount_left == 0 || item.progress >= 1.0);

            let state_str = match item.state.as_str() {
                "uploading" | "stalledUP" | "forcedUP" | "queuedUP" | "checkingUP" => "seeding",
                "pausedUP" | "stoppedUP" => "completed",
                "pausedDL" | "stoppedDL" => {
                    if is_finished {
                        "completed"
                    } else {
                        "paused"
                    }
                }
                "error" | "missingFiles" => "error",
                "metaDL" | "forcedMetaDL" | "allocating" | "checkingDL" | "checkingResumeData"
                | "moving" => "initializing",
                _ => {
                    if is_finished {
                        "seeding"
                    } else {
                        "downloading"
                    }
                }
            };

            let progress_bytes = if is_finished {
                total_bytes
            } else {
                item.completed.min(total_bytes)
            };
            let progress_pct = if is_finished {
                100.0
            } else if total_bytes > 0 {
                ((progress_bytes as f64 / total_bytes as f64) * 100.0).clamp(0.0, 100.0)
            } else {
                (item.progress * 100.0).clamp(0.0, 100.0)
            };

            let peers_connected = (item.num_seeds.max(0) + item.num_leechs.max(0)) as u32;
            let eta_secs = if item.eta > 0 && item.eta < 8_640_000 && !is_finished {
                Some(item.eta as u64)
            } else {
                None
            };

            let save_path = if !item.save_path.is_empty() {
                item.save_path.clone()
            } else {
                persisted
                    .map(|m| m.save_path.clone())
                    .unwrap_or_default()
            };

            let files = if is_finished {
                self.fetch_nox_files(nb, &info_hash).await
            } else {
                nb.files_cache
                    .lock()
                    .get(&info_hash)
                    .cloned()
                    .unwrap_or_default()
            };

            let content_path = if let Some(best_rel) = files.first() {
                Some(
                    Path::new(&save_path)
                        .join(best_rel)
                        .to_string_lossy()
                        .into_owned(),
                )
            } else if !item.content_path.is_empty() {
                Some(item.content_path.clone())
            } else if !save_path.is_empty() {
                Some(save_path.clone())
            } else {
                None
            };

            let err_msg = if state_str == "error" {
                self.fetch_nox_tracker_diag(nb, &info_hash, item.num_complete)
                    .await
                    .or_else(|| Some(format!("qBittorrent state: {}", item.state)))
            } else if !is_finished && item.dlspeed == 0 && peers_connected == 0 {
                self.fetch_nox_tracker_diag(nb, &info_hash, item.num_complete)
                    .await
            } else {
                None
            };

            let category = persisted
                .map(|m| m.category.clone())
                .filter(|c| !c.is_empty())
                .or_else(|| (!item.category.is_empty()).then(|| item.category.clone()))
                .unwrap_or_else(|| "general".to_string());

            let name = if !item.name.is_empty() {
                item.name
            } else {
                persisted
                    .map(|m| m.name.clone())
                    .unwrap_or_else(|| info_hash.clone())
            };

            out.push(TorrentStatus {
                id: idx + 1,
                info_hash,
                name,
                state: state_str.to_string(),
                category,
                progress_pct,
                progress_bytes,
                total_bytes,
                uploaded_bytes: item.uploaded,
                download_speed_bps: item.dlspeed,
                upload_speed_bps: item.upspeed,
                peers_connected,
                eta_secs,
                save_path,
                content_path,
                files,
                added_at: persisted
                    .map(|m| m.added_at.clone())
                    .unwrap_or_else(|| Utc::now().to_rfc3339()),
                completed_at: persisted.and_then(|m| m.completed_at.clone()),
                media_ref: persisted.and_then(|m| m.media_ref.clone()),
                error: err_msg,
            });
        }

        Ok(out)
    }

    fn collect_rqbit_torrents(
        &self,
        meta_map: &HashMap<String, PersistedTorrentMeta>,
        id_offset: usize,
    ) -> Vec<TorrentStatus> {
        let list = self
            .api
            .api_torrent_list_ext(librqbit::api::ApiTorrentListOpts { with_stats: true });

        let mut out = Vec::with_capacity(list.torrents.len());
        for item in list.torrents {
            let Some(id) = item.id else { continue };
            let info_hash = item.info_hash.to_ascii_lowercase();
            let persisted = meta_map.get(&info_hash);

            let (files, best_rel_file): (Vec<String>, Option<PathBuf>) = self
                .dl_session
                .get(TorrentIdOrHash::Id(id))
                .and_then(|h| {
                    h.metadata.load().as_ref().map(|m| {
                        let mut names = Vec::with_capacity(m.file_infos.len());
                        let mut best: Option<((bool, bool, u64), PathBuf)> = None;
                        for fi in m.file_infos.iter() {
                            names.push(fi.relative_filename.to_string_lossy().into_owned());
                            let video = zenarr_sdk::is_video_path(&fi.relative_filename);
                            let non_sample =
                                video && !zenarr_sdk::is_sample_path(&fi.relative_filename);
                            let rank = (non_sample, video, fi.len);
                            if best.as_ref().map(|(b, _)| rank > *b).unwrap_or(true) {
                                best = Some((rank, fi.relative_filename.clone()));
                            }
                        }
                        (names, best.map(|(_, p)| p))
                    })
                })
                .unwrap_or_default();

            let (
                state_str,
                progress_bytes,
                total_bytes,
                uploaded_bytes,
                dl_bps,
                ul_bps,
                peers,
                eta_secs,
                err_msg,
            ) = if let Some(st) = item.stats {
                let (dl, ul, p_cnt, eta) = if let Some(live) = st.live {
                    let dl_bytes_sec = (live.download_speed.mbps * 125_000.0) as u64;
                    let ul_bytes_sec = (live.upload_speed.mbps * 125_000.0) as u64;
                    let peers_live = live.snapshot.peer_stats.live as u32;
                    let rem_bytes = st.total_bytes.saturating_sub(st.progress_bytes);
                    let rem = if dl_bytes_sec > 0 && rem_bytes > 0 {
                        Some(rem_bytes / dl_bytes_sec)
                    } else {
                        None
                    };
                    (dl_bytes_sec, ul_bytes_sec, peers_live, rem)
                } else {
                    (0, 0, 0, None)
                };

                let s_label = match st.state {
                    TorrentStatsState::Initializing { .. } => "initializing",
                    TorrentStatsState::Paused => {
                        if st.finished {
                            "completed"
                        } else {
                            "paused"
                        }
                    }
                    TorrentStatsState::Error => "error",
                    TorrentStatsState::Live => {
                        if st.finished {
                            "seeding"
                        } else {
                            "downloading"
                        }
                    }
                };
                (
                    s_label.to_string(),
                    st.progress_bytes,
                    st.total_bytes,
                    st.uploaded_bytes,
                    dl,
                    ul,
                    p_cnt,
                    eta,
                    st.error,
                )
            } else {
                ("initializing".to_string(), 0, 0, 0, 0, 0, 0, None, None)
            };

            let progress_pct = if total_bytes > 0 {
                ((progress_bytes as f64 / total_bytes as f64) * 100.0).clamp(0.0, 100.0)
            } else {
                0.0
            };

            let save_path = if !item.output_folder.is_empty() {
                item.output_folder.clone()
            } else {
                persisted.map(|m| m.save_path.clone()).unwrap_or_default()
            };

            let name = item
                .name
                .or_else(|| persisted.map(|m| m.name.clone()))
                .unwrap_or_else(|| info_hash.clone());

            let content_path = if let Some(rel) = best_rel_file {
                Some(
                    Path::new(&save_path)
                        .join(rel)
                        .to_string_lossy()
                        .into_owned(),
                )
            } else if !save_path.is_empty() {
                Some(save_path.clone())
            } else {
                None
            };

            out.push(TorrentStatus {
                id: id_offset + id + 1,
                info_hash,
                name,
                state: state_str,
                category: persisted
                    .map(|m| m.category.clone())
                    .unwrap_or_else(|| "general".to_string()),
                progress_pct,
                progress_bytes,
                total_bytes,
                uploaded_bytes,
                download_speed_bps: dl_bps,
                upload_speed_bps: ul_bps,
                peers_connected: peers,
                eta_secs,
                save_path,
                content_path,
                files,
                added_at: persisted
                    .map(|m| m.added_at.clone())
                    .unwrap_or_else(|| Utc::now().to_rfc3339()),
                completed_at: persisted.and_then(|m| m.completed_at.clone()),
                media_ref: persisted.and_then(|m| m.media_ref.clone()),
                error: err_msg,
            });
        }
        out
    }

    async fn collect_torrents(&self) -> Result<Vec<TorrentStatus>> {
        let meta_map = self.load_meta_map()?;
        let mut out = if let Some(ref nb) = self.nox {
            self.collect_nox_torrents(nb, &meta_map).await?
        } else {
            Vec::new()
        };
        let rq_items = self.collect_rqbit_torrents(&meta_map, out.len());
        for item in rq_items {
            if !out.iter().any(|existing| existing.info_hash == item.info_hash) {
                out.push(item);
            }
        }
        Ok(out)
    }

    async fn add_torrent(
        &self,
        session: &zenoh::Session,
        req: TorrentAddRequest,
    ) -> Result<TorrentStatus> {
        let cat = match req.category.as_str() {
            "movies" | "tv" | "general" => req.category.clone(),
            _ => "general".to_string(),
        };
        let base_cat_dir = self.data_dir.join("torrents").join(&cat);
        let save_dir = match req.name_hint.as_deref().map(zenarr_sdk::sanitize_filename) {
            Some(slug) if !slug.is_empty() => base_cat_dir.join(slug),
            _ => base_cat_dir,
        };
        std::fs::create_dir_all(&save_dir)?;

        // Real transfers use qbittorrent-nox whenever available; loopback demo seeds (with explicit
        // 127.0.0.1 initial_peers) use embedded librqbit.
        if let (Some(nb), true) = (self.nox.as_ref(), req.initial_peers.is_empty()) {
            let resolved = resolve_torrent_input(&self.http, &req).await?;
            let (info_hash, parsed_name, mut form) = match resolved {
                ResolvedTorrentInput::Bytes {
                    raw,
                    info_hash,
                    parsed_name,
                } => {
                    let part = Part::bytes(raw)
                        .file_name(format!("{info_hash}.torrent"))
                        .mime_str("application/x-bittorrent")?;
                    (info_hash, parsed_name, Form::new().part("torrents", part))
                }
                ResolvedTorrentInput::Magnet {
                    uri,
                    info_hash,
                    parsed_name,
                } => (info_hash, parsed_name, Form::new().text("urls", uri)),
            };

            let save_dir_str = save_dir.to_string_lossy().into_owned();
            form = form
                .text("savepath", save_dir_str.clone())
                .text("category", cat.clone())
                .text("autoTMM", "false")
                .text("paused", if req.paused { "true" } else { "false" });

            let add_url = format!("{}/api/v2/torrents/add", nb.base_url);
            let resp = self
                .http
                .post(&add_url)
                .multipart(form)
                .send()
                .await
                .context("failed sending torrent to local qbittorrent-nox")?;
            let status_code = resp.status();
            let body = resp.text().await.unwrap_or_default();
            if !status_code.is_success() || body.trim().eq_ignore_ascii_case("Fails.") {
                bail!(
                    "qbittorrent-nox rejected torrent (HTTP {}): {}",
                    status_code,
                    body.trim()
                );
            }

            let name = parsed_name
                .or_else(|| req.name_hint.clone())
                .unwrap_or_else(|| info_hash.clone());
            let now = Utc::now().to_rfc3339();
            let media_json = req
                .media_ref
                .as_ref()
                .and_then(|m| serde_json::to_string(m).ok());

            {
                let db = self.db.lock();
                db.execute(
                    "INSERT INTO torrents_meta (info_hash, name, category, save_path, media_ref_json, added_at, completion_emitted, engine)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0, 'nox')
                     ON CONFLICT(info_hash) DO UPDATE SET
                        name = excluded.name,
                        category = excluded.category,
                        save_path = excluded.save_path,
                        media_ref_json = COALESCE(excluded.media_ref_json, torrents_meta.media_ref_json),
                        completion_emitted = 0,
                        engine = 'nox'",
                    params![info_hash, name, cat, save_dir_str, media_json, now],
                )?;
            }

            let _ = publish_event(
                session,
                keys::torrent::EVENT_ADDED,
                "qbittorrent",
                format!("Enqueued qBittorrent transfer '{name}' [{cat}]"),
                &json!({
                    "info_hash": info_hash,
                    "name": name,
                    "category": cat,
                    "media_ref": req.media_ref,
                }),
            )
            .await;

            for _ in 0..15 {
                if let Ok(all) = self.collect_torrents().await {
                    if let Some(found) = all.into_iter().find(|t| t.info_hash == info_hash) {
                        return Ok(found);
                    }
                }
                tokio::time::sleep(Duration::from_millis(150)).await;
            }

            return Ok(TorrentStatus {
                id: 1,
                info_hash,
                name,
                state: "initializing".to_string(),
                category: cat,
                progress_pct: 0.0,
                progress_bytes: 0,
                total_bytes: 0,
                uploaded_bytes: 0,
                download_speed_bps: 0,
                upload_speed_bps: 0,
                peers_connected: 0,
                eta_secs: None,
                save_path: save_dir_str.clone(),
                content_path: Some(save_dir_str),
                files: Vec::new(),
                added_at: now,
                completed_at: None,
                media_ref: req.media_ref,
                error: None,
            });
        }

        // Loopback demo swarm or bare-metal librqbit fallback
        let add_source = if let Some(ref b64) = req.torrent_bytes_b64 {
            let bytes = BASE64
                .decode(b64.trim())
                .context("invalid base64 torrent_bytes_b64")?;
            AddTorrent::from_bytes(bytes)
        } else if let Some(ref url) = req.magnet_or_url {
            AddTorrent::from_url(url.clone())
        } else {
            bail!("either torrent_bytes_b64 or magnet_or_url must be provided");
        };

        let initial_peers: Vec<SocketAddr> = req
            .initial_peers
            .iter()
            .filter_map(|p| p.parse::<SocketAddr>().ok())
            .collect();

        let opts = AddTorrentOptions {
            paused: req.paused,
            overwrite: true,
            output_folder: Some(save_dir.to_string_lossy().into_owned()),
            initial_peers: if initial_peers.is_empty() {
                None
            } else {
                Some(initial_peers)
            },
            disable_trackers: !req.initial_peers.is_empty(),
            ..Default::default()
        };

        let resp = self
            .api
            .api_add_torrent(add_source, Some(opts))
            .await
            .map_err(|e| anyhow!("librqbit add_torrent failed: {e}"))?;

        let info_hash = resp.details.info_hash.to_ascii_lowercase();
        let actual_save_dir = if !resp.details.output_folder.is_empty() {
            resp.details.output_folder.clone()
        } else {
            save_dir.to_string_lossy().into_owned()
        };
        let name = resp
            .details
            .name
            .or(req.name_hint)
            .unwrap_or_else(|| info_hash.clone());
        let now = Utc::now().to_rfc3339();
        let media_json = req
            .media_ref
            .as_ref()
            .and_then(|m| serde_json::to_string(m).ok());

        {
            let db = self.db.lock();
            db.execute(
                "INSERT INTO torrents_meta (info_hash, name, category, save_path, media_ref_json, added_at, completion_emitted, engine)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0, 'librqbit')
                 ON CONFLICT(info_hash) DO UPDATE SET
                    category = excluded.category,
                    save_path = excluded.save_path,
                    media_ref_json = COALESCE(excluded.media_ref_json, torrents_meta.media_ref_json),
                    completion_emitted = 0,
                    engine = 'librqbit'",
                params![info_hash, name, cat, actual_save_dir, media_json, now],
            )?;
        }

        let _ = publish_event(
            session,
            keys::torrent::EVENT_ADDED,
            "qbittorrent",
            format!("Enqueued BitTorrent transfer '{name}' [{cat}]"),
            &json!({
                "info_hash": info_hash,
                "name": name,
                "category": cat,
                "media_ref": req.media_ref,
            }),
        )
        .await;

        let all = self.collect_torrents().await?;
        all.into_iter()
            .find(|t| t.info_hash == info_hash)
            .ok_or_else(|| anyhow!("added torrent {info_hash} missing from session list"))
    }

    async fn perform_action(&self, req: TorrentActionRequest) -> Result<serde_json::Value> {
        let hash_norm = req.info_hash.to_ascii_lowercase();
        let engine: Option<String> = {
            let db = self.db.lock();
            db.query_row(
                "SELECT engine FROM torrents_meta WHERE info_hash = ?1",
                params![hash_norm],
                |r| r.get(0),
            )
            .optional()?
        };

        let use_nox = self.nox.is_some() && engine.as_deref() != Some("librqbit");
        if let (Some(nb), true) = (self.nox.as_ref(), use_nox) {
            match req.action {
                TorrentActionKind::Pause => {
                    let resp = self
                        .http
                        .post(format!("{}/api/v2/torrents/pause", nb.base_url))
                        .form(&[("hashes", hash_norm.as_str())])
                        .send()
                        .await?;
                    if !resp.status().is_success() {
                        // qBittorrent 5.x compatibility fallback (`/stop`)
                        let _ = self
                            .http
                            .post(format!("{}/api/v2/torrents/stop", nb.base_url))
                            .form(&[("hashes", hash_norm.as_str())])
                            .send()
                            .await;
                    }
                }
                TorrentActionKind::Resume => {
                    let resp = self
                        .http
                        .post(format!("{}/api/v2/torrents/resume", nb.base_url))
                        .form(&[("hashes", hash_norm.as_str())])
                        .send()
                        .await?;
                    if !resp.status().is_success() {
                        let _ = self
                            .http
                            .post(format!("{}/api/v2/torrents/start", nb.base_url))
                            .form(&[("hashes", hash_norm.as_str())])
                            .send()
                            .await;
                    }
                }
                TorrentActionKind::Delete { delete_files } => {
                    self.http
                        .post(format!("{}/api/v2/torrents/delete", nb.base_url))
                        .form(&[
                            ("hashes", hash_norm.as_str()),
                            ("deleteFiles", if delete_files { "true" } else { "false" }),
                        ])
                        .send()
                        .await?;
                    nb.tracker_diag_cache.lock().remove(&hash_norm);
                    nb.files_cache.lock().remove(&hash_norm);
                    let db = self.db.lock();
                    db.execute(
                        "DELETE FROM torrents_meta WHERE info_hash = ?1",
                        params![hash_norm],
                    )?;
                }
            }
            return Ok(json!({ "info_hash": hash_norm, "status": "applied" }));
        }

        let target = TorrentIdOrHash::parse(&hash_norm)
            .with_context(|| format!("invalid info_hash '{hash_norm}'"))?;

        match req.action {
            TorrentActionKind::Pause => {
                self.api
                    .api_torrent_action_pause(target)
                    .await
                    .map_err(|e| anyhow!("pause failed: {e}"))?;
            }
            TorrentActionKind::Resume => {
                self.api
                    .api_torrent_action_start(target)
                    .await
                    .map_err(|e| anyhow!("resume failed: {e}"))?;
            }
            TorrentActionKind::Delete { delete_files } => {
                if delete_files {
                    self.api
                        .api_torrent_action_delete(target)
                        .await
                        .map_err(|e| anyhow!("delete failed: {e}"))?;
                } else {
                    self.api
                        .api_torrent_action_forget(target)
                        .await
                        .map_err(|e| anyhow!("forget failed: {e}"))?;
                }
                let db = self.db.lock();
                db.execute(
                    "DELETE FROM torrents_meta WHERE info_hash = ?1",
                    params![hash_norm],
                )?;
            }
        }
        Ok(json!({ "info_hash": hash_norm, "status": "applied" }))
    }

    async fn tick_telemetry_and_completions(&self, session: &zenoh::Session) -> Result<()> {
        let torrents = self.collect_torrents().await?;
        let mut active_count = 0usize;
        let mut seeding_count = 0usize;
        let mut total_dl = 0u64;
        let mut total_ul = 0u64;

        let mut newly_finished = Vec::new();

        for t in &torrents {
            if t.state == "downloading" || t.state == "initializing" {
                active_count += 1;
            } else if t.state == "seeding" || t.state == "completed" {
                seeding_count += 1;
            }
            total_dl += t.download_speed_bps;
            total_ul += t.upload_speed_bps;

            if (t.state == "seeding" || t.state == "completed")
                && t.total_bytes > 0
                && t.progress_bytes >= t.total_bytes
            {
                let already_emitted: bool = {
                    let db = self.db.lock();
                    db.query_row(
                        "SELECT completion_emitted FROM torrents_meta WHERE info_hash = ?1",
                        params![t.info_hash],
                        |r| Ok(r.get::<_, i64>(0)? != 0),
                    )
                    .optional()?
                    .unwrap_or(false)
                };

                if !already_emitted {
                    let now = Utc::now().to_rfc3339();
                    {
                        let db = self.db.lock();
                        let updated = db.execute(
                            "UPDATE torrents_meta SET completion_emitted = 1, completed_at = ?2 WHERE info_hash = ?1",
                            params![t.info_hash, now],
                        )?;
                        if updated == 0 {
                            db.execute(
                                "INSERT INTO torrents_meta (info_hash, name, category, save_path, media_ref_json, added_at, completed_at, completion_emitted, engine)
                                 VALUES (?1, ?2, ?3, ?4, NULL, ?5, ?5, 1, 'nox')",
                                params![t.info_hash, t.name, t.category, t.save_path, now],
                            )?;
                        }
                    }
                    newly_finished.push(t.clone());
                }
            }
        }

        let snapshot = TorrentTelemetrySnapshot {
            active_count,
            seeding_count,
            total_download_bps: total_dl,
            total_upload_bps: total_ul,
            listen_port: self.active_listen_port(),
            dht_enabled: self.enable_dht,
            torrents,
        };

        if let Ok(bytes) = serde_json::to_vec(&snapshot) {
            let _ = session
                .put(keys::torrent::TELEMETRY_TORRENTS, bytes)
                .encoding(Encoding::APPLICATION_JSON)
                .await;
        }

        for fin in newly_finished {
            let content_path = fin.content_path.unwrap_or_else(|| fin.save_path.clone());
            let evt = TorrentCompletedEvent {
                info_hash: fin.info_hash.clone(),
                name: fin.name.clone(),
                category: fin.category.clone(),
                save_path: fin.save_path.clone(),
                content_path,
                files: fin.files.clone(),
                total_bytes: fin.total_bytes,
                media_ref: fin.media_ref.clone(),
            };
            tracing::info!(
                info_hash = %evt.info_hash,
                name = %evt.name,
                category = %evt.category,
                "BitTorrent SHA-1 verification complete; emitting zenarr/events/torrent/completed"
            );
            let _ = publish_event(
                session,
                keys::torrent::EVENT_COMPLETED,
                "qbittorrent",
                format!(
                    "Completed & SHA-1 verified '{}' ({:.2} MiB) -> ready for ZFS hardlink",
                    evt.name,
                    evt.total_bytes as f64 / (1024.0 * 1024.0)
                ),
                &evt,
            )
            .await;
        }

        Ok(())
    }
}

/// Creates a local loopback `librqbit::Session` seeding open-licensed Creative Commons
/// media releases with real SHA-1 pieces over TCP BitTorrent peer wire protocol.
async fn bootstrap_open_media_swarm(
    vault_dir: &Path,
) -> Result<(Arc<Session>, Vec<DemoSeedInfo>)> {
    let seeder_opts = SessionOptions {
        dht: None,
        disable_trackers: true,
        fastresume: false,
        persistence: None,
        listen: Some(ListenerOptions {
            mode: ListenerMode::TcpOnly,
            listen_addr: "127.0.0.1:0".parse()?,
            ipv4_only: true,
            ..Default::default()
        }),
        disable_local_service_discovery: true,
        ipv4_only: true,
        client_name_and_version: Some("ZenArr-OpenSwarmSeeder/0.1".to_string()),
        ..Default::default()
    };

    let seeder = Session::new_with_opts(vault_dir.to_path_buf(), seeder_opts)
        .await
        .context("failed starting loopback open-media seeder session")?;
    let seeder_addr = seeder
        .listen_addr()
        .ok_or_else(|| anyhow!("loopback seeder did not bind TCP port"))?;

    let catalog: &[(&str, &str, usize)] = &[
        (
            "Sintel.2010.2160p.UHD.BluRay.REMUX.DV.HDR10.HEVC.Atmos-Blender",
            "Sintel.2010.2160p.REMUX.mkv",
            2048,
        ),
        (
            "Sintel.2010.1080p.WEB-DL.H264-Blender",
            "Sintel.2010.1080p.WEB-DL.mkv",
            1280,
        ),
        (
            "Tears.of.Steel.2012.2160p.WEB-DL.HDR10.HEVC-Mango",
            "Tears.of.Steel.2012.2160p.HDR10.mkv",
            2048,
        ),
        (
            "Spring.2019.2160p.BluRay.AV1.HDR10-BlenderOpen",
            "Spring.2019.2160p.AV1.mkv",
            1536,
        ),
        (
            "Charge.2022.1080p.BluRay.HEVC-BlenderStudio",
            "Charge.2022.1080p.HEVC.mkv",
            1536,
        ),
        (
            "Big.Buck.Bunny.2008.1080p.BluRay.H264-Peach",
            "Big.Buck.Bunny.2008.1080p.mkv",
            1280,
        ),
        (
            "Cosmos.Laundromat.S01E01.First.Cycle.1080p.WEB-DL.AV1-Gooseberry",
            "Cosmos.Laundromat.S01E01.1080p.AV1.mkv",
            1536,
        ),
        (
            "Cosmos.Laundromat.S01E02.Second.Wind.1080p.WEB-DL.AV1-Gooseberry",
            "Cosmos.Laundromat.S01E02.1080p.AV1.mkv",
            1536,
        ),
        (
            "Wing.It.S01E01.Liftoff.1080p.WEB-DL.HEVC-BlenderStudio",
            "Wing.It.S01E01.1080p.HEVC.mkv",
            1280,
        ),
        (
            "Wing.It.S01E02.Orbital.Mechanics.1080p.WEB-DL.HEVC-BlenderStudio",
            "Wing.It.S01E02.1080p.HEVC.mkv",
            1280,
        ),
    ];

    let mut seeds = Vec::with_capacity(catalog.len());

    for (idx, (release_title, filename, size_kib)) in catalog.iter().enumerate() {
        let file_path = vault_dir.join(filename);
        let total_len = (*size_kib) * 1024;

        let needs_write = match std::fs::metadata(&file_path) {
            Ok(m) => m.len() != total_len as u64,
            Err(_) => true,
        };

        if needs_write {
            let mut payload = Vec::with_capacity(total_len);
            let header = format!(
                "ZENARR_OPEN_MEDIA_CONTAINER|title={release_title}|license=CC-BY-4.0|bytes={total_len}\n"
            );
            payload.extend_from_slice(header.as_bytes());
            let mut seed_val: u64 = 0x9E37_79B9_7F4A_7C15u64 ^ ((idx as u64 + 1) * 0x517C_C1B7);
            while payload.len() < total_len {
                seed_val = seed_val
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                payload.extend_from_slice(&seed_val.to_le_bytes());
            }
            payload.truncate(total_len);
            std::fs::write(&file_path, &payload)?;
        }

        let (created, _handle) = seeder
            .create_and_serve_torrent(
                &file_path,
                CreateTorrentOptions {
                    name: Some(filename),
                    trackers: vec![],
                    piece_length: Some(64 * 1024),
                },
            )
            .await
            .map_err(|e| anyhow!("failed creating open-media seed {filename}: {e}"))?;

        let torrent_bytes = created.as_bytes()?;
        seeds.push(DemoSeedInfo {
            title: (*release_title).to_string(),
            file_name: (*filename).to_string(),
            info_hash: created.info_hash().as_string(),
            size_bytes: (*size_kib as u64) * 1024,
            torrent_bytes_b64: BASE64.encode(&torrent_bytes),
            seeder_peer_addr: seeder_addr.to_string(),
        });
    }

    Ok((seeder, seeds))
}
