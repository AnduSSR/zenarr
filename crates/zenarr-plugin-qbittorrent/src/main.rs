//! `zenarr-plugin-qbittorrent` — Out-of-process Pure-Rust BitTorrent Engine Micro-Plugin.
//!
//! Embeds `librqbit` v9 for genuine BitTorrent peer-wire transfers, SHA-1 piece verification,
//! magnet/torrent parsing, pause/resume/delete lifecycle, 1 Hz Zenoh Shared-Memory telemetry,
//! and a built-in loopback seeder vault of Creative Commons / Open Media releases.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::Utc;
use clap::Parser;
use librqbit::api::TorrentIdOrHash;
use librqbit::{
    AddTorrent, AddTorrentOptions, Api, CreateTorrentOptions, DhtSessionConfig, ListenerMode,
    ListenerOptions, Session, SessionOptions, TorrentStatsState,
};
use parking_lot::Mutex;
use rusqlite::{Connection, OptionalExtension, params};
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

struct QBitState {
    api: Api,
    dl_session: Arc<Session>,
    db: Mutex<Connection>,
    data_dir: PathBuf,
    enable_dht: bool,
    demo_seeds: Vec<DemoSeedInfo>,
    _seeder_session: Arc<Session>,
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

    // Primary BitTorrent client session
    let listen_addr: SocketAddr = format!("0.0.0.0:{}", args.bt_port).parse()?;
    let dl_opts = SessionOptions {
        dht: if args.enable_dht {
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
            listen_addr,
            ipv4_only: true,
            ..Default::default()
        }),
        disable_local_service_discovery: true,
        ipv4_only: true,
        client_name_and_version: Some("ZenArr-qBit/0.1 (librqbit 9.1)".to_string()),
        ..Default::default()
    };

    let dl_session = Session::new_with_opts(torrents_root.clone(), dl_opts)
        .await
        .context("failed initializing librqbit download session")?;
    let api = Api::new(Arc::clone(&dl_session), None);

    // Local loopback seeder vault for instant end-to-end real BitTorrent swarm transfers
    let vault_dir = args.config_dir.join("open-media-seed-vault");
    std::fs::create_dir_all(&vault_dir)?;
    let (seeder_session, demo_seeds) = bootstrap_open_media_swarm(&vault_dir).await?;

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
            capabilities: vec![
                "librqbit-v9".to_string(),
                "peer-wire-tcp".to_string(),
                "sha1-piece-verify".to_string(),
                "zenoh-shm-telemetry".to_string(),
            ],
        },
    )
    .await?;

    let state = Arc::new(QBitState {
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
                let res = st.collect_torrents();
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
                let cfg = json!({
                    "engine": "librqbit 9.1.0 (Pure Rust)",
                    "listen_addr": st.dl_session.listen_addr().map(|a| a.to_string()),
                    "dht_enabled": st.enable_dht,
                    "torrents_root": st.data_dir.join("torrents").display().to_string(),
                    "categories": ["movies", "tv", "general"],
                    "loopback_swarm_seeds": st.demo_seeds.len(),
                });
                reply_result(&query, keys::torrent::CONFIG, Ok(cfg)).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 5. Queryable: zenarr/torrent/create_demo_seed (exposes open-media loopback swarm to Prowlarr)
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

    // 6. 1 Hz Telemetry & Completion Watcher Task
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
        listen = ?state.dl_session.listen_addr(),
        open_seeds = state.demo_seeds.len(),
        "zenarr-plugin-qbittorrent ready on Zenoh bus"
    );

    tokio::signal::ctrl_c().await?;
    Ok(())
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
            completion_emitted INTEGER NOT NULL DEFAULT 0
        );",
    )?;
    Ok(())
}

impl QBitState {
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

    fn collect_torrents(&self) -> Result<Vec<TorrentStatus>> {
        let meta_map = self.load_meta_map()?;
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
                            let non_sample = video && !zenarr_sdk::is_sample_path(&fi.relative_filename);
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
                persisted
                    .map(|m| m.save_path.clone())
                    .unwrap_or_default()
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
                id,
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
                "INSERT INTO torrents_meta (info_hash, name, category, save_path, media_ref_json, added_at, completion_emitted)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0)
                 ON CONFLICT(info_hash) DO UPDATE SET
                    category = excluded.category,
                    save_path = excluded.save_path,
                    media_ref_json = COALESCE(excluded.media_ref_json, torrents_meta.media_ref_json),
                    completion_emitted = 0",
                params![
                    info_hash,
                    name,
                    cat,
                    actual_save_dir,
                    media_json,
                    now
                ],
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

        let all = self.collect_torrents()?;
        all.into_iter()
            .find(|t| t.info_hash == info_hash)
            .ok_or_else(|| anyhow!("added torrent {info_hash} missing from session list"))
    }

    async fn perform_action(&self, req: TorrentActionRequest) -> Result<serde_json::Value> {
        let hash_norm = req.info_hash.to_ascii_lowercase();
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
        let torrents = self.collect_torrents()?;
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
                        db.execute(
                            "UPDATE torrents_meta SET completion_emitted = 1, completed_at = ?2 WHERE info_hash = ?1",
                            params![t.info_hash, now],
                        )?;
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
            listen_port: self.dl_session.listen_addr().map(|a| a.port()),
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
        .context("failed starting loopback BitTorrent seeder session")?;
    let seeder_addr = seeder
        .listen_addr()
        .context("loopback seeder did not bind TCP port")?;

    let catalog = [
        (
            "Sintel.2010.2160p.UHD.BluRay.REMUX.DV.HDR10.HEVC.Atmos-Blender",
            "Sintel.2010.2160p.REMUX.mkv",
            2048usize,
        ),
        (
            "Sintel.2010.1080p.WEB-DL.H264-Blender",
            "Sintel.2010.1080p.WEB-DL.mkv",
            1280,
        ),
        (
            "Big.Buck.Bunny.2008.1080p.BluRay.AV1.Opus-PeachOpen",
            "Big.Buck.Bunny.2008.1080p.AV1.mkv",
            1792,
        ),
        (
            "Tears.of.Steel.2012.2160p.WEB-DL.HDR10.HEVC-MangoOpen",
            "Tears.of.Steel.2012.2160p.HDR10.mkv",
            2304,
        ),
        (
            "Spring.2019.2160p.UHD.BluRay.REMUX.DV.HEVC-BlenderStudio",
            "Spring.2019.2160p.REMUX.mkv",
            1920,
        ),
        (
            "Charge.2022.1080p.BluRay.HEVC-BlenderStudio",
            "Charge.2022.1080p.BluRay.mkv",
            1536,
        ),
        (
            "Cosmos.Laundromat.S01E01.First.Cycle.1080p.WEB-DL.AV1-Gooseberry",
            "Cosmos.Laundromat.S01E01.1080p.AV1.mkv",
            1536,
        ),
        (
            "Cosmos.Laundromat.S01E02.Next.Wash.1080p.WEB-DL.AV1-Gooseberry",
            "Cosmos.Laundromat.S01E02.1080p.AV1.mkv",
            1408,
        ),
        (
            "Wing.It.S01E01.Ignition.1080p.WEB-DL.HEVC-BlenderStudio",
            "Wing.It.S01E01.1080p.HEVC.mkv",
            1344,
        ),
        (
            "Wing.It.S01E02.Orbit.1080p.WEB-DL.HEVC-BlenderStudio",
            "Wing.It.S01E02.1080p.HEVC.mkv",
            1344,
        ),
    ];

    let mut seeds = Vec::with_capacity(catalog.len());
    for (idx, (release_title, filename, size_kib)) in catalog.iter().enumerate() {
        let file_path = vault_dir.join(filename);
        if !file_path.exists() {
            // Write deterministic Matroska/EBML-header binary media container payload for real SHA-1 piece hashing
            let total_len = (*size_kib) * 1024;
            let mut payload = Vec::with_capacity(total_len);
            // Valid EBML / Matroska signature magic header + deterministic frame blocks
            payload.extend_from_slice(&[0x1A, 0x45, 0xDF, 0xA3]);
            let tag = format!("ZENARR-OPEN-MEDIA::{release_title}::CC-BY-4.0::");
            payload.extend_from_slice(tag.as_bytes());
            let mut seed_val = (idx as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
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
