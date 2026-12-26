//! `zenarr-plugin-seerr` — Out-of-process Media Discovery & Request Manager Micro-Plugin.
//!
//! Unifies Overseerr + Jellyseerr capabilities (Seerr): Movie & TV discovery catalog
//! (built-in Open-Media showcase + live TVMaze search + optional TMDB v3 API),
//! household users & auto-approval permissions, Jellyfin/Plex/Emby server integration,
//! and reactive request lifecycle choreography over Eclipse Zenoh.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use chrono::Utc;
use clap::Parser;
use parking_lot::Mutex;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use uuid::Uuid;

use zenarr_sdk::{
    CatalogMediaItem, CreateRequestPayload, DiscoverQuery, EpisodeImportedEvent, EpisodeSeedInput,
    HouseholdUser, MediaRequest, MediaServerConfig, ModerateRequestPayload, MovieImportedEvent,
    MovieItem, PluginIdentity, SeriesItem, ZenohEventEnvelope, decode_optional_payload,
    decode_query_payload, init_tracing, keys, open_plugin_session, open_sqlite_wal, publish_event,
    register_plugin_runtime, reply_result, zenoh_query,
};

#[derive(Debug, Parser)]
struct Args {
    #[arg(long, env = "ZENARR_ENDPOINT", default_value = "unixsock-stream//tmp/zenarr/zenoh.sock")]
    endpoint: String,
    #[arg(long, env = "ZENARR_CONFIG_DIR", default_value = "/tmp/zenarr/config")]
    config_dir: PathBuf,
    #[arg(long, env = "TMDB_API_KEY")]
    tmdb_api_key: Option<String>,
}

struct SeerrState {
    db: Mutex<Connection>,
    http: reqwest::Client,
    tmdb_api_key: Option<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing("zenarr-plugin-seerr");
    let args = Args::parse();

    let db_path = args.config_dir.join("db/seerr.db");
    let conn = open_sqlite_wal(&db_path)?;
    init_db(&conn)?;

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(6))
        .user_agent("ZenArr-Seerr/0.1")
        .build()?;

    let session = open_plugin_session(&args.endpoint).await?;
    let _guards = register_plugin_runtime(
        &session,
        &args.endpoint,
        &db_path,
        PluginIdentity {
            id: "seerr".to_string(),
            name: "ZenArr Discovery & Requests".to_string(),
            role: "request_manager".to_string(),
            replaces: "Seerr (Overseerr + Jellyseerr)".to_string(),
            capabilities: vec![
                "unified-discovery".to_string(),
                "auto-approve-quotas".to_string(),
                "jellyfin-plex-emby-sync".to_string(),
                "reactive-zenoh-status".to_string(),
            ],
        },
    )
    .await?;

    let state = Arc::new(SeerrState {
        db: Mutex::new(conn),
        http,
        tmdb_api_key: args.tmdb_api_key.filter(|k| !k.trim().is_empty()),
    });

    // 1. zenarr/requests/discover
    let st_disc = Arc::clone(&state);
    let sess_disc = session.clone();
    let _q_disc = session
        .declare_queryable(keys::requests::DISCOVER)
        .callback(move |query| {
            let st = Arc::clone(&st_disc);
            let z = sess_disc.clone();
            tokio::spawn(async move {
                let res = async {
                    let q: DiscoverQuery = decode_optional_payload(&query)?;
                    st.discover(&z, q).await
                }
                .await;
                reply_result(&query, keys::requests::DISCOVER, res).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 2. zenarr/requests/list
    let st_list = Arc::clone(&state);
    let _q_list = session
        .declare_queryable(keys::requests::LIST)
        .callback(move |query| {
            let st = Arc::clone(&st_list);
            tokio::spawn(async move {
                reply_result(&query, keys::requests::LIST, st.list_requests()).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 3. zenarr/requests/create
    let st_cr = Arc::clone(&state);
    let sess_cr = session.clone();
    let _q_cr = session
        .declare_queryable(keys::requests::CREATE)
        .callback(move |query| {
            let st = Arc::clone(&st_cr);
            let z = sess_cr.clone();
            tokio::spawn(async move {
                let res = async {
                    let p: CreateRequestPayload = decode_query_payload(&query)?;
                    st.create_request(&z, p).await
                }
                .await;
                reply_result(&query, keys::requests::CREATE, res).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 4. zenarr/requests/moderate
    let st_mod = Arc::clone(&state);
    let sess_mod = session.clone();
    let _q_mod = session
        .declare_queryable(keys::requests::MODERATE)
        .callback(move |query| {
            let st = Arc::clone(&st_mod);
            let z = sess_mod.clone();
            tokio::spawn(async move {
                let res = async {
                    let p: ModerateRequestPayload = decode_query_payload(&query)?;
                    st.moderate_request(&z, p).await
                }
                .await;
                reply_result(&query, keys::requests::MODERATE, res).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 5. zenarr/requests/users
    let st_usr = Arc::clone(&state);
    let _q_usr = session
        .declare_queryable(keys::requests::USERS)
        .callback(move |query| {
            let st = Arc::clone(&st_usr);
            tokio::spawn(async move {
                let res = if query.payload().is_some() {
                    async {
                        let u: HouseholdUser = decode_query_payload(&query)?;
                        st.upsert_user(u)?;
                        st.list_users()
                    }
                    .await
                } else {
                    st.list_users()
                };
                reply_result(&query, keys::requests::USERS, res).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 6. zenarr/requests/media_server
    let st_ms = Arc::clone(&state);
    let _q_ms = session
        .declare_queryable(keys::requests::MEDIA_SERVER)
        .callback(move |query| {
            let st = Arc::clone(&st_ms);
            tokio::spawn(async move {
                let res = if query.payload().is_some() {
                    async {
                        let cfg: MediaServerConfig = decode_query_payload(&query)?;
                        st.save_media_server(cfg)
                    }
                    .await
                } else {
                    st.get_media_server()
                };
                reply_result(&query, keys::requests::MEDIA_SERVER, res).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // Subscribe A: zenarr/events/torrent/added -> transition request to "downloading"
    let st_ta = Arc::clone(&state);
    let sess_ta = session.clone();
    tokio::spawn(async move {
        let Ok(sub) = sess_ta
            .declare_subscriber(keys::torrent::EVENT_ADDED)
            .await
        else {
            return;
        };
        while let Ok(sample) = sub.recv_async().await {
            let raw = sample.payload().to_bytes();
            if let Ok(env) = serde_json::from_slice::<ZenohEventEnvelope<Value>>(&raw) {
                let info_hash = env
                    .data
                    .get("info_hash")
                    .and_then(|v| v.as_str())
                    .map(String::from);
                let req_id = env
                    .data
                    .pointer("/media_ref/request_id")
                    .and_then(|v| v.as_str());
                if let Some(rid) = req_id {
                    let _ = st_ta.mark_downloading(rid, info_hash.as_deref());
                }
            }
        }
    });

    // Subscribe B: zenarr/events/movies/imported -> transition movie request to "available"
    let st_mi = Arc::clone(&state);
    let sess_mi = session.clone();
    tokio::spawn(async move {
        let Ok(sub) = sess_mi
            .declare_subscriber(keys::movies::EVENT_IMPORTED)
            .await
        else {
            return;
        };
        while let Ok(sample) = sub.recv_async().await {
            let raw = sample.payload().to_bytes();
            if let Ok(env) =
                serde_json::from_slice::<ZenohEventEnvelope<MovieImportedEvent>>(&raw)
            {
                let _ = st_mi
                    .mark_available(
                        &sess_mi,
                        env.data.request_id.as_deref(),
                        &env.data.title,
                        &env.data.destination_path,
                    )
                    .await;
            }
        }
    });

    // Subscribe C: zenarr/events/tv/imported -> transition TV request to "available"
    let st_ti = Arc::clone(&state);
    let sess_ti = session.clone();
    tokio::spawn(async move {
        let Ok(sub) = sess_ti.declare_subscriber(keys::tv::EVENT_IMPORTED).await else {
            return;
        };
        while let Ok(sample) = sub.recv_async().await {
            let raw = sample.payload().to_bytes();
            if let Ok(env) =
                serde_json::from_slice::<ZenohEventEnvelope<EpisodeImportedEvent>>(&raw)
            {
                let _ = st_ti
                    .mark_available(
                        &sess_ti,
                        env.data.request_id.as_deref(),
                        &env.data.series_title,
                        &env.data.destination_path,
                    )
                    .await;
            }
        }
    });

    tracing::info!("zenarr-plugin-seerr ready on Zenoh bus");
    tokio::signal::ctrl_c().await?;
    Ok(())
}



fn init_db(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS requests (
            id TEXT PRIMARY KEY,
            media_type TEXT NOT NULL,
            external_id INTEGER,
            title TEXT NOT NULL,
            year INTEGER NOT NULL,
            overview TEXT NOT NULL,
            poster_url TEXT,
            requested_by TEXT NOT NULL,
            quality_profile_id TEXT NOT NULL,
            seasons_json TEXT NOT NULL,
            status TEXT NOT NULL,
            active_info_hash TEXT,
            imported_path TEXT,
            episodes_json TEXT NOT NULL DEFAULT '[]',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS users (
            id TEXT PRIMARY KEY,
            username TEXT NOT NULL UNIQUE,
            display_name TEXT NOT NULL,
            role TEXT NOT NULL,
            auto_approve INTEGER NOT NULL DEFAULT 0,
            movie_quota INTEGER,
            tv_quota INTEGER
        );
        CREATE TABLE IF NOT EXISTS media_server (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            server_kind TEXT NOT NULL,
            base_url TEXT NOT NULL,
            api_token TEXT,
            api_token_configured INTEGER NOT NULL DEFAULT 0,
            notify_on_import INTEGER NOT NULL DEFAULT 1,
            last_sync TEXT
        );",
    )?;
    let _ = conn.execute("ALTER TABLE media_server ADD COLUMN api_token TEXT", []);

    let u_cnt: i64 = conn.query_row("SELECT COUNT(*) FROM users", [], |r| r.get(0))?;
    if u_cnt == 0 {
        conn.execute(
            "INSERT INTO users (id, username, display_name, role, auto_approve, movie_quota, tv_quota)
             VALUES ('u-admin', 'truenas-admin', 'TrueNAS Admin', 'admin', 1, NULL, NULL),
                    ('u-alex', 'alex', 'Alex (Household)', 'member', 0, 10, 10)",
            [],
        )?;
    }

    let ms_cnt: i64 = conn.query_row("SELECT COUNT(*) FROM media_server", [], |r| r.get(0))?;
    if ms_cnt == 0 {
        conn.execute(
            "INSERT INTO media_server (id, server_kind, base_url, api_token_configured, notify_on_import, last_sync)
             VALUES (1, 'jellyfin', 'http://127.0.0.1:8096', 0, 1, NULL)",
            [],
        )?;
    }

    Ok(())
}

impl SeerrState {
    fn list_requests(&self) -> Result<Vec<MediaRequest>> {
        let db = self.db.lock();
        let mut stmt = db.prepare(
            "SELECT id, media_type, external_id, title, year, overview, poster_url, requested_by,
                    quality_profile_id, seasons_json, status, active_info_hash, imported_path,
                    created_at, updated_at, episodes_json
             FROM requests ORDER BY created_at DESC",
        )?;
        let rows = stmt.query_map([], |r| {
            let seasons_s: String = r.get(9)?;
            let eps_s: String = r.get(15)?;
            Ok(MediaRequest {
                id: r.get(0)?,
                media_type: r.get(1)?,
                external_id: r.get(2)?,
                title: r.get(3)?,
                year: r.get::<_, i64>(4)? as u16,
                overview: r.get(5)?,
                poster_url: r.get(6)?,
                requested_by: r.get(7)?,
                quality_profile_id: r.get(8)?,
                seasons: serde_json::from_str(&seasons_s).unwrap_or_default(),
                status: r.get(10)?,
                progress_pct: None,
                active_info_hash: r.get(11)?,
                imported_path: r.get(12)?,
                created_at: r.get(13)?,
                updated_at: r.get(14)?,
                default_episodes: serde_json::from_str(&eps_s).unwrap_or_default(),
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    fn list_users(&self) -> Result<Vec<HouseholdUser>> {
        let db = self.db.lock();
        let mut stmt = db.prepare(
            "SELECT u.id, u.username, u.display_name, u.role, u.auto_approve, u.movie_quota, u.tv_quota,
                    (SELECT COUNT(*) FROM requests r WHERE r.requested_by = u.username)
             FROM users u ORDER BY u.role ASC, u.username ASC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(HouseholdUser {
                id: r.get(0)?,
                username: r.get(1)?,
                display_name: r.get(2)?,
                role: r.get(3)?,
                auto_approve: r.get::<_, i64>(4)? != 0,
                movie_quota: r.get::<_, Option<i64>>(5)?.map(|v| v as u32),
                tv_quota: r.get::<_, Option<i64>>(6)?.map(|v| v as u32),
                requests_count: r.get::<_, i64>(7)? as u32,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    fn upsert_user(&self, mut user: HouseholdUser) -> Result<()> {
        if user.id.is_empty() {
            user.id = format!("u-{}", &Uuid::new_v4().to_string()[..8]);
        }
        let db = self.db.lock();
        db.execute(
            "INSERT INTO users (id, username, display_name, role, auto_approve, movie_quota, tv_quota)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(username) DO UPDATE SET
                display_name = excluded.display_name,
                role = excluded.role,
                auto_approve = excluded.auto_approve,
                movie_quota = excluded.movie_quota,
                tv_quota = excluded.tv_quota",
            params![
                user.id,
                user.username,
                user.display_name,
                user.role,
                user.auto_approve as i64,
                user.movie_quota.map(|v| v as i64),
                user.tv_quota.map(|v| v as i64)
            ],
        )?;
        Ok(())
    }

    fn get_media_server(&self) -> Result<MediaServerConfig> {
        let db = self.db.lock();
        db.query_row(
            "SELECT server_kind, base_url, api_token, api_token_configured, notify_on_import, last_sync
             FROM media_server WHERE id = 1",
            [],
            |r| {
                let tok: Option<String> = r.get(2)?;
                let has_tok = tok.as_deref().is_some_and(|t| !t.trim().is_empty())
                    || r.get::<_, i64>(3)? != 0;
                Ok(MediaServerConfig {
                    server_kind: r.get(0)?,
                    base_url: r.get(1)?,
                    api_token: None,
                    api_token_configured: has_tok,
                    notify_on_import: r.get::<_, i64>(4)? != 0,
                    last_sync: r.get(5)?,
                })
            },
        )
        .context("failed reading media_server row")
    }

    fn save_media_server(&self, cfg: MediaServerConfig) -> Result<MediaServerConfig> {
        let now = Utc::now().to_rfc3339();
        let new_tok = cfg
            .api_token
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);
        let db = self.db.lock();
        if let Some(ref tok) = new_tok {
            db.execute(
                "UPDATE media_server
                 SET server_kind = ?1, base_url = ?2, api_token = ?3, api_token_configured = 1, notify_on_import = ?4, last_sync = ?5
                 WHERE id = 1",
                params![
                    cfg.server_kind,
                    cfg.base_url,
                    tok,
                    cfg.notify_on_import as i64,
                    now
                ],
            )?;
        } else {
            db.execute(
                "UPDATE media_server
                 SET server_kind = ?1, base_url = ?2, notify_on_import = ?3, last_sync = ?4
                 WHERE id = 1",
                params![
                    cfg.server_kind,
                    cfg.base_url,
                    cfg.notify_on_import as i64,
                    now
                ],
            )?;
        }
        drop(db);
        self.get_media_server()
    }

    async fn create_request(
        &self,
        session: &zenoh::Session,
        payload: CreateRequestPayload,
    ) -> Result<MediaRequest> {
        let requested_by = payload
            .requested_by
            .unwrap_or_else(|| "truenas-admin".to_string());
        let auto_approve: bool = {
            let db = self.db.lock();
            db.query_row(
                "SELECT auto_approve FROM users WHERE username = ?1",
                params![requested_by],
                |r| Ok(r.get::<_, i64>(0)? != 0),
            )
            .optional()?
            .unwrap_or(true)
        };

        let id = format!("req-{}", &Uuid::new_v4().to_string()[..8]);
        let profile = payload
            .quality_profile_id
            .unwrap_or_else(|| "any".to_string());
        let seasons = if payload.seasons.is_empty() && payload.media_type == "tv" {
            vec![1]
        } else {
            payload.seasons
        };
        let status = if auto_approve { "approved" } else { "pending" };
        let now = Utc::now().to_rfc3339();

        let seasons_json = serde_json::to_string(&seasons)?;
        let eps_json = serde_json::to_string(&payload.default_episodes)?;

        {
            let db = self.db.lock();
            db.execute(
                "INSERT INTO requests (id, media_type, external_id, title, year, overview, poster_url,
                    requested_by, quality_profile_id, seasons_json, status, episodes_json, created_at, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?13)",
                params![
                    id,
                    payload.media_type,
                    payload.external_id,
                    payload.title,
                    payload.year as i64,
                    payload.overview,
                    payload.poster_url,
                    requested_by,
                    profile,
                    seasons_json,
                    status,
                    eps_json,
                    now
                ],
            )?;
        }

        let created = self
            .list_requests()?
            .into_iter()
            .find(|r| r.id == id)
            .ok_or_else(|| anyhow!("created request missing"))?;

        let _ = publish_event(
            session,
            keys::requests::EVENT_CREATED,
            "seerr",
            format!(
                "New {} request: '{} ({})' by {} [{}]",
                created.media_type, created.title, created.year, created.requested_by, created.status
            ),
            &created,
        )
        .await;

        if auto_approve {
            let _ = publish_event(
                session,
                keys::requests::EVENT_APPROVED,
                "seerr",
                format!(
                    "Auto-approved '{}' -> triggering {} pipeline over Zenoh",
                    created.title,
                    if created.media_type == "movie" {
                        "Radarr"
                    } else {
                        "Sonarr"
                    }
                ),
                &created,
            )
            .await;
        }

        Ok(created)
    }

    async fn moderate_request(
        &self,
        session: &zenoh::Session,
        payload: ModerateRequestPayload,
    ) -> Result<MediaRequest> {
        let new_status = if payload.approve {
            "approved"
        } else {
            "declined"
        };
        let now = Utc::now().to_rfc3339();
        {
            let db = self.db.lock();
            let updated = db.execute(
                "UPDATE requests SET status = ?2, updated_at = ?3 WHERE id = ?1",
                params![payload.request_id, new_status, now],
            )?;
            if updated == 0 {
                bail!("request '{}' not found", payload.request_id);
            }
        }

        let req = self
            .list_requests()?
            .into_iter()
            .find(|r| r.id == payload.request_id)
            .ok_or_else(|| anyhow!("request not found"))?;

        if payload.approve {
            let _ = publish_event(
                session,
                keys::requests::EVENT_APPROVED,
                "seerr",
                format!("Approved request '{}' -> dispatching over Zenoh", req.title),
                &req,
            )
            .await;
        }

        Ok(req)
    }

    fn mark_downloading(&self, request_id: &str, info_hash: Option<&str>) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        let db = self.db.lock();
        db.execute(
            "UPDATE requests SET status = 'downloading', active_info_hash = COALESCE(?2, active_info_hash), updated_at = ?3
             WHERE id = ?1 AND status != 'available'",
            params![request_id, info_hash, now],
        )?;
        Ok(())
    }

    async fn mark_available(
        &self,
        session: &zenoh::Session,
        request_id: Option<&str>,
        title: &str,
        imported_path: &str,
    ) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        let updated_count = {
            let db = self.db.lock();
            if let Some(rid) = request_id {
                db.execute(
                    "UPDATE requests SET status = 'available', imported_path = ?2, updated_at = ?3 WHERE id = ?1",
                    params![rid, imported_path, now],
                )?
            } else {
                db.execute(
                    "UPDATE requests SET status = 'available', imported_path = ?2, updated_at = ?3 WHERE lower(title) = lower(?1)",
                    params![title, imported_path, now],
                )?
            }
        };

        let sync_note = self.notify_media_server_refresh().await;

        if updated_count > 0 {
            let _ = publish_event(
                session,
                keys::requests::EVENT_AVAILABLE,
                "seerr",
                format!(
                    "'{}' is now AVAILABLE at {} (Media Server sync: {})",
                    title, imported_path, sync_note
                ),
                &json!({
                    "request_id": request_id,
                    "title": title,
                    "imported_path": imported_path,
                    "media_server_sync": sync_note,
                }),
            )
            .await;
        }
        Ok(())
    }

    async fn notify_media_server_refresh(&self) -> String {
        let row: Option<(String, String, Option<String>, bool)> = {
            let db = self.db.lock();
            db.query_row(
                "SELECT server_kind, base_url, api_token, notify_on_import FROM media_server WHERE id = 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get::<_, i64>(3)? != 0)),
            )
            .optional()
            .ok()
            .flatten()
        };

        let Some((kind, base_url, token, notify)) = row else {
            return "none".to_string();
        };
        if !notify || kind == "none" || base_url.trim().is_empty() {
            return "disabled".to_string();
        }
        let Some(tok) = token.map(|t| t.trim().to_string()).filter(|t| !t.is_empty()) else {
            return format!("{kind} (watching ZFS folder; add API key for instant push)");
        };

        let base = base_url.trim().trim_end_matches('/');
        let res = match kind.as_str() {
            "jellyfin" | "emby" => {
                let url = format!("{base}/Library/Refresh");
                self.http
                    .post(&url)
                    .header("X-Emby-Token", &tok)
                    .header("Content-Length", "0")
                    .send()
                    .await
            }
            "plex" => {
                let url = format!(
                    "{base}/library/sections/all/refresh?X-Plex-Token={}",
                    urlencoding::encode(&tok)
                );
                self.http.get(&url).send().await
            }
            _ => return kind,
        };

        match res {
            Ok(resp) if resp.status().is_success() => {
                let now = Utc::now().to_rfc3339();
                let db = self.db.lock();
                let _ = db.execute(
                    "UPDATE media_server SET last_sync = ?1 WHERE id = 1",
                    params![now],
                );
                format!("{kind} refreshed (HTTP {})", resp.status().as_u16())
            }
            Ok(resp) => format!("{kind} HTTP {}", resp.status().as_u16()),
            Err(e) => format!("{kind} unreachable ({e})"),
        }
    }

    async fn discover(
        &self,
        session: &zenoh::Session,
        q: DiscoverQuery,
    ) -> Result<Vec<CatalogMediaItem>> {
        // Cross-reference live availability from Radarr, Sonarr, and local Requests
        let mut status_by_title: HashMap<String, String> = HashMap::new();

        for r in self.list_requests().unwrap_or_default() {
            status_by_title.insert(r.title.to_ascii_lowercase(), r.status);
        }
        if let Ok(movies) = zenoh_query::<(), Vec<MovieItem>>(
            session,
            keys::movies::LIST,
            None,
            Duration::from_secs(2),
        )
        .await
        {
            for m in movies {
                let st = if m.status == "downloaded" {
                    "available"
                } else if m.status == "downloading" {
                    "downloading"
                } else {
                    "approved"
                };
                status_by_title.insert(m.title.to_ascii_lowercase(), st.to_string());
            }
        }
        if let Ok(series) = zenoh_query::<(), Vec<SeriesItem>>(
            session,
            keys::tv::SERIES,
            None,
            Duration::from_secs(2),
        )
        .await
        {
            for s in series {
                let st = if s.downloaded_count > 0 && s.downloaded_count >= s.episode_count {
                    "available"
                } else if s.downloaded_count > 0 {
                    "downloading"
                } else {
                    "approved"
                };
                status_by_title.insert(s.title.to_ascii_lowercase(), st.to_string());
            }
        }

        let needle = q
            .query
            .as_deref()
            .map(str::trim)
            .unwrap_or("")
            .to_ascii_lowercase();
        let type_filter = q.media_type.as_deref().unwrap_or("all");

        let mut items: Vec<CatalogMediaItem> = builtin_open_media_catalog()
            .into_iter()
            .filter(|item| {
                (type_filter == "all" || item.media_type == type_filter)
                    && (needle.is_empty()
                        || item.title.to_ascii_lowercase().contains(&needle)
                        || item.overview.to_ascii_lowercase().contains(&needle)
                        || item
                            .genres
                            .iter()
                            .any(|g| g.to_ascii_lowercase().contains(&needle)))
            })
            .collect();

        // Optional live external metadata search when user types a search query
        if !needle.is_empty() {
            if let Some(ref tmdb_key) = self.tmdb_api_key {
                if let Ok(mut tmdb_items) = self.search_tmdb(tmdb_key, &needle, type_filter).await {
                    items.append(&mut tmdb_items);
                }
            } else if type_filter == "all" || type_filter == "tv" {
                if let Ok(mut tvmaze_items) = self.search_tvmaze(&needle).await {
                    items.append(&mut tvmaze_items);
                }
            }
        }

        for item in &mut items {
            if let Some(st) = status_by_title.get(&item.title.to_ascii_lowercase()) {
                item.availability = st.clone();
            }
        }

        Ok(items)
    }

    async fn search_tvmaze(&self, query: &str) -> Result<Vec<CatalogMediaItem>> {
        let url = format!(
            "https://api.tvmaze.com/search/shows?q={}",
            urlencoding::encode(query)
        );
        let resp = self.http.get(&url).send().await?;
        if !resp.status().is_success() {
            return Ok(vec![]);
        }
        let arr: Vec<Value> = resp.json().await?;
        let mut out = Vec::new();
        for entry in arr.into_iter().take(6) {
            let Some(show) = entry.get("show") else {
                continue;
            };
            let Some(title) = show.get("name").and_then(|v| v.as_str()) else {
                continue;
            };
            let id = show.get("id").and_then(|v| v.as_i64());
            let year = show
                .get("premiered")
                .and_then(|v| v.as_str())
                .and_then(|s| s.get(0..4))
                .and_then(|y| y.parse::<u16>().ok())
                .unwrap_or(2024);
            let raw_summary = show
                .get("summary")
                .and_then(|v| v.as_str())
                .unwrap_or("Discoverable series via TVMaze catalog.");
            let clean_summary = raw_summary
                .replace("<p>", "")
                .replace("</p>", "")
                .replace("<b>", "")
                .replace("</b>", "")
                .replace("<i>", "")
                .replace("</i>", "");
            let poster = show
                .pointer("/image/medium")
                .and_then(|v| v.as_str())
                .map(String::from);
            let rating = show
                .pointer("/rating/average")
                .and_then(|v| v.as_f64())
                .unwrap_or(7.8) as f32;
            let genres = show
                .get("genres")
                .and_then(|v| v.as_array())
                .map(|a| {
                    a.iter()
                        .filter_map(|x| x.as_str().map(String::from))
                        .collect()
                })
                .unwrap_or_else(|| vec!["Drama".to_string()]);

            out.push(CatalogMediaItem {
                catalog_id: format!("tvmaze-{}", id.unwrap_or(0)),
                media_type: "tv".to_string(),
                external_id: id,
                title: title.to_string(),
                year,
                overview: clean_summary,
                poster_url: poster,
                backdrop_tone: "teal".to_string(),
                rating,
                genres,
                availability: "unrequested".to_string(),
                open_license: None,
                default_episodes: vec![
                    EpisodeSeedInput {
                        season_number: 1,
                        episode_number: 1,
                        title: "Pilot".to_string(),
                        air_date: Some(format!("{year}-01-10")),
                    },
                    EpisodeSeedInput {
                        season_number: 1,
                        episode_number: 2,
                        title: "Episode 2".to_string(),
                        air_date: Some(format!("{year}-01-17")),
                    },
                ],
            });
        }
        Ok(out)
    }

    async fn search_tmdb(
        &self,
        api_key: &str,
        query: &str,
        type_filter: &str,
    ) -> Result<Vec<CatalogMediaItem>> {
        let url = format!(
            "https://api.themoviedb.org/3/search/multi?api_key={}&query={}",
            urlencoding::encode(api_key),
            urlencoding::encode(query)
        );
        let resp = self.http.get(&url).send().await?;
        if !resp.status().is_success() {
            return Ok(vec![]);
        }
        let body: Value = resp.json().await?;
        let results = body
            .get("results")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        let mut out = Vec::new();
        for item in results.into_iter().take(8) {
            let mtype = item
                .get("media_type")
                .and_then(|v| v.as_str())
                .unwrap_or("movie");
            if mtype != "movie" && mtype != "tv" {
                continue;
            }
            if type_filter != "all" && mtype != type_filter {
                continue;
            }
            let title = item
                .get("title")
                .or_else(|| item.get("name"))
                .and_then(|v| v.as_str())
                .unwrap_or("Untitled");
            let year = item
                .get("release_date")
                .or_else(|| item.get("first_air_date"))
                .and_then(|v| v.as_str())
                .and_then(|s| s.get(0..4))
                .and_then(|y| y.parse::<u16>().ok())
                .unwrap_or(2025);
            let poster = item
                .get("poster_path")
                .and_then(|v| v.as_str())
                .map(|p| format!("https://image.tmdb.org/t/p/w500{p}"));

            out.push(CatalogMediaItem {
                catalog_id: format!(
                    "tmdb-{mtype}-{}",
                    item.get("id").and_then(|v| v.as_i64()).unwrap_or(0)
                ),
                media_type: mtype.to_string(),
                external_id: item.get("id").and_then(|v| v.as_i64()),
                title: title.to_string(),
                year,
                overview: item
                    .get("overview")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string(),
                poster_url: poster,
                backdrop_tone: "amber".to_string(),
                rating: item
                    .get("vote_average")
                    .and_then(|v| v.as_f64())
                    .unwrap_or(7.5) as f32,
                genres: vec![mtype.to_uppercase()],
                availability: "unrequested".to_string(),
                open_license: None,
                default_episodes: vec![],
            });
        }
        Ok(out)
    }
}

fn builtin_open_media_catalog() -> Vec<CatalogMediaItem> {
    vec![
        CatalogMediaItem {
            catalog_id: "open-sintel".to_string(),
            media_type: "movie".to_string(),
            external_id: Some(45745),
            title: "Sintel".to_string(),
            year: 2010,
            overview: "A lone warrior searches the jagged peaks of Ishtar for Scales, a baby dragon she nursed back to health, in Blender Foundation's landmark open-movie fantasy epic.".to_string(),
            poster_url: None,
            backdrop_tone: "amber".to_string(),
            rating: 8.4,
            genres: vec!["Fantasy".into(), "Adventure".into(), "2160p Remux".into()],
            availability: "unrequested".to_string(),
            open_license: Some("CC-BY 3.0 • Seeded in Swarm".to_string()),
            default_episodes: vec![],
        },
        CatalogMediaItem {
            catalog_id: "open-tears-of-steel".to_string(),
            media_type: "movie".to_string(),
            external_id: Some(136797),
            title: "Tears of Steel".to_string(),
            year: 2012,
            overview: "In a cyberpunk future Amsterdam, a team of scientists and warriors re-stage a pivotal memory inside the Oude Kerk to save the world from destructive robots.".to_string(),
            poster_url: None,
            backdrop_tone: "cyan".to_string(),
            rating: 8.1,
            genres: vec!["Sci-Fi".into(), "Cyberpunk".into(), "2160p HDR10".into()],
            availability: "unrequested".to_string(),
            open_license: Some("CC-BY 3.0 • Seeded in Swarm".to_string()),
            default_episodes: vec![],
        },
        CatalogMediaItem {
            catalog_id: "open-cosmos-laundromat".to_string(),
            media_type: "tv".to_string(),
            external_id: Some(354912),
            title: "Cosmos Laundromat".to_string(),
            year: 2015,
            overview: "On a windswept island, suicidal sheep Franck meets mysterious salesman Victor inside a cosmic laundromat where every dryer cycle leads to another lifetime.".to_string(),
            poster_url: None,
            backdrop_tone: "emerald".to_string(),
            rating: 8.6,
            genres: vec!["Sci-Fi".into(), "Absurdist".into(), "1080p AV1".into()],
            availability: "unrequested".to_string(),
            open_license: Some("CC-BY 4.0 • S01E01–E02 Seeded".to_string()),
            default_episodes: vec![
                EpisodeSeedInput {
                    season_number: 1,
                    episode_number: 1,
                    title: "First Cycle".to_string(),
                    air_date: Some("2015-08-10".to_string()),
                },
                EpisodeSeedInput {
                    season_number: 1,
                    episode_number: 2,
                    title: "Next Wash".to_string(),
                    air_date: Some("2015-08-17".to_string()),
                },
            ],
        },
        CatalogMediaItem {
            catalog_id: "open-spring".to_string(),
            media_type: "movie".to_string(),
            external_id: Some(593961),
            title: "Spring".to_string(),
            year: 2019,
            overview: "Shepherd girl Spring and her loyal dog face ancient cloud spirits in the frozen mountain valleys in order to unlock the cycle of seasons.".to_string(),
            poster_url: None,
            backdrop_tone: "teal".to_string(),
            rating: 8.3,
            genres: vec!["Mythology".into(), "Animation".into(), "2160p DV HDR".into()],
            availability: "unrequested".to_string(),
            open_license: Some("CC-BY 4.0 • Seeded in Swarm".to_string()),
            default_episodes: vec![],
        },
        CatalogMediaItem {
            catalog_id: "open-charge".to_string(),
            media_type: "movie".to_string(),
            external_id: Some(1062722),
            title: "Charge".to_string(),
            year: 2022,
            overview: "In an ultra-cold energy-starved dystopia, an elderly outlaw breaks into an automated battery factory only to confront a relentless cybernetic security guard.".to_string(),
            poster_url: None,
            backdrop_tone: "crimson".to_string(),
            rating: 8.2,
            genres: vec!["Action".into(), "Cyberpunk".into(), "1080p BluRay".into()],
            availability: "unrequested".to_string(),
            open_license: Some("CC-BY 4.0 • Seeded in Swarm".to_string()),
            default_episodes: vec![],
        },
        CatalogMediaItem {
            catalog_id: "open-wing-it".to_string(),
            media_type: "tv".to_string(),
            external_id: Some(1171640),
            title: "Wing It".to_string(),
            year: 2023,
            overview: "An obsessive barn-cat mechanic and a clumsy stray dog team up to build a rocket out of farmyard scrap, sparking chaotic test flights.".to_string(),
            poster_url: None,
            backdrop_tone: "gold".to_string(),
            rating: 8.0,
            genres: vec!["Comedy".into(), "Sci-Fi".into(), "1080p HEVC".into()],
            availability: "unrequested".to_string(),
            open_license: Some("CC-BY 4.0 • S01E01–E02 Seeded".to_string()),
            default_episodes: vec![
                EpisodeSeedInput {
                    season_number: 1,
                    episode_number: 1,
                    title: "Ignition".to_string(),
                    air_date: Some("2023-08-29".to_string()),
                },
                EpisodeSeedInput {
                    season_number: 1,
                    episode_number: 2,
                    title: "Orbit".to_string(),
                    air_date: Some("2023-09-05".to_string()),
                },
            ],
        },
        CatalogMediaItem {
            catalog_id: "open-big-buck-bunny".to_string(),
            media_type: "movie".to_string(),
            external_id: Some(10378),
            title: "Big Buck Bunny".to_string(),
            year: 2008,
            overview: "A gentle giant rabbit's peaceful forest morning is shattered by three mischievous rodents, leading to an elaborate woodland counter-trap.".to_string(),
            poster_url: None,
            backdrop_tone: "forest".to_string(),
            rating: 7.9,
            genres: vec!["Comedy".into(), "Short".into(), "1080p AV1".into()],
            availability: "unrequested".to_string(),
            open_license: Some("CC-BY 3.0 • Seeded in Swarm".to_string()),
            default_episodes: vec![],
        },
    ]
}
