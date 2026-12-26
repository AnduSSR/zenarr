//! `zenarr-plugin-prowlarr` — Out-of-process Indexer Mesh & Reactive RSS Micro-Plugin.
//!
//! Manages Torznab XML indexers, Internet Archive Public-Domain Cinema JSON search,
//! and the local loopback Open-Media BitTorrent swarm, broadcasting new RSS releases
//! over Eclipse Zenoh so `radarr` and `sonarr` match releases with zero HTTP polling.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow, bail};
use chrono::Utc;
use clap::Parser;
use parking_lot::Mutex;
use quick_xml::Reader;
use quick_xml::events::Event;
use rusqlite::{Connection, params};
use serde_json::json;
use uuid::Uuid;

use zenarr_sdk::{
    DemoSeedInfo, IdPayload, IndexerConfig, IndexerProtocol, IndexerSearchRequest, PluginIdentity,
    ReleaseCandidate, decode_optional_payload, decode_query_payload, init_tracing, keys,
    open_plugin_session, open_sqlite_wal, parse_release_title, publish_event,
    register_plugin_runtime, reply_result, zenoh_query,
};

#[derive(Debug, Parser)]
struct Args {
    #[arg(long, env = "ZENARR_ENDPOINT", default_value = "unixsock-stream//tmp/zenarr/zenoh.sock")]
    endpoint: String,
    #[arg(long, env = "ZENARR_CONFIG_DIR", default_value = "/tmp/zenarr/config")]
    config_dir: PathBuf,
}

struct ProwlarrState {
    db: Mutex<Connection>,
    http: reqwest::Client,
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing("zenarr-plugin-prowlarr");
    let args = Args::parse();

    let db_path = args.config_dir.join("db/prowlarr.db");
    let conn = open_sqlite_wal(&db_path)?;
    init_db(&conn)?;

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(7))
        .user_agent("ZenArr-Prowlarr/0.1")
        .build()?;

    let session = open_plugin_session(&args.endpoint).await?;
    let _guards = register_plugin_runtime(
        &session,
        &args.endpoint,
        &db_path,
        PluginIdentity {
            id: "prowlarr".to_string(),
            name: "ZenArr Indexer Mesh".to_string(),
            role: "indexer_manager".to_string(),
            replaces: "Prowlarr".to_string(),
            capabilities: vec![
                "torznab-xml".to_string(),
                "archive-org-public-domain".to_string(),
                "open-media-swarm".to_string(),
                "reactive-zenoh-rss".to_string(),
            ],
        },
    )
    .await?;

    let state = Arc::new(ProwlarrState {
        db: Mutex::new(conn),
        http,
    });

    // 1. zenarr/indexer/list
    let st_list = Arc::clone(&state);
    let _q_list = session
        .declare_queryable(keys::indexer::LIST)
        .callback(move |query| {
            let st = Arc::clone(&st_list);
            tokio::spawn(async move {
                reply_result(&query, keys::indexer::LIST, st.list_indexers()).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 2. zenarr/indexer/upsert
    let st_up = Arc::clone(&state);
    let _q_up = session
        .declare_queryable(keys::indexer::UPSERT)
        .callback(move |query| {
            let st = Arc::clone(&st_up);
            tokio::spawn(async move {
                let res = async {
                    let cfg: IndexerConfig = decode_query_payload(&query)?;
                    st.upsert_indexer(cfg)
                }
                .await;
                reply_result(&query, keys::indexer::UPSERT, res).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 3. zenarr/indexer/delete
    let st_del = Arc::clone(&state);
    let _q_del = session
        .declare_queryable(keys::indexer::DELETE)
        .callback(move |query| {
            let st = Arc::clone(&st_del);
            tokio::spawn(async move {
                let res = async {
                    let p: IdPayload = decode_query_payload(&query)?;
                    st.delete_indexer(&p.id)
                }
                .await;
                reply_result(&query, keys::indexer::DELETE, res).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 4. zenarr/indexer/test
    let st_test = Arc::clone(&state);
    let sess_test = session.clone();
    let _q_test = session
        .declare_queryable(keys::indexer::TEST)
        .callback(move |query| {
            let st = Arc::clone(&st_test);
            let z = sess_test.clone();
            tokio::spawn(async move {
                let res = async {
                    let p: IdPayload = decode_query_payload(&query)?;
                    st.test_indexer(&z, &p.id).await
                }
                .await;
                reply_result(&query, keys::indexer::TEST, res).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 5. zenarr/indexer/search
    let st_search = Arc::clone(&state);
    let sess_search = session.clone();
    let _q_search = session
        .declare_queryable(keys::indexer::SEARCH)
        .callback(move |query| {
            let st = Arc::clone(&st_search);
            let z = sess_search.clone();
            tokio::spawn(async move {
                let res = async {
                    let req: IndexerSearchRequest = decode_optional_payload(&query)?;
                    st.search_all(&z, req).await
                }
                .await;
                reply_result(&query, keys::indexer::SEARCH, res).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 6. zenarr/indexer/rss_sync
    let st_rss = Arc::clone(&state);
    let sess_rss = session.clone();
    let _q_rss = session
        .declare_queryable(keys::indexer::RSS_SYNC)
        .callback(move |query| {
            let st = Arc::clone(&st_rss);
            let z = sess_rss.clone();
            tokio::spawn(async move {
                let res = st.run_rss_sync(&z).await;
                reply_result(&query, keys::indexer::RSS_SYNC, res).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    tracing::info!("zenarr-plugin-prowlarr ready on Zenoh bus");
    tokio::signal::ctrl_c().await?;
    Ok(())
}

fn init_db(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS indexers (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            protocol TEXT NOT NULL,
            base_url TEXT NOT NULL,
            username TEXT,
            api_key TEXT,
            categories_json TEXT NOT NULL,
            priority INTEGER NOT NULL DEFAULT 25,
            enabled INTEGER NOT NULL DEFAULT 1,
            supports_rss INTEGER NOT NULL DEFAULT 1,
            supports_search INTEGER NOT NULL DEFAULT 1,
            last_latency_ms INTEGER,
            last_status TEXT NOT NULL DEFAULT 'healthy'
        );",
    )?;
    // Seamless migration for existing SQLite databases created before username was added
    let _ = conn.execute("ALTER TABLE indexers ADD COLUMN username TEXT", []);

    let count: i64 = conn.query_row("SELECT COUNT(*) FROM indexers", [], |r| r.get(0))?;
    if count == 0 {
        conn.execute(
            "INSERT INTO indexers (id, name, protocol, base_url, username, api_key, categories_json, priority, enabled, supports_rss, supports_search, last_latency_ms, last_status)
             VALUES (?1, ?2, ?3, ?4, NULL, NULL, ?5, ?6, 1, 1, 1, 1, 'healthy')",
            params![
                "open-swarm",
                "ZenArr Open-Media BitTorrent Swarm (CC-BY)",
                "local_loopback_swarm",
                "zenoh://zenarr/torrent/create_demo_seed",
                "[2000,2040,2045,5000,5040]",
                10
            ],
        )?;
        conn.execute(
            "INSERT INTO indexers (id, name, protocol, base_url, username, api_key, categories_json, priority, enabled, supports_rss, supports_search, last_latency_ms, last_status)
             VALUES (?1, ?2, ?3, ?4, NULL, NULL, ?5, ?6, 1, 1, 1, 45, 'healthy')",
            params![
                "archive-org",
                "Internet Archive Public-Domain Cinema",
                "archive_org",
                "https://archive.org/advancedsearch.php",
                "[2000,5000]",
                25
            ],
        )?;
    }
    Ok(())
}

impl ProwlarrState {
    fn list_indexers(&self) -> Result<Vec<IndexerConfig>> {
        let db = self.db.lock();
        let mut stmt = db.prepare(
            "SELECT id, name, protocol, base_url, username, api_key, categories_json, priority, enabled,
                    supports_rss, supports_search, last_latency_ms, last_status
             FROM indexers ORDER BY priority ASC, name ASC",
        )?;
        let rows = stmt.query_map([], |r| {
            let proto_str: String = r.get(2)?;
            let protocol = match proto_str.as_str() {
                "torznab" => IndexerProtocol::Torznab,
                "filelist" => IndexerProtocol::FileList,
                "archive_org" => IndexerProtocol::ArchiveOrg,
                _ => IndexerProtocol::LocalLoopbackSwarm,
            };
            let cats_str: String = r.get(6)?;
            let categories: Vec<u32> = serde_json::from_str(&cats_str).unwrap_or_default();
            Ok(IndexerConfig {
                id: r.get(0)?,
                name: r.get(1)?,
                protocol,
                base_url: r.get(3)?,
                username: r.get(4)?,
                api_key: r.get(5)?,
                categories,
                priority: r.get(7)?,
                enabled: r.get::<_, i64>(8)? != 0,
                supports_rss: r.get::<_, i64>(9)? != 0,
                supports_search: r.get::<_, i64>(10)? != 0,
                last_latency_ms: r.get::<_, Option<i64>>(11)?.map(|v| v as u64),
                last_status: r.get(12)?,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    fn upsert_indexer(&self, mut cfg: IndexerConfig) -> Result<IndexerConfig> {
        if cfg.id.trim().is_empty() {
            cfg.id = format!("idx-{}", &Uuid::new_v4().to_string()[..8]);
        }
        let proto = match cfg.protocol {
            IndexerProtocol::Torznab => "torznab",
            IndexerProtocol::FileList => "filelist",
            IndexerProtocol::ArchiveOrg => "archive_org",
            IndexerProtocol::LocalLoopbackSwarm => "local_loopback_swarm",
        };
        let cats = serde_json::to_string(&cfg.categories)?;
        let db = self.db.lock();
        db.execute(
            "INSERT INTO indexers (id, name, protocol, base_url, username, api_key, categories_json, priority, enabled, supports_rss, supports_search, last_latency_ms, last_status)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
             ON CONFLICT(id) DO UPDATE SET
                name = excluded.name,
                protocol = excluded.protocol,
                base_url = excluded.base_url,
                username = excluded.username,
                api_key = excluded.api_key,
                categories_json = excluded.categories_json,
                priority = excluded.priority,
                enabled = excluded.enabled",
            params![
                cfg.id,
                cfg.name,
                proto,
                cfg.base_url,
                cfg.username,
                cfg.api_key,
                cats,
                cfg.priority,
                cfg.enabled as i64,
                cfg.supports_rss as i64,
                cfg.supports_search as i64,
                cfg.last_latency_ms.map(|v| v as i64),
                if cfg.last_status.is_empty() {
                    "healthy"
                } else {
                    &cfg.last_status
                }
            ],
        )?;
        Ok(cfg)
    }

    fn delete_indexer(&self, id: &str) -> Result<serde_json::Value> {
        let db = self.db.lock();
        db.execute("DELETE FROM indexers WHERE id = ?1", params![id])?;
        Ok(json!({ "deleted": id }))
    }

    async fn test_indexer(
        &self,
        session: &zenoh::Session,
        id: &str,
    ) -> Result<serde_json::Value> {
        let all = self.list_indexers()?;
        let idx = all
            .into_iter()
            .find(|i| i.id == id)
            .ok_or_else(|| anyhow!("indexer '{id}' not found"))?;

        let t0 = Instant::now();
        let status = match idx.protocol {
            IndexerProtocol::LocalLoopbackSwarm => {
                let seeds: Vec<DemoSeedInfo> = zenoh_query::<(), Vec<DemoSeedInfo>>(
                    session,
                    keys::torrent::CREATE_DEMO_SEED,
                    None,
                    Duration::from_secs(3),
                )
                .await?;
                format!("healthy ({} active seeds)", seeds.len())
            }
            IndexerProtocol::ArchiveOrg => {
                let resp = self
                    .http
                    .get("https://archive.org/advancedsearch.php?q=collection:(feature_films)&fl[]=identifier&rows=1&output=json")
                    .send()
                    .await?;
                if resp.status().is_success() {
                    "healthy".to_string()
                } else {
                    format!("HTTP {}", resp.status())
                }
            }
            IndexerProtocol::Torznab => {
                let mut url = format!("{}?t=caps", idx.base_url.trim_end_matches('/'));
                if let Some(ref key) = idx.api_key {
                    if !key.is_empty() {
                        url.push_str(&format!("&apikey={}", urlencoding::encode(key)));
                    }
                }
                let resp = self.http.get(&url).send().await?;
                if resp.status().is_success() {
                    "healthy".to_string()
                } else {
                    bail!("Torznab endpoint returned HTTP {}", resp.status());
                }
            }
            IndexerProtocol::FileList => {
                let (user, passkey) = filelist_credentials(&idx)?;
                let url = format!("{}?action=latest-torrents", filelist_api_url(&idx.base_url));
                let resp = self
                    .http
                    .get(&url)
                    .basic_auth(user, Some(passkey))
                    .send()
                    .await?;
                let status_code = resp.status();
                let body = resp.text().await?;
                if status_code.as_u16() == 429 {
                    bail!("Rate limited by FileList (max 150 req/hr)");
                }
                if !status_code.is_success() {
                    if let Ok(err) = serde_json::from_str::<FileListErrorResponse>(&body) {
                        bail!("FileList error: {}", err.error);
                    }
                    bail!("FileList returned HTTP {}", status_code);
                }
                let items = parse_filelist_json(&body, &idx)?;
                format!("healthy ({} latest torrents)", items.len())
            }
        };

        let latency = t0.elapsed().as_millis() as u64;
        {
            let db = self.db.lock();
            db.execute(
                "UPDATE indexers SET last_latency_ms = ?2, last_status = ?3 WHERE id = ?1",
                params![id, latency as i64, status],
            )?;
        }

        Ok(json!({
            "id": id,
            "latency_ms": latency,
            "status": status
        }))
    }

    async fn search_all(
        &self,
        session: &zenoh::Session,
        req: IndexerSearchRequest,
    ) -> Result<Vec<ReleaseCandidate>> {
        let t0 = Instant::now();
        let enabled: Vec<IndexerConfig> = self
            .list_indexers()?
            .into_iter()
            .filter(|i| i.enabled && i.supports_search)
            .collect();

        let mut results = Vec::new();
        for idx in &enabled {
            match self.search_single_indexer(session, idx, &req).await {
                Ok(mut items) => results.append(&mut items),
                Err(err) => {
                    tracing::warn!(indexer = %idx.name, error = %err, "indexer query failed");
                }
            }
        }

        // Sort by seeders descending
        results.sort_by(|a, b| b.seeders.cmp(&a.seeders));

        let elapsed_ms = t0.elapsed().as_millis() as u64;
        let _ = publish_event(
            session,
            keys::indexer::EVENT_SEARCHED,
            "prowlarr",
            format!(
                "Searched {} indexers for '{}' -> {} releases in {} ms",
                enabled.len(),
                if req.query.is_empty() { "*" } else { &req.query },
                results.len(),
                elapsed_ms
            ),
            &json!({
                "query": req.query,
                "results": results.len(),
                "elapsed_ms": elapsed_ms,
            }),
        )
        .await;

        Ok(results)
    }

    async fn search_single_indexer(
        &self,
        session: &zenoh::Session,
        idx: &IndexerConfig,
        req: &IndexerSearchRequest,
    ) -> Result<Vec<ReleaseCandidate>> {
        match idx.protocol {
            IndexerProtocol::LocalLoopbackSwarm => {
                let seeds: Vec<DemoSeedInfo> = zenoh_query::<(), Vec<DemoSeedInfo>>(
                    session,
                    keys::torrent::CREATE_DEMO_SEED,
                    None,
                    Duration::from_secs(4),
                )
                .await?;

                let needle_tokens: Vec<String> = req
                    .query
                    .to_ascii_lowercase()
                    .replace(['.', '_', '-', ':'], " ")
                    .split_whitespace()
                    .map(String::from)
                    .collect();

                let mut out = Vec::new();
                for (i, seed) in seeds.into_iter().enumerate() {
                    let parsed = parse_release_title(&seed.title);
                    let hay = seed.title.to_ascii_lowercase().replace('.', " ");

                    if !needle_tokens.is_empty()
                        && !needle_tokens.iter().all(|tok| hay.contains(tok))
                    {
                        continue;
                    }

                    if let Some(ref mt) = req.media_type {
                        let is_tv = parsed.season.is_some() || parsed.is_season_pack;
                        if mt == "movie" && is_tv {
                            continue;
                        }
                        if mt == "tv" && !is_tv {
                            continue;
                        }
                    }
                    if let Some(s) = req.season {
                        if parsed.season != Some(s) {
                            continue;
                        }
                    }
                    if let Some(ep) = req.episode {
                        if !parsed.is_season_pack && parsed.episode != Some(ep) {
                            continue;
                        }
                    }

                    let is_tv = parsed.season.is_some();
                    out.push(ReleaseCandidate {
                        guid: format!("swarm-{}", seed.info_hash),
                        indexer_id: idx.id.clone(),
                        indexer_name: idx.name.clone(),
                        title: seed.title,
                        size_bytes: seed.size_bytes,
                        seeders: 140 - (i as u32 * 7),
                        leechers: 4,
                        download_url: format!("magnet:?xt=urn:btih:{}", seed.info_hash),
                        torrent_bytes_b64: Some(seed.torrent_bytes_b64),
                        initial_peers: vec![seed.seeder_peer_addr],
                        info_url: None,
                        publish_date: Utc::now().to_rfc3339(),
                        categories: if is_tv { vec![5040] } else { vec![2040] },
                        parsed,
                    });
                }
                Ok(out)
            }
            IndexerProtocol::ArchiveOrg => {
                if req.query.trim().is_empty() {
                    return Ok(vec![]);
                }
                let q = format!(
                    "collection:(feature_films) AND title:({})",
                    req.query.trim()
                );
                let url = format!(
                    "{}?q={}&fl[]=identifier&fl[]=title&fl[]=year&fl[]=item_size&rows=6&output=json",
                    idx.base_url,
                    urlencoding::encode(&q)
                );
                let resp = self.http.get(&url).send().await?;
                if !resp.status().is_success() {
                    return Ok(vec![]);
                }
                let body: serde_json::Value = resp.json().await?;
                let docs = body
                    .pointer("/response/docs")
                    .and_then(|v| v.as_array())
                    .cloned()
                    .unwrap_or_default();

                let mut out = Vec::new();
                for doc in docs {
                    let Some(ident) = doc.get("identifier").and_then(|v| v.as_str()) else {
                        continue;
                    };
                    let raw_title = doc
                        .get("title")
                        .and_then(|v| v.as_str())
                        .unwrap_or(ident);
                    let year = doc
                        .get("year")
                        .and_then(|v| {
                            v.as_str()
                                .and_then(|s| s.parse::<u16>().ok())
                                .or_else(|| v.as_u64().map(|n| n as u16))
                        })
                        .unwrap_or(1968);
                    let size = doc
                        .get("item_size")
                        .and_then(|v| v.as_u64())
                        .unwrap_or(700 * 1024 * 1024);

                    let formatted_title = format!(
                        "{}.{}.720p.WEB-DL.H264-ArchiveOrg",
                        raw_title.replace(' ', "."),
                        year
                    );
                    let parsed = parse_release_title(&formatted_title);
                    out.push(ReleaseCandidate {
                        guid: format!("ia-{ident}"),
                        indexer_id: idx.id.clone(),
                        indexer_name: idx.name.clone(),
                        title: formatted_title,
                        size_bytes: size,
                        seeders: 25,
                        leechers: 2,
                        download_url: format!(
                            "https://archive.org/download/{ident}/{ident}_archive.torrent"
                        ),
                        torrent_bytes_b64: None,
                        initial_peers: vec![],
                        info_url: Some(format!("https://archive.org/details/{ident}")),
                        publish_date: Utc::now().to_rfc3339(),
                        categories: vec![2000],
                        parsed,
                    });
                }
                Ok(out)
            }
            IndexerProtocol::Torznab => {
                let mode = match req.media_type.as_deref() {
                    Some("tv") => "tvsearch",
                    Some("movie") => "movie",
                    _ => "search",
                };
                let mut url = format!(
                    "{}?t={mode}&q={}",
                    idx.base_url.trim_end_matches('/'),
                    urlencoding::encode(&req.query)
                );
                if let Some(ref key) = idx.api_key {
                    if !key.is_empty() {
                        url.push_str(&format!("&apikey={}", urlencoding::encode(key)));
                    }
                }
                if let Some(s) = req.season {
                    url.push_str(&format!("&season={s}"));
                }
                if let Some(ep) = req.episode {
                    url.push_str(&format!("&ep={ep}"));
                }
                let xml = self.http.get(&url).send().await?.text().await?;
                parse_torznab_xml(&xml, idx)
            }
            IndexerProtocol::FileList => {
                let (user, passkey) = filelist_credentials(idx)?;
                let mut params_vec: Vec<String> = Vec::new();
                let q = req.query.trim();

                if q.is_empty() {
                    params_vec.push("action=latest-torrents".to_string());
                } else {
                    params_vec.push("action=search-torrents".to_string());
                    let is_imdb = q.starts_with("tt")
                        && q.len() >= 7
                        && q[2..].chars().all(|c| c.is_ascii_digit());
                    if is_imdb {
                        params_vec.push("type=imdb".to_string());
                        params_vec.push(format!("query={}", urlencoding::encode(q)));
                    } else {
                        params_vec.push("type=name".to_string());
                        params_vec.push(format!("query={}", urlencoding::encode(q)));
                    }
                    if let Some(s) = req.season {
                        params_vec.push(format!("season={s}"));
                    }
                    if let Some(ep) = req.episode {
                        params_vec.push(format!("episode={ep}"));
                    }
                }

                match req.media_type.as_deref() {
                    // Movies SD/DVD/DVD-RO/HD/4K/HD-RO/Blu-Ray/3D/4K Blu-Ray/RO Dubbed
                    Some("movie") => params_vec.push("category=1,2,3,4,6,19,20,25,26,28".to_string()),
                    // Cartoons/TV HD/TV SD/Anime/TV 4K/RO Dubbed/K-Drama
                    Some("tv") => params_vec.push("category=15,21,23,24,27,28,31".to_string()),
                    _ => {}
                }

                let url = format!("{}?{}", filelist_api_url(&idx.base_url), params_vec.join("&"));
                let resp = self
                    .http
                    .get(&url)
                    .basic_auth(user, Some(passkey))
                    .send()
                    .await?;
                let status_code = resp.status();
                let body = resp.text().await?;
                if status_code.as_u16() == 429 {
                    bail!("Rate limited by FileList (max 150 req/hr)");
                }
                if !status_code.is_success() {
                    if let Ok(err) = serde_json::from_str::<FileListErrorResponse>(&body) {
                        bail!("FileList error: {}", err.error);
                    }
                    bail!("FileList returned HTTP {}", status_code);
                }
                parse_filelist_json(&body, idx)
            }
        }
    }

    async fn run_rss_sync(&self, session: &zenoh::Session) -> Result<serde_json::Value> {
        let releases = self
            .search_all(session, IndexerSearchRequest::default())
            .await?;
        for rel in releases.iter().take(10) {
            let _ = publish_event(
                session,
                keys::indexer::EVENT_RSS_RELEASE,
                "prowlarr",
                format!("RSS release announced: {}", rel.title),
                rel,
            )
            .await;
        }
        Ok(json!({ "announced_count": releases.len().min(10) }))
    }
}

fn parse_torznab_xml(xml: &str, idx: &IndexerConfig) -> Result<Vec<ReleaseCandidate>> {
    let mut reader = Reader::from_str(xml);
    reader.config_mut().trim_text(true);

    let mut out = Vec::new();
    let mut in_item = false;
    let mut current_tag = String::new();

    let mut title = String::new();
    let mut guid = String::new();
    let mut link = String::new();
    let mut pub_date = String::new();
    let mut size_bytes = 0u64;
    let mut seeders = 10u32;
    let mut leechers = 0u32;
    let mut categories = Vec::new();

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let name = String::from_utf8_lossy(e.name().as_ref()).into_owned();
                if name == "item" {
                    in_item = true;
                    title.clear();
                    guid.clear();
                    link.clear();
                    pub_date.clear();
                    size_bytes = 0;
                    seeders = 10;
                    leechers = 0;
                    categories.clear();
                } else if in_item {
                    if name == "enclosure" {
                        for attr in e.attributes().flatten() {
                            let k = String::from_utf8_lossy(attr.key.as_ref());
                            let v = String::from_utf8_lossy(&attr.value);
                            if k == "url" && link.is_empty() {
                                link = v.into_owned();
                            } else if k == "length" {
                                size_bytes = v.parse().unwrap_or(0);
                            }
                        }
                    }
                    current_tag = name;
                }
            }
            Ok(Event::Empty(e)) if in_item => {
                let name = String::from_utf8_lossy(e.name().as_ref()).into_owned();
                if name == "enclosure" {
                    for attr in e.attributes().flatten() {
                        let k = String::from_utf8_lossy(attr.key.as_ref());
                        let v = String::from_utf8_lossy(&attr.value);
                        if k == "url" && link.is_empty() {
                            link = v.into_owned();
                        } else if k == "length" {
                            size_bytes = v.parse().unwrap_or(0);
                        }
                    }
                } else if name.ends_with("attr") {
                    let mut attr_name = String::new();
                    let mut attr_val = String::new();
                    for attr in e.attributes().flatten() {
                        let k = String::from_utf8_lossy(attr.key.as_ref());
                        let v = String::from_utf8_lossy(&attr.value);
                        if k == "name" {
                            attr_name = v.into_owned();
                        } else if k == "value" {
                            attr_val = v.into_owned();
                        }
                    }
                    match attr_name.as_str() {
                        "seeders" => seeders = attr_val.parse().unwrap_or(seeders),
                        "peers" => {
                            let peers: u32 = attr_val.parse().unwrap_or(seeders);
                            leechers = peers.saturating_sub(seeders);
                        }
                        "size" if size_bytes == 0 => {
                            size_bytes = attr_val.parse().unwrap_or(0);
                        }
                        "category" => {
                            if let Ok(c) = attr_val.parse::<u32>() {
                                categories.push(c);
                            }
                        }
                        _ => {}
                    }
                }
            }
            Ok(Event::Text(e)) if in_item => {
                let txt = String::from_utf8_lossy(e.as_ref()).into_owned();
                match current_tag.as_str() {
                    "title" => title = txt,
                    "guid" => guid = txt,
                    "link" if link.is_empty() => link = txt,
                    "pubDate" => pub_date = txt,
                    "size" if size_bytes == 0 => size_bytes = txt.parse().unwrap_or(0),
                    _ => {}
                }
            }
            Ok(Event::End(e)) => {
                let name = String::from_utf8_lossy(e.name().as_ref()).into_owned();
                if name == "item" && in_item {
                    in_item = false;
                    if !title.is_empty() && !link.is_empty() {
                        let parsed = parse_release_title(&title);
                        out.push(ReleaseCandidate {
                            guid: if guid.is_empty() {
                                Uuid::new_v4().to_string()
                            } else {
                                guid.clone()
                            },
                            indexer_id: idx.id.clone(),
                            indexer_name: idx.name.clone(),
                            title: title.clone(),
                            size_bytes,
                            seeders,
                            leechers,
                            download_url: link.clone(),
                            torrent_bytes_b64: None,
                            initial_peers: vec![],
                            info_url: None,
                            publish_date: if pub_date.is_empty() {
                                Utc::now().to_rfc3339()
                            } else {
                                pub_date.clone()
                            },
                            categories: categories.clone(),
                            parsed,
                        });
                    }
                }
                current_tag.clear();
            }
            Ok(Event::Eof) => break,
            Err(_) => break,
            _ => {}
        }
    }
    Ok(out)
}

#[derive(Debug, serde::Deserialize)]
struct FileListErrorResponse {
    error: String,
}

#[derive(Debug, serde::Deserialize)]
struct FileListTorrent {
    id: u64,
    name: String,
    download_link: String,
    #[serde(default)]
    size: u64,
    #[serde(default)]
    seeders: u32,
    #[serde(default)]
    leechers: u32,
    #[serde(default)]
    upload_date: String,
    #[serde(default)]
    category: String,
}

fn filelist_api_url(base_url: &str) -> String {
    let trimmed = base_url.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        "https://filelist.io/api.php".to_string()
    } else if trimmed.ends_with("/api.php") {
        trimmed.to_string()
    } else {
        format!("{trimmed}/api.php")
    }
}

fn filelist_site_root(base_url: &str) -> String {
    let api = filelist_api_url(base_url);
    api.trim_end_matches("/api.php").to_string()
}

fn filelist_credentials(idx: &IndexerConfig) -> Result<(String, String)> {
    let user = idx.username.as_deref().unwrap_or("").trim();
    let key = idx.api_key.as_deref().unwrap_or("").trim();
    if !user.is_empty() && !key.is_empty() {
        return Ok((user.to_string(), key.to_string()));
    }
    if user.is_empty() {
        if let Some((u, p)) = key.split_once(':') {
            if !u.trim().is_empty() && !p.trim().is_empty() {
                return Ok((u.trim().to_string(), p.trim().to_string()));
            }
        }
    }
    bail!("FileList requires both username and passkey")
}

fn map_filelist_category(cat: &str) -> Vec<u32> {
    let lower = cat.to_ascii_lowercase();
    let is_tv = lower.contains("tv")
        || lower.contains("seriale")
        || lower.contains("anime")
        || lower.contains("cartoon")
        || lower.contains("desene")
        || lower.contains("k-drama");
    if is_tv && lower.contains("4k") {
        vec![5000, 5045]
    } else if is_tv {
        vec![5000, 5040]
    } else if lower.contains("4k") {
        vec![2000, 2045]
    } else if lower.contains("movie")
        || lower.contains("filme")
        || lower.contains("blu-ray")
        || lower.contains("dvd")
    {
        vec![2000, 2040]
    } else {
        vec![2000, 5000]
    }
}

fn parse_filelist_json(body: &str, idx: &IndexerConfig) -> Result<Vec<ReleaseCandidate>> {
    let trimmed = body.trim();
    if trimmed.starts_with('{') {
        if let Ok(err) = serde_json::from_str::<FileListErrorResponse>(trimmed) {
            bail!("FileList API error: {}", err.error);
        }
    }
    let rows: Vec<FileListTorrent> = serde_json::from_str(trimmed)
        .map_err(|e| anyhow!("failed to parse FileList JSON response: {e}"))?;
    let site_root = filelist_site_root(&idx.base_url);
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let title = row.name.trim().to_string();
        if title.is_empty() || row.download_link.trim().is_empty() {
            continue;
        }
        let parsed = parse_release_title(&title);
        out.push(ReleaseCandidate {
            guid: format!("filelist-{}", row.id),
            indexer_id: idx.id.clone(),
            indexer_name: idx.name.clone(),
            title,
            size_bytes: row.size,
            seeders: row.seeders,
            leechers: row.leechers,
            download_url: row.download_link.replace("&amp;", "&"),
            torrent_bytes_b64: None,
            initial_peers: vec![],
            info_url: Some(format!("{site_root}/details.php?id={}", row.id)),
            publish_date: if row.upload_date.is_empty() {
                Utc::now().to_rfc3339()
            } else {
                row.upload_date
            },
            categories: map_filelist_category(&row.category),
            parsed,
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_fl_indexer() -> IndexerConfig {
        IndexerConfig {
            id: "fl-test".into(),
            name: "FileList".into(),
            protocol: IndexerProtocol::FileList,
            base_url: "https://filelist.io".into(),
            username: Some("demo_user".into()),
            api_key: Some("deadbeefpasskey".into()),
            categories: vec![2000, 5000],
            priority: 10,
            enabled: true,
            supports_rss: true,
            supports_search: true,
            last_latency_ms: None,
            last_status: "healthy".into(),
        }
    }

    #[test]
    fn parses_filelist_search_json() {
        let idx = sample_fl_indexer();
        let json = r#"[
            {
                "id": 912345,
                "name": "Dune.Part.Two.2024.2160p.UHD.BluRay.REMUX.DV.HDR10.HEVC-PlayBD",
                "download_link": "https://filelist.io/download.php?id=912345&passkey=deadbeefpasskey",
                "size": 68719476736,
                "seeders": 412,
                "leechers": 18,
                "upload_date": "2024-05-14 20:15:00",
                "category": "Filme 4K"
            }
        ]"#;
        let items = parse_filelist_json(json, &idx).unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].guid, "filelist-912345");
        assert_eq!(items[0].seeders, 412);
        assert_eq!(items[0].size_bytes, 68719476736);
        assert_eq!(items[0].info_url.as_deref(), Some("https://filelist.io/details.php?id=912345"));
        assert_eq!(items[0].parsed.year, Some(2024));
        assert_eq!(items[0].categories, vec![2000, 2045]);
    }

    #[test]
    fn surfaces_filelist_error_json() {
        let idx = sample_fl_indexer();
        let err_json = r#"{"error":"Invalid passkey/username!"}"#;
        let err = parse_filelist_json(err_json, &idx).unwrap_err();
        assert!(err.to_string().contains("Invalid passkey/username!"));
    }
}

