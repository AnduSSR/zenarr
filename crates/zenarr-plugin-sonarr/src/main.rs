//! `zenarr-plugin-sonarr` — Out-of-process TV Series, Episode Calendar & ZFS Hardlinker.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use chrono::Utc;
use clap::Parser;
use parking_lot::Mutex;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::json;
use uuid::Uuid;

use zenarr_sdk::{
    AddSeriesRequest, EpisodeImportedEvent, EpisodeItem, EpisodeSeedInput, EpisodesFilter,
    GrabReleaseRequest, IdPayload, IndexerSearchRequest, MediaReference, MediaRequest,
    PluginIdentity, ReleaseCandidate, ScoredRelease, SeriesItem, TorrentAddRequest,
    TorrentCompletedEvent, TorrentStatus, TvReleaseQuery, ZenohEventEnvelope,
    atomic_hardlink_or_copy, decode_optional_payload, decode_query_payload, find_profile,
    format_episode_destination, init_tracing, keys, open_plugin_session, open_sqlite_wal,
    parse_release_title, pick_primary_media_file, publish_event, register_plugin_runtime,
    reply_result, score_release, zenoh_query,
};

#[derive(Debug, Parser)]
struct Args {
    #[arg(long, env = "ZENARR_ENDPOINT", default_value = "unixsock-stream//tmp/zenarr/zenoh.sock")]
    endpoint: String,
    #[arg(long, env = "ZENARR_CONFIG_DIR", default_value = "/tmp/zenarr/config")]
    config_dir: PathBuf,
    #[arg(long, env = "ZENARR_DATA_DIR", default_value = "/tmp/zenarr/data")]
    data_dir: PathBuf,
}

struct SonarrState {
    db: Mutex<Connection>,
    tv_root: PathBuf,
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing("zenarr-plugin-sonarr");
    let args = Args::parse();

    let tv_root = args.data_dir.join("media/tv");
    std::fs::create_dir_all(&tv_root)?;

    let db_path = args.config_dir.join("db/sonarr.db");
    let conn = open_sqlite_wal(&db_path)?;
    init_db(&conn)?;

    let session = open_plugin_session(&args.endpoint).await?;
    let _guards = register_plugin_runtime(
        &session,
        &args.endpoint,
        &db_path,
        PluginIdentity {
            id: "sonarr".to_string(),
            name: "ZenArr TV Series Manager".to_string(),
            role: "tv_manager".to_string(),
            replaces: "Sonarr".to_string(),
            capabilities: vec![
                "sxxexx-episode-engine".to_string(),
                "air-date-calendar".to_string(),
                "zfs-atomic-hardlink".to_string(),
                "reactive-request-subscriber".to_string(),
            ],
        },
    )
    .await?;

    let state = Arc::new(SonarrState {
        db: Mutex::new(conn),
        tv_root,
    });

    // 1. zenarr/tv/series
    let st_ser = Arc::clone(&state);
    let _q_ser = session
        .declare_queryable(keys::tv::SERIES)
        .callback(move |query| {
            let st = Arc::clone(&st_ser);
            tokio::spawn(async move {
                reply_result(&query, keys::tv::SERIES, st.list_series()).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 2. zenarr/tv/add
    let st_add = Arc::clone(&state);
    let sess_add = session.clone();
    let _q_add = session
        .declare_queryable(keys::tv::ADD)
        .callback(move |query| {
            let st = Arc::clone(&st_add);
            let z = sess_add.clone();
            tokio::spawn(async move {
                let res = async {
                    let req: AddSeriesRequest = decode_query_payload(&query)?;
                    st.add_series(&z, req).await
                }
                .await;
                reply_result(&query, keys::tv::ADD, res).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 3. zenarr/tv/delete
    let st_del = Arc::clone(&state);
    let _q_del = session
        .declare_queryable(keys::tv::DELETE)
        .callback(move |query| {
            let st = Arc::clone(&st_del);
            tokio::spawn(async move {
                let res = async {
                    let p: IdPayload = decode_query_payload(&query)?;
                    st.delete_series(&p.id)
                }
                .await;
                reply_result(&query, keys::tv::DELETE, res).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 4. zenarr/tv/episodes
    let st_ep = Arc::clone(&state);
    let _q_ep = session
        .declare_queryable(keys::tv::EPISODES)
        .callback(move |query| {
            let st = Arc::clone(&st_ep);
            tokio::spawn(async move {
                let res = async {
                    let f: EpisodesFilter = decode_optional_payload(&query)?;
                    st.list_episodes(f)
                }
                .await;
                reply_result(&query, keys::tv::EPISODES, res).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 5. zenarr/tv/releases
    let st_rel = Arc::clone(&state);
    let sess_rel = session.clone();
    let _q_rel = session
        .declare_queryable(keys::tv::RELEASES)
        .callback(move |query| {
            let st = Arc::clone(&st_rel);
            let z = sess_rel.clone();
            tokio::spawn(async move {
                let res = async {
                    let q: TvReleaseQuery = decode_query_payload(&query)?;
                    st.search_releases(&z, q).await
                }
                .await;
                reply_result(&query, keys::tv::RELEASES, res).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 6. zenarr/tv/grab
    let st_grab = Arc::clone(&state);
    let sess_grab = session.clone();
    let _q_grab = session
        .declare_queryable(keys::tv::GRAB)
        .callback(move |query| {
            let st = Arc::clone(&st_grab);
            let z = sess_grab.clone();
            tokio::spawn(async move {
                let res = async {
                    let req: GrabReleaseRequest = decode_query_payload(&query)?;
                    st.grab_release(&z, req).await
                }
                .await;
                reply_result(&query, keys::tv::GRAB, res).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // Subscribe A: zenarr/events/requests/approved (Seerr -> Sonarr choreography)
    let st_req = Arc::clone(&state);
    let sess_req = session.clone();
    tokio::spawn(async move {
        let Ok(sub) = sess_req
            .declare_subscriber(keys::requests::EVENT_APPROVED)
            .await
        else {
            return;
        };
        while let Ok(sample) = sub.recv_async().await {
            let raw = sample.payload().to_bytes();
            if let Ok(env) = serde_json::from_slice::<ZenohEventEnvelope<MediaRequest>>(&raw) {
                if env.data.media_type == "tv" {
                    let add = AddSeriesRequest {
                        tvdb_id: env.data.external_id,
                        title: env.data.title,
                        year: env.data.year,
                        overview: env.data.overview,
                        poster_url: env.data.poster_url,
                        network: Some("Open Studio".to_string()),
                        quality_profile_id: Some(env.data.quality_profile_id),
                        monitored: true,
                        search_on_add: true,
                        episodes: env.data.default_episodes,
                        request_id: Some(env.data.id),
                    };
                    if let Err(err) = st_req.add_series(&sess_req, add).await {
                        tracing::warn!(error = %err, "failed handling approved TV series request");
                    }
                }
            }
        }
    });

    // Subscribe B: zenarr/events/indexer/rss_release
    let st_rss = Arc::clone(&state);
    let sess_rss = session.clone();
    tokio::spawn(async move {
        let Ok(sub) = sess_rss
            .declare_subscriber(keys::indexer::EVENT_RSS_RELEASE)
            .await
        else {
            return;
        };
        while let Ok(sample) = sub.recv_async().await {
            let raw = sample.payload().to_bytes();
            if let Ok(env) = serde_json::from_slice::<ZenohEventEnvelope<ReleaseCandidate>>(&raw) {
                let _ = st_rss.try_match_rss(&sess_rss, env.data).await;
            }
        }
    });

    // Subscribe C: zenarr/events/torrent/completed -> Atomic ZFS Hardlink Import
    let st_done = Arc::clone(&state);
    let sess_done = session.clone();
    tokio::spawn(async move {
        let Ok(sub) = sess_done
            .declare_subscriber(keys::torrent::EVENT_COMPLETED)
            .await
        else {
            return;
        };
        while let Ok(sample) = sub.recv_async().await {
            let raw = sample.payload().to_bytes();
            if let Ok(env) =
                serde_json::from_slice::<ZenohEventEnvelope<TorrentCompletedEvent>>(&raw)
            {
                if env.data.category == "tv" {
                    if let Err(err) = st_done.import_completed_episode(&sess_done, env.data).await {
                        tracing::error!(error = %err, "failed importing completed TV episode");
                    }
                }
            }
        }
    });

    tracing::info!("zenarr-plugin-sonarr ready on Zenoh bus");
    tokio::signal::ctrl_c().await?;
    Ok(())
}

fn init_db(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS series (
            id TEXT PRIMARY KEY,
            tvdb_id INTEGER,
            title TEXT NOT NULL,
            year INTEGER NOT NULL,
            overview TEXT NOT NULL,
            poster_url TEXT,
            network TEXT,
            quality_profile_id TEXT NOT NULL,
            monitored INTEGER NOT NULL DEFAULT 1,
            status TEXT NOT NULL DEFAULT 'continuing',
            request_id TEXT,
            added_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS episodes (
            id TEXT PRIMARY KEY,
            series_id TEXT NOT NULL REFERENCES series(id) ON DELETE CASCADE,
            season_number INTEGER NOT NULL,
            episode_number INTEGER NOT NULL,
            title TEXT NOT NULL,
            air_date TEXT,
            monitored INTEGER NOT NULL DEFAULT 1,
            status TEXT NOT NULL DEFAULT 'missing',
            active_info_hash TEXT,
            file_path TEXT,
            quality_badge TEXT,
            is_hardlink INTEGER,
            inode INTEGER
        );",
    )?;
    Ok(())
}

impl SonarrState {
    fn list_series(&self) -> Result<Vec<SeriesItem>> {
        let db = self.db.lock();
        let mut stmt = db.prepare(
            "SELECT s.id, s.tvdb_id, s.title, s.year, s.overview, s.poster_url, s.network,
                    s.quality_profile_id, s.monitored, s.status, s.added_at,
                    (SELECT COUNT(*) FROM episodes e WHERE e.series_id = s.id) AS ep_cnt,
                    (SELECT COUNT(*) FROM episodes e WHERE e.series_id = s.id AND e.status = 'downloaded') AS dl_cnt
             FROM series s ORDER BY s.added_at DESC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(SeriesItem {
                id: r.get(0)?,
                tvdb_id: r.get(1)?,
                title: r.get(2)?,
                year: r.get::<_, i64>(3)? as u16,
                overview: r.get(4)?,
                poster_url: r.get(5)?,
                network: r.get(6)?,
                quality_profile_id: r.get(7)?,
                monitored: r.get::<_, i64>(8)? != 0,
                status: r.get(9)?,
                added_at: r.get(10)?,
                episode_count: r.get::<_, i64>(11)? as usize,
                downloaded_count: r.get::<_, i64>(12)? as usize,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    fn get_series(&self, id: &str) -> Result<(SeriesItem, Option<String>)> {
        let list = self.list_series()?;
        let item = list
            .into_iter()
            .find(|s| s.id == id)
            .ok_or_else(|| anyhow!("series '{id}' not found"))?;
        let req_id: Option<String> = {
            let db = self.db.lock();
            db.query_row(
                "SELECT request_id FROM series WHERE id = ?1",
                params![id],
                |r| r.get(0),
            )
            .optional()?
            .flatten()
        };
        Ok((item, req_id))
    }

    fn list_episodes(&self, filter: EpisodesFilter) -> Result<Vec<EpisodeItem>> {
        let db = self.db.lock();
        let mut stmt = db.prepare(
            "SELECT e.id, e.series_id, s.title, e.season_number, e.episode_number, e.title,
                    e.air_date, e.monitored, e.status, e.active_info_hash, e.file_path,
                    e.quality_badge, e.is_hardlink, e.inode
             FROM episodes e
             JOIN series s ON s.id = e.series_id
             ORDER BY s.title ASC, e.season_number ASC, e.episode_number ASC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(EpisodeItem {
                id: r.get(0)?,
                series_id: r.get(1)?,
                series_title: r.get(2)?,
                season_number: r.get::<_, i64>(3)? as u32,
                episode_number: r.get::<_, i64>(4)? as u32,
                title: r.get(5)?,
                air_date: r.get(6)?,
                monitored: r.get::<_, i64>(7)? != 0,
                status: r.get(8)?,
                active_info_hash: r.get(9)?,
                file_path: r.get(10)?,
                quality_badge: r.get(11)?,
                is_hardlink: r.get::<_, Option<i64>>(12)?.map(|v| v != 0),
                inode: r.get::<_, Option<i64>>(13)?.map(|v| v as u64),
            })
        })?;

        let mut out = Vec::new();
        for row in rows {
            let ep = row?;
            if let Some(ref sid) = filter.series_id {
                if &ep.series_id != sid {
                    continue;
                }
            }
            if filter.missing_only && ep.status == "downloaded" {
                continue;
            }
            out.push(ep);
        }
        Ok(out)
    }

    async fn add_series(
        &self,
        session: &zenoh::Session,
        req: AddSeriesRequest,
    ) -> Result<SeriesItem> {
        let existing_id: Option<String> = {
            let db = self.db.lock();
            db.query_row(
                "SELECT id FROM series WHERE lower(title) = lower(?1)",
                params![req.title],
                |r| r.get(0),
            )
            .optional()?
        };

        let series_id = if let Some(id) = existing_id {
            if let Some(ref req_id) = req.request_id {
                let db = self.db.lock();
                db.execute(
                    "UPDATE series SET request_id = ?2 WHERE id = ?1",
                    params![id, req_id],
                )?;
            }
            id
        } else {
            let id = format!("tv-{}", &Uuid::new_v4().to_string()[..8]);
            let profile_id = req
                .quality_profile_id
                .unwrap_or_else(|| "any".to_string());
            let now = Utc::now().to_rfc3339();
            let episodes = if req.episodes.is_empty() {
                vec![
                    EpisodeSeedInput {
                        season_number: 1,
                        episode_number: 1,
                        title: "Episode 1".to_string(),
                        air_date: Some("2026-01-15".to_string()),
                    },
                    EpisodeSeedInput {
                        season_number: 1,
                        episode_number: 2,
                        title: "Episode 2".to_string(),
                        air_date: Some("2026-01-22".to_string()),
                    },
                ]
            } else {
                req.episodes
            };

            let db = self.db.lock();
            db.execute(
                "INSERT INTO series (id, tvdb_id, title, year, overview, poster_url, network, quality_profile_id, monitored, status, request_id, added_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 'continuing', ?10, ?11)",
                params![
                    id,
                    req.tvdb_id,
                    req.title,
                    req.year as i64,
                    req.overview,
                    req.poster_url,
                    req.network,
                    profile_id,
                    req.monitored as i64,
                    req.request_id,
                    now
                ],
            )?;

            for ep in episodes {
                let ep_id = format!("ep-{}", &Uuid::new_v4().to_string()[..8]);
                db.execute(
                    "INSERT INTO episodes (id, series_id, season_number, episode_number, title, air_date, monitored, status)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1, 'missing')",
                    params![
                        ep_id,
                        id,
                        ep.season_number as i64,
                        ep.episode_number as i64,
                        ep.title,
                        ep.air_date
                    ],
                )?;
            }
            id
        };

        if req.search_on_add {
            let eps = self.list_episodes(EpisodesFilter {
                series_id: Some(series_id.clone()),
                missing_only: true,
            })?;
            let (series_meta, request_id) = self.get_series(&series_id)?;
            for ep in eps {
                if !ep.monitored {
                    continue;
                }
                let code = format!("S{:02}E{:02}", ep.season_number, ep.episode_number);
                match self
                    .search_releases(
                        session,
                        TvReleaseQuery {
                            series_id: series_id.clone(),
                            episode_id: Some(ep.id.clone()),
                        },
                    )
                    .await
                {
                    Ok(scored) => {
                        let total = scored.len();
                        if let Some(best) = scored.into_iter().find(|s| s.approved) {
                            let cand_title = best.candidate.title.clone();
                            if let Err(err) = self
                                .grab_release(
                                    session,
                                    GrabReleaseRequest {
                                        media_id: series_id.clone(),
                                        episode_id: Some(ep.id),
                                        candidate: best.candidate,
                                        request_id: request_id.clone(),
                                    },
                                )
                                .await
                            {
                                tracing::warn!(series = %series_meta.title, code = %code, release = %cand_title, error = %err, "TV auto-grab failed");
                                let _ = publish_event(
                                    session,
                                    "zenarr/events/tv/grab_failed",
                                    "sonarr",
                                    format!("Auto-grab failed for '{} {}' ({}): {err:#}", series_meta.title, code, cand_title),
                                    &json!({ "series_id": series_id, "code": code, "release": cand_title, "error": format!("{err:#}") }),
                                )
                                .await;
                            }
                        } else {
                            let _ = publish_event(
                                session,
                                "zenarr/events/tv/no_match",
                                "sonarr",
                                format!(
                                    "No release matched '{}' {} ({} candidates checked)",
                                    series_meta.title, code, total
                                ),
                                &json!({ "series_id": series_id, "code": code, "candidates": total }),
                            )
                            .await;
                        }
                    }
                    Err(err) => {
                        tracing::warn!(series = %series_meta.title, code = %code, error = %err, "TV indexer search failed");
                        let _ = publish_event(
                            session,
                            "zenarr/events/tv/search_failed",
                            "sonarr",
                            format!("Indexer search failed for '{}' {}: {err:#}", series_meta.title, code),
                            &json!({ "series_id": series_id, "code": code, "error": format!("{err:#}") }),
                        )
                        .await;
                    }
                }
            }
        }

        let (series, _) = self.get_series(&series_id)?;
        Ok(series)
    }

    fn delete_series(&self, id: &str) -> Result<serde_json::Value> {
        let db = self.db.lock();
        db.execute("DELETE FROM series WHERE id = ?1", params![id])?;
        Ok(json!({ "deleted": id }))
    }

    async fn search_releases(
        &self,
        session: &zenoh::Session,
        q: TvReleaseQuery,
    ) -> Result<Vec<ScoredRelease>> {
        let (series, _) = self.get_series(&q.series_id)?;
        let profile = find_profile(&series.quality_profile_id);

        let (season, episode) = if let Some(ref ep_id) = q.episode_id {
            let eps = self.list_episodes(EpisodesFilter {
                series_id: Some(series.id.clone()),
                missing_only: false,
            })?;
            eps.into_iter()
                .find(|e| &e.id == ep_id)
                .map(|e| (Some(e.season_number), Some(e.episode_number)))
                .unwrap_or((None, None))
        } else {
            (None, None)
        };

        let candidates: Vec<ReleaseCandidate> = zenoh_query(
            session,
            keys::indexer::SEARCH,
            Some(&IndexerSearchRequest {
                query: series.title.clone(),
                media_type: Some("tv".to_string()),
                tvdb_id: series.tvdb_id,
                season,
                episode,
                ..Default::default()
            }),
            Duration::from_secs(15),
        )
        .await?;

        let mut scored: Vec<ScoredRelease> = candidates
            .iter()
            .map(|c| {
                let mut sr = score_release(c, &profile);
                if let (Some(req_s), Some(cand_s)) = (season, c.parsed.season) {
                    if cand_s != req_s {
                        sr.approved = false;
                        sr.rejections
                            .push(format!("Season S{cand_s:02} != requested S{req_s:02}"));
                    }
                }
                if let (Some(req_e), Some(cand_e)) = (episode, c.parsed.episode) {
                    if !c.parsed.is_season_pack && cand_e != req_e {
                        sr.approved = false;
                        sr.rejections
                            .push(format!("Episode E{cand_e:02} != requested E{req_e:02}"));
                    }
                }
                sr
            })
            .collect();
        scored.sort_by(|a, b| {
            b.approved
                .cmp(&a.approved)
                .then_with(|| b.score.cmp(&a.score))
        });
        Ok(scored)
    }

    async fn grab_release(
        &self,
        session: &zenoh::Session,
        req: GrabReleaseRequest,
    ) -> Result<TorrentStatus> {
        let (series, stored_req_id) = self.get_series(&req.media_id)?;
        let request_id = req.request_id.or(stored_req_id);

        let target_ep = if let Some(ref ep_id) = req.episode_id {
            self.list_episodes(EpisodesFilter {
                series_id: Some(series.id.clone()),
                missing_only: false,
            })?
            .into_iter()
            .find(|e| &e.id == ep_id)
        } else {
            None
        };

        let season = target_ep
            .as_ref()
            .map(|e| e.season_number)
            .or(req.candidate.parsed.season);
        let episode = target_ep
            .as_ref()
            .map(|e| e.episode_number)
            .or(req.candidate.parsed.episode);

        let add_req = TorrentAddRequest {
            name_hint: Some(req.candidate.title.clone()),
            magnet_or_url: if req.candidate.torrent_bytes_b64.is_none() {
                Some(req.candidate.download_url.clone())
            } else {
                None
            },
            torrent_bytes_b64: req.candidate.torrent_bytes_b64.clone(),
            initial_peers: req.candidate.initial_peers.clone(),
            category: "tv".to_string(),
            paused: false,
            media_ref: Some(MediaReference {
                media_type: "tv".to_string(),
                media_id: series.id.clone(),
                title: series.title.clone(),
                year: Some(series.year),
                season,
                episode,
                quality_badge: req.candidate.parsed.quality_badge.clone(),
                request_id,
            }),
        };

        let status: TorrentStatus = zenoh_query(
            session,
            keys::torrent::ADD,
            Some(&add_req),
            Duration::from_secs(25),
        )
        .await?;

        if let Some(ep) = target_ep {
            let db = self.db.lock();
            db.execute(
                "UPDATE episodes SET status = 'downloading', active_info_hash = ?2, quality_badge = ?3 WHERE id = ?1",
                params![
                    ep.id,
                    status.info_hash,
                    req.candidate.parsed.quality_badge
                ],
            )?;
        }

        Ok(status)
    }

    async fn try_match_rss(
        &self,
        session: &zenoh::Session,
        candidate: ReleaseCandidate,
    ) -> Result<()> {
        let (Some(s_num), Some(e_num)) = (candidate.parsed.season, candidate.parsed.episode) else {
            return Ok(());
        };
        let cand_clean = candidate.parsed.clean_title.to_ascii_lowercase();

        for ser in self.list_series()? {
            if !ser.monitored || ser.title.to_ascii_lowercase() != cand_clean {
                continue;
            }
            let eps = self.list_episodes(EpisodesFilter {
                series_id: Some(ser.id.clone()),
                missing_only: true,
            })?;
            if let Some(ep) = eps
                .into_iter()
                .find(|e| e.monitored && e.season_number == s_num && e.episode_number == e_num)
            {
                let profile = find_profile(&ser.quality_profile_id);
                if score_release(&candidate, &profile).approved {
                    let (_, request_id) = self.get_series(&ser.id)?;
                    let _ = self
                        .grab_release(
                            session,
                            GrabReleaseRequest {
                                media_id: ser.id,
                                episode_id: Some(ep.id),
                                candidate,
                                request_id,
                            },
                        )
                        .await;
                    break;
                }
            }
        }
        Ok(())
    }

    async fn import_completed_episode(
        &self,
        session: &zenoh::Session,
        evt: TorrentCompletedEvent,
    ) -> Result<()> {
        let parsed = parse_release_title(&evt.name);
        let ep_row: Option<(String, String, u32, u32, String)> = {
            let db = self.db.lock();
            if let Some(ref mref) = evt.media_ref {
                if let (Some(sn), Some(en)) = (mref.season, mref.episode) {
                    db.query_row(
                        "SELECT id, series_id, season_number, episode_number, title
                         FROM episodes WHERE series_id = ?1 AND season_number = ?2 AND episode_number = ?3",
                        params![mref.media_id, sn as i64, en as i64],
                        |r| {
                            Ok((
                                r.get(0)?,
                                r.get(1)?,
                                r.get::<_, i64>(2)? as u32,
                                r.get::<_, i64>(3)? as u32,
                                r.get(4)?,
                            ))
                        },
                    )
                    .optional()?
                } else {
                    None
                }
            } else {
                db.query_row(
                    "SELECT id, series_id, season_number, episode_number, title
                     FROM episodes WHERE active_info_hash = ?1",
                    params![evt.info_hash],
                    |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get::<_, i64>(2)? as u32,
                            r.get::<_, i64>(3)? as u32,
                            r.get(4)?,
                        ))
                    },
                )
                .optional()?
            }
        };

        let Some((ep_id, series_id, season_num, ep_num, ep_title)) = ep_row else {
            return Ok(());
        };

        let (series, stored_req_id) = self.get_series(&series_id)?;
        let src_file = pick_primary_media_file(Path::new(&evt.content_path))
            .context("locating completed episode file")?;
        let badge = evt
            .media_ref
            .as_ref()
            .map(|m| m.quality_badge.clone())
            .unwrap_or(parsed.quality_badge);

        let dst = format_episode_destination(
            &self.tv_root,
            &series.title,
            series.year,
            season_num,
            ep_num,
            &ep_title,
            &badge,
            &src_file,
        );
        let outcome = atomic_hardlink_or_copy(&src_file, &dst)?;

        {
            let db = self.db.lock();
            db.execute(
                "UPDATE episodes
                 SET status = 'downloaded',
                     file_path = ?2,
                     quality_badge = ?3,
                     is_hardlink = ?4,
                     inode = ?5
                 WHERE id = ?1",
                params![
                    ep_id,
                    outcome.destination.to_string_lossy().as_ref(),
                    badge,
                    outcome.is_hardlink as i64,
                    outcome.inode as i64
                ],
            )?;
        }

        let request_id = evt
            .media_ref
            .and_then(|m| m.request_id)
            .or(stored_req_id);

        let imported = EpisodeImportedEvent {
            series_id: series.id,
            series_title: series.title.clone(),
            episode_id: ep_id,
            season_number: season_num,
            episode_number: ep_num,
            destination_path: outcome.destination.to_string_lossy().into_owned(),
            quality_badge: badge,
            is_hardlink: outcome.is_hardlink,
            inode: outcome.inode,
            size_bytes: outcome.size_bytes,
            request_id,
        };

        publish_event(
            session,
            keys::tv::EVENT_IMPORTED,
            "sonarr",
            format!(
                "Imported '{} S{:02}E{:02}' via {} (inode #{})",
                series.title,
                season_num,
                ep_num,
                if outcome.is_hardlink {
                    "ZFS Atomic Hardlink"
                } else {
                    "File Copy"
                },
                outcome.inode
            ),
            &imported,
        )
        .await?;

        Ok(())
    }
}
