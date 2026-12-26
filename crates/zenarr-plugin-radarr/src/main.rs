//! `zenarr-plugin-radarr` — Out-of-process Movie Library, Quality Scorer & ZFS Hardlinker.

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
    AddMovieRequest, GrabReleaseRequest, IdPayload, IndexerSearchRequest, MediaReference,
    MediaRequest, MovieImportedEvent, MovieItem, PluginIdentity, ReleaseCandidate, ScoredRelease,
    TorrentAddRequest, TorrentCompletedEvent, TorrentStatus, ZenohEventEnvelope,
    atomic_hardlink_or_copy, decode_query_payload, default_quality_profiles, find_profile,
    format_movie_destination, init_tracing, keys, open_plugin_session, open_sqlite_wal,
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

struct RadarrState {
    db: Mutex<Connection>,
    movies_root: PathBuf,
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing("zenarr-plugin-radarr");
    let args = Args::parse();

    let movies_root = args.data_dir.join("media/movies");
    std::fs::create_dir_all(&movies_root)?;

    let db_path = args.config_dir.join("db/radarr.db");
    let conn = open_sqlite_wal(&db_path)?;
    init_db(&conn)?;

    let session = open_plugin_session(&args.endpoint).await?;
    let _guards = register_plugin_runtime(
        &session,
        &args.endpoint,
        &db_path,
        PluginIdentity {
            id: "radarr".to_string(),
            name: "ZenArr Movie Manager".to_string(),
            role: "movie_manager".to_string(),
            replaces: "Radarr".to_string(),
            capabilities: vec![
                "quality-profiles".to_string(),
                "custom-format-scorer".to_string(),
                "zfs-atomic-hardlink".to_string(),
                "reactive-request-subscriber".to_string(),
            ],
        },
    )
    .await?;

    let state = Arc::new(RadarrState {
        db: Mutex::new(conn),
        movies_root,
    });

    // 1. zenarr/movies/list
    let st_list = Arc::clone(&state);
    let _q_list = session
        .declare_queryable(keys::movies::LIST)
        .callback(move |query| {
            let st = Arc::clone(&st_list);
            tokio::spawn(async move {
                reply_result(&query, keys::movies::LIST, st.list_movies()).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 2. zenarr/movies/profiles
    let _q_prof = session
        .declare_queryable(keys::movies::PROFILES)
        .callback(move |query| {
            tokio::spawn(async move {
                reply_result(
                    &query,
                    keys::movies::PROFILES,
                    Ok(default_quality_profiles()),
                )
                .await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 3. zenarr/movies/add
    let st_add = Arc::clone(&state);
    let sess_add = session.clone();
    let _q_add = session
        .declare_queryable(keys::movies::ADD)
        .callback(move |query| {
            let st = Arc::clone(&st_add);
            let z = sess_add.clone();
            tokio::spawn(async move {
                let res = async {
                    let req: AddMovieRequest = decode_query_payload(&query)?;
                    st.add_movie(&z, req).await
                }
                .await;
                reply_result(&query, keys::movies::ADD, res).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 4. zenarr/movies/delete
    let st_del = Arc::clone(&state);
    let _q_del = session
        .declare_queryable(keys::movies::DELETE)
        .callback(move |query| {
            let st = Arc::clone(&st_del);
            tokio::spawn(async move {
                let res = async {
                    let p: IdPayload = decode_query_payload(&query)?;
                    st.delete_movie(&p.id)
                }
                .await;
                reply_result(&query, keys::movies::DELETE, res).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 5. zenarr/movies/releases
    let st_rel = Arc::clone(&state);
    let sess_rel = session.clone();
    let _q_rel = session
        .declare_queryable(keys::movies::RELEASES)
        .callback(move |query| {
            let st = Arc::clone(&st_rel);
            let z = sess_rel.clone();
            tokio::spawn(async move {
                let res = async {
                    let p: IdPayload = decode_query_payload(&query)?;
                    st.search_releases_for_movie(&z, &p.id).await
                }
                .await;
                reply_result(&query, keys::movies::RELEASES, res).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // 6. zenarr/movies/grab
    let st_grab = Arc::clone(&state);
    let sess_grab = session.clone();
    let _q_grab = session
        .declare_queryable(keys::movies::GRAB)
        .callback(move |query| {
            let st = Arc::clone(&st_grab);
            let z = sess_grab.clone();
            tokio::spawn(async move {
                let res = async {
                    let req: GrabReleaseRequest = decode_query_payload(&query)?;
                    st.grab_release(&z, req).await
                }
                .await;
                reply_result(&query, keys::movies::GRAB, res).await;
            });
        })
        .await
        .map_err(|e| anyhow!("{e}"))?;

    // Subscribe A: zenarr/events/requests/approved (Seerr -> Radarr choreography)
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
                if env.data.media_type == "movie" {
                    let add = AddMovieRequest {
                        tmdb_id: env.data.external_id,
                        title: env.data.title,
                        year: env.data.year,
                        overview: env.data.overview,
                        poster_url: env.data.poster_url,
                        quality_profile_id: Some(env.data.quality_profile_id),
                        monitored: true,
                        search_on_add: true,
                        request_id: Some(env.data.id),
                    };
                    if let Err(err) = st_req.add_movie(&sess_req, add).await {
                        tracing::warn!(error = %err, "failed handling approved movie request");
                    }
                }
            }
        }
    });

    // Subscribe B: zenarr/events/indexer/rss_release (Prowlarr RSS -> Wanted Movies)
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

    // Subscribe C: zenarr/events/torrent/completed (qBittorrent -> Atomic ZFS Hardlink Import)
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
                if env.data.category == "movies" {
                    if let Err(err) = st_done.import_completed_movie(&sess_done, env.data).await {
                        tracing::error!(error = %err, "failed importing completed movie");
                    }
                }
            }
        }
    });

    tracing::info!("zenarr-plugin-radarr ready on Zenoh bus");
    tokio::signal::ctrl_c().await?;
    Ok(())
}

fn init_db(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS movies (
            id TEXT PRIMARY KEY,
            tmdb_id INTEGER,
            title TEXT NOT NULL,
            year INTEGER NOT NULL,
            overview TEXT NOT NULL,
            poster_url TEXT,
            quality_profile_id TEXT NOT NULL,
            monitored INTEGER NOT NULL DEFAULT 1,
            status TEXT NOT NULL DEFAULT 'missing',
            active_info_hash TEXT,
            file_path TEXT,
            file_size_bytes INTEGER,
            quality_badge TEXT,
            is_hardlink INTEGER,
            inode INTEGER,
            request_id TEXT,
            added_at TEXT NOT NULL
        );",
    )?;
    Ok(())
}

impl RadarrState {
    fn list_movies(&self) -> Result<Vec<MovieItem>> {
        let db = self.db.lock();
        let mut stmt = db.prepare(
            "SELECT id, tmdb_id, title, year, overview, poster_url, quality_profile_id, monitored,
                    status, active_info_hash, file_path, file_size_bytes, quality_badge, is_hardlink, inode, added_at
             FROM movies ORDER BY added_at DESC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(MovieItem {
                id: r.get(0)?,
                tmdb_id: r.get(1)?,
                title: r.get(2)?,
                year: r.get::<_, i64>(3)? as u16,
                overview: r.get(4)?,
                poster_url: r.get(5)?,
                quality_profile_id: r.get(6)?,
                monitored: r.get::<_, i64>(7)? != 0,
                status: r.get(8)?,
                active_info_hash: r.get(9)?,
                file_path: r.get(10)?,
                file_size_bytes: r.get::<_, Option<i64>>(11)?.map(|v| v as u64),
                quality_badge: r.get(12)?,
                is_hardlink: r.get::<_, Option<i64>>(13)?.map(|v| v != 0),
                inode: r.get::<_, Option<i64>>(14)?.map(|v| v as u64),
                added_at: r.get(15)?,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    fn get_movie(&self, id: &str) -> Result<(MovieItem, Option<String>)> {
        let db = self.db.lock();
        db.query_row(
            "SELECT id, tmdb_id, title, year, overview, poster_url, quality_profile_id, monitored,
                    status, active_info_hash, file_path, file_size_bytes, quality_badge, is_hardlink, inode, added_at, request_id
             FROM movies WHERE id = ?1",
            params![id],
            |r| {
                Ok((
                    MovieItem {
                        id: r.get(0)?,
                        tmdb_id: r.get(1)?,
                        title: r.get(2)?,
                        year: r.get::<_, i64>(3)? as u16,
                        overview: r.get(4)?,
                        poster_url: r.get(5)?,
                        quality_profile_id: r.get(6)?,
                        monitored: r.get::<_, i64>(7)? != 0,
                        status: r.get(8)?,
                        active_info_hash: r.get(9)?,
                        file_path: r.get(10)?,
                        file_size_bytes: r.get::<_, Option<i64>>(11)?.map(|v| v as u64),
                        quality_badge: r.get(12)?,
                        is_hardlink: r.get::<_, Option<i64>>(13)?.map(|v| v != 0),
                        inode: r.get::<_, Option<i64>>(14)?.map(|v| v as u64),
                        added_at: r.get(15)?,
                    },
                    r.get::<_, Option<String>>(16)?,
                ))
            },
        )
        .with_context(|| format!("movie '{id}' not found"))
    }

    async fn add_movie(
        &self,
        session: &zenoh::Session,
        req: AddMovieRequest,
    ) -> Result<MovieItem> {
        let existing_id: Option<String> = {
            let db = self.db.lock();
            db.query_row(
                "SELECT id FROM movies WHERE lower(title) = lower(?1) AND year = ?2",
                params![req.title, req.year as i64],
                |r| r.get(0),
            )
            .optional()?
        };

        let movie_id = if let Some(id) = existing_id {
            if let Some(ref req_id) = req.request_id {
                let db = self.db.lock();
                db.execute(
                    "UPDATE movies SET request_id = ?2 WHERE id = ?1",
                    params![id, req_id],
                )?;
            }
            id
        } else {
            let id = format!("mov-{}", &Uuid::new_v4().to_string()[..8]);
            let profile_id = req
                .quality_profile_id
                .unwrap_or_else(|| "any".to_string());
            let now = Utc::now().to_rfc3339();
            let db = self.db.lock();
            db.execute(
                "INSERT INTO movies (id, tmdb_id, title, year, overview, poster_url, quality_profile_id, monitored, status, request_id, added_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'missing', ?9, ?10)",
                params![
                    id,
                    req.tmdb_id,
                    req.title,
                    req.year as i64,
                    req.overview,
                    req.poster_url,
                    profile_id,
                    req.monitored as i64,
                    req.request_id,
                    now
                ],
            )?;
            id
        };

        if req.search_on_add {
            let (movie_meta, request_id) = self.get_movie(&movie_id)?;
            match self.search_releases_for_movie(session, &movie_id).await {
                Ok(scored) => {
                    let total = scored.len();
                    if let Some(best) = scored.into_iter().find(|s| s.approved) {
                        let cand_title = best.candidate.title.clone();
                        if let Err(err) = self
                            .grab_release(
                                session,
                                GrabReleaseRequest {
                                    media_id: movie_id.clone(),
                                    episode_id: None,
                                    candidate: best.candidate,
                                    request_id,
                                },
                            )
                            .await
                        {
                            tracing::warn!(movie = %movie_meta.title, release = %cand_title, error = %err, "auto-grab failed");
                            let _ = publish_event(
                                session,
                                "zenarr/events/movies/grab_failed",
                                "radarr",
                                format!("Auto-grab failed for '{}': {err:#}", cand_title),
                                &json!({ "movie_id": movie_id, "release": cand_title, "error": format!("{err:#}") }),
                            )
                            .await;
                        }
                    } else {
                        let _ = publish_event(
                            session,
                            "zenarr/events/movies/no_match",
                            "radarr",
                            format!(
                                "No release matched profile '{}' for '{}' ({} candidates checked)",
                                movie_meta.quality_profile_id, movie_meta.title, total
                            ),
                            &json!({ "movie_id": movie_id, "candidates": total }),
                        )
                        .await;
                    }
                }
                Err(err) => {
                    tracing::warn!(movie = %movie_meta.title, error = %err, "indexer search failed on movie add");
                    let _ = publish_event(
                        session,
                        "zenarr/events/movies/search_failed",
                        "radarr",
                        format!("Indexer search failed for '{}': {err:#}", movie_meta.title),
                        &json!({ "movie_id": movie_id, "error": format!("{err:#}") }),
                    )
                    .await;
                }
            }
        }

        let (movie, _) = self.get_movie(&movie_id)?;
        Ok(movie)
    }

    fn delete_movie(&self, id: &str) -> Result<serde_json::Value> {
        let db = self.db.lock();
        db.execute("DELETE FROM movies WHERE id = ?1", params![id])?;
        Ok(json!({ "deleted": id }))
    }

    async fn search_releases_for_movie(
        &self,
        session: &zenoh::Session,
        movie_id: &str,
    ) -> Result<Vec<ScoredRelease>> {
        let (movie, _) = self.get_movie(movie_id)?;
        let profile = find_profile(&movie.quality_profile_id);

        let candidates: Vec<ReleaseCandidate> = zenoh_query(
            session,
            keys::indexer::SEARCH,
            Some(&IndexerSearchRequest {
                query: movie.title.clone(),
                media_type: Some("movie".to_string()),
                year: Some(movie.year),
                tmdb_id: movie.tmdb_id,
                ..Default::default()
            }),
            Duration::from_secs(15),
        )
        .await?;

        let mut scored: Vec<ScoredRelease> = candidates
            .iter()
            .map(|c| score_release(c, &profile))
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
        let (movie, stored_req_id) = self.get_movie(&req.media_id)?;
        let request_id = req.request_id.or(stored_req_id);

        let add_req = TorrentAddRequest {
            name_hint: Some(req.candidate.title.clone()),
            magnet_or_url: if req.candidate.torrent_bytes_b64.is_none() {
                Some(req.candidate.download_url.clone())
            } else {
                None
            },
            torrent_bytes_b64: req.candidate.torrent_bytes_b64.clone(),
            initial_peers: req.candidate.initial_peers.clone(),
            category: "movies".to_string(),
            paused: false,
            media_ref: Some(MediaReference {
                media_type: "movie".to_string(),
                media_id: movie.id.clone(),
                title: movie.title.clone(),
                year: Some(movie.year),
                season: None,
                episode: None,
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

        {
            let db = self.db.lock();
            db.execute(
                "UPDATE movies SET status = 'downloading', active_info_hash = ?2, quality_badge = ?3 WHERE id = ?1",
                params![
                    movie.id,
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
        let wanted: Vec<MovieItem> = self
            .list_movies()?
            .into_iter()
            .filter(|m| m.monitored && m.status == "missing")
            .collect();

        let cand_clean = candidate.parsed.clean_title.to_ascii_lowercase();
        for movie in wanted {
            if movie.title.to_ascii_lowercase() == cand_clean {
                let profile = find_profile(&movie.quality_profile_id);
                let scored = score_release(&candidate, &profile);
                if scored.approved {
                    let (_, request_id) = self.get_movie(&movie.id)?;
                    let _ = self
                        .grab_release(
                            session,
                            GrabReleaseRequest {
                                media_id: movie.id,
                                episode_id: None,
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

    async fn import_completed_movie(
        &self,
        session: &zenoh::Session,
        evt: TorrentCompletedEvent,
    ) -> Result<()> {
        // Locate matching movie by MediaReference, active_info_hash, or parsed clean title
        let target_id: Option<(String, Option<String>, Option<String>)> = {
            let db = self.db.lock();
            if let Some(ref mref) = evt.media_ref {
                db.query_row(
                    "SELECT id, quality_badge, request_id FROM movies WHERE id = ?1",
                    params![mref.media_id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?
            } else {
                db.query_row(
                    "SELECT id, quality_badge, request_id FROM movies WHERE active_info_hash = ?1",
                    params![evt.info_hash],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?
            }
        };

        let Some((movie_id, stored_badge, stored_req_id)) = target_id else {
            tracing::info!(
                info_hash = %evt.info_hash,
                name = %evt.name,
                "completed movie torrent does not belong to a tracked Radarr item; skipping import"
            );
            return Ok(());
        };

        let (movie, _) = self.get_movie(&movie_id)?;
        let src_file = pick_primary_media_file(Path::new(&evt.content_path))?;
        let badge = evt
            .media_ref
            .as_ref()
            .map(|m| m.quality_badge.clone())
            .or(stored_badge)
            .unwrap_or_else(|| parse_release_title(&evt.name).quality_badge);

        let dst = format_movie_destination(
            &self.movies_root,
            &movie.title,
            movie.year,
            &badge,
            &src_file,
        );
        let outcome = atomic_hardlink_or_copy(&src_file, &dst)?;

        {
            let db = self.db.lock();
            db.execute(
                "UPDATE movies
                 SET status = 'downloaded',
                     file_path = ?2,
                     file_size_bytes = ?3,
                     quality_badge = ?4,
                     is_hardlink = ?5,
                     inode = ?6
                 WHERE id = ?1",
                params![
                    movie.id,
                    outcome.destination.to_string_lossy().as_ref(),
                    outcome.size_bytes as i64,
                    badge,
                    outcome.is_hardlink as i64,
                    outcome.inode as i64,
                ],
            )?;
        }

        let request_id = evt
            .media_ref
            .and_then(|m| m.request_id)
            .or(stored_req_id);

        let imported = MovieImportedEvent {
            movie_id: movie.id,
            title: movie.title.clone(),
            year: movie.year,
            destination_path: outcome.destination.to_string_lossy().into_owned(),
            quality_badge: badge,
            is_hardlink: outcome.is_hardlink,
            inode: outcome.inode,
            size_bytes: outcome.size_bytes,
            request_id,
        };

        publish_event(
            session,
            keys::movies::EVENT_IMPORTED,
            "radarr",
            format!(
                "Imported '{} ({})' via {} (inode #{})",
                movie.title,
                movie.year,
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
