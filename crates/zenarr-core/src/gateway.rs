//! Unified Axum HTTP + Live Zenoh WebSocket Gateway.
//!
//! `zenarr-core` holds zero domain databases: every domain endpoint translates directly
//! into a Zenoh Queryable RPC (`session.get`) to the out-of-process micro-plugins over
//! Unix Domain Sockets + POSIX Shared Memory, while WebSockets stream live Zenoh pub/sub traffic.

use std::collections::VecDeque;
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path as AxumPath, Query as AxumQuery, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use futures::{SinkExt, StreamExt};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::broadcast;
use tower_http::cors::CorsLayer;
use tower_http::services::{ServeDir, ServeFile};
use zenoh::Session;
use zenoh::sample::SampleKind;

use zenarr_sdk::{
    DiscoverQuery, EpisodesFilter, IdPayload, TvReleaseQuery, can_use_zenoh_shm, keys,
    read_proc_rss_kib, zenoh_query_json,
};

use crate::supervisor::PluginSupervisor;

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct AppState {
    pub session: Session,
    pub supervisor: Arc<PluginSupervisor>,
    pub zenoh_endpoint: String,
    pub tcp_endpoint: Option<String>,
    pub config_dir: PathBuf,
    pub data_dir: PathBuf,
    pub web_dir: PathBuf,
    pub started_at: Instant,
    pub ws_tx: broadcast::Sender<String>,
    pub event_history: Arc<Mutex<VecDeque<Value>>>,
}

#[derive(Debug, Deserialize)]
pub struct GenericZenohQueryBody {
    pub key_expr: String,
    pub payload: Option<Value>,
}

#[derive(Debug, Serialize)]
pub struct SystemOverview {
    pub version: String,
    pub uptime_secs: u64,
    pub core_pid: u32,
    pub core_rss_kib: u64,
    pub total_stack_rss_kib: u64,
    pub zenoh_unix_endpoint: String,
    pub zenoh_tcp_endpoint: Option<String>,
    pub shm_enabled: bool,
    pub same_zfs_dataset_hardlink_ready: bool,
    pub data_dir: String,
    pub config_dir: String,
    pub plugins: Vec<zenarr_sdk::SupervisedPluginStatus>,
}

pub fn spawn_zenoh_ws_bridge(state: &AppState) {
    // Bridge all `zenarr/events/**`, `zenarr/telemetry/**`, `zenarr/logs/*`, and liveliness changes
    let session = state.session.clone();
    let tx = state.ws_tx.clone();
    let history = Arc::clone(&state.event_history);

    tokio::spawn(async move {
        let Ok(sub) = session.declare_subscriber("zenarr/**").await else {
            tracing::error!("failed declaring wildcard Zenoh subscriber for WebSocket bridge");
            return;
        };
        while let Ok(sample) = sub.recv_async().await {
            let key = sample.key_expr().as_str().to_string();
            let raw = sample.payload().to_bytes();
            let parsed = serde_json::from_slice::<Value>(&raw)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&raw).into_owned()));

            let category = if key.starts_with("zenarr/events/") {
                "event"
            } else if key.starts_with("zenarr/telemetry/") {
                "telemetry"
            } else if key.starts_with("zenarr/logs/") {
                "log"
            } else {
                "bus"
            };

            let msg = json!({
                "type": category,
                "key_expr": key,
                "payload": parsed,
            });

            if category == "event" {
                let mut guard = history.lock();
                if guard.len() >= 200 {
                    guard.pop_front();
                }
                guard.push_back(msg.clone());
            }

            if let Ok(text) = serde_json::to_string(&msg) {
                let _ = tx.send(text);
            }
        }
    });

    let session_live = state.session.clone();
    let tx_live = state.ws_tx.clone();
    tokio::spawn(async move {
        if let Ok(sub) = session_live
            .liveliness()
            .declare_subscriber(keys::LIVELINESS_WILDCARD)
            .await
        {
            while let Ok(sample) = sub.recv_async().await {
                let alive = matches!(sample.kind(), SampleKind::Put);
                let msg = json!({
                    "type": "liveliness",
                    "key_expr": sample.key_expr().as_str(),
                    "alive": alive,
                });
                if let Ok(text) = serde_json::to_string(&msg) {
                    let _ = tx_live.send(text);
                }
            }
        }
    });
}

pub fn build_router(state: AppState) -> Router {
    let index_file = state.web_dir.join("index.html");
    let serve_spa = ServeDir::new(&state.web_dir).not_found_service(ServeFile::new(index_file));

    let api = Router::new()
        // Live Zenoh WebSocket stream
        .route("/ws/zenoh", get(ws_handler))
        // System & Plugin Supervisor
        .route("/v1/system/overview", get(get_system_overview))
        .route("/v1/system/logs", get(get_system_logs))
        .route("/v1/system/events", get(get_system_events))
        .route("/v1/system/plugins/{id}/{action}", post(control_plugin))
        // Raw Zenoh Queryable Inspector RPC
        .route("/v1/zenoh/query", post(post_raw_zenoh_query))
        // Seerr (Discovery & Requests)
        .route("/v1/discover", get(get_discover))
        .route("/v1/requests", get(get_requests).post(post_create_request))
        .route("/v1/requests/moderate", post(post_moderate_request))
        .route("/v1/requests/users", get(get_users).post(post_users))
        .route(
            "/v1/requests/media-server",
            get(get_media_server).post(post_media_server),
        )
        // Radarr (Movies)
        .route("/v1/movies", get(get_movies).post(post_add_movie))
        .route("/v1/movies/profiles", get(get_movie_profiles))
        .route("/v1/movies/grab", post(post_grab_movie))
        .route("/v1/movies/{id}", delete(delete_movie))
        .route("/v1/movies/{id}/releases", get(get_movie_releases))
        // Sonarr (TV Series & Episodes)
        .route("/v1/tv/series", get(get_tv_series).post(post_add_series))
        .route("/v1/tv/series/{id}", delete(delete_series))
        .route("/v1/tv/episodes", get(get_tv_episodes))
        .route("/v1/tv/releases", get(get_tv_releases))
        .route("/v1/tv/grab", post(post_grab_tv))
        // Prowlarr (Indexers)
        .route("/v1/indexers", get(get_indexers).post(post_upsert_indexer))
        .route("/v1/indexers/search", post(post_indexer_search))
        .route("/v1/indexers/rss-sync", post(post_indexer_rss_sync))
        .route("/v1/indexers/{id}", delete(delete_indexer))
        .route("/v1/indexers/{id}/test", post(post_test_indexer))
        // qBittorrent (Embedded BitTorrent Engine)
        .route("/v1/torrents", get(get_torrents).post(post_add_torrent))
        .route("/v1/torrents/action", post(post_torrent_action))
        .route("/v1/torrents/config", get(get_torrent_config));

    Router::new()
        .nest("/api", api)
        .fallback_service(serve_spa)
        .layer(CorsLayer::permissive())
        .with_state(state)
}

async fn forward_zenoh(session: &Session, key_expr: &str, payload: Option<Value>) -> Response {
    let t0 = Instant::now();
    match zenoh_query_json(session, key_expr, payload, DEFAULT_TIMEOUT).await {
        Ok(data) => (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "key_expr": key_expr,
                "latency_us": t0.elapsed().as_micros() as u64,
                "data": data
            })),
        )
            .into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({
                "ok": false,
                "key_expr": key_expr,
                "error": format!("{err:#}")
            })),
        )
            .into_response(),
    }
}

async fn ws_handler(ws: WebSocketUpgrade, State(state): State<AppState>) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_ws_client(socket, state))
}

async fn handle_ws_client(socket: WebSocket, state: AppState) {
    let (mut sender, mut receiver) = socket.split();
    let mut rx = state.ws_tx.subscribe();

    // Push initial bus snapshot
    let hello = json!({
        "type": "snapshot",
        "plugins": state.supervisor.snapshot(),
        "events": state.event_history.lock().iter().cloned().collect::<Vec<_>>(),
    });
    if let Ok(text) = serde_json::to_string(&hello) {
        let _ = sender.send(Message::Text(text.into())).await;
    }

    let send_task = tokio::spawn(async move {
        while let Ok(msg) = rx.recv().await {
            if sender.send(Message::Text(msg.into())).await.is_err() {
                break;
            }
        }
    });

    while let Some(Ok(msg)) = receiver.next().await {
        if matches!(msg, Message::Close(_)) {
            break;
        }
    }
    send_task.abort();
}

async fn get_system_overview(State(state): State<AppState>) -> impl IntoResponse {
    let core_pid = std::process::id();
    let core_rss_kib = read_proc_rss_kib(core_pid);
    let plugins = state.supervisor.snapshot();
    let plugins_rss: u64 = plugins.iter().map(|p| p.rss_kib).sum();

    // Verify whether /data/torrents and /data/media share the same filesystem/ZFS dataset device ID
    let torrents_dir = state.data_dir.join("torrents");
    let media_dir = state.data_dir.join("media");
    let _ = std::fs::create_dir_all(&torrents_dir);
    let _ = std::fs::create_dir_all(&media_dir);
    let same_dev = match (
        std::fs::metadata(&torrents_dir),
        std::fs::metadata(&media_dir),
    ) {
        (Ok(m1), Ok(m2)) => m1.dev() == m2.dev(),
        _ => false,
    };

    let overview = SystemOverview {
        version: env!("CARGO_PKG_VERSION").to_string(),
        uptime_secs: state.started_at.elapsed().as_secs(),
        core_pid,
        core_rss_kib,
        total_stack_rss_kib: core_rss_kib + plugins_rss,
        zenoh_unix_endpoint: state.zenoh_endpoint.clone(),
        zenoh_tcp_endpoint: state.tcp_endpoint.clone(),
        shm_enabled: can_use_zenoh_shm(),
        same_zfs_dataset_hardlink_ready: same_dev,
        data_dir: state.data_dir.display().to_string(),
        config_dir: state.config_dir.display().to_string(),
        plugins,
    };

    Json(json!({ "ok": true, "data": overview }))
}

async fn get_system_logs(State(state): State<AppState>) -> impl IntoResponse {
    Json(json!({ "ok": true, "data": state.supervisor.recent_logs() }))
}

async fn get_system_events(State(state): State<AppState>) -> impl IntoResponse {
    let items: Vec<Value> = state.event_history.lock().iter().cloned().collect();
    Json(json!({ "ok": true, "data": items }))
}

async fn control_plugin(
    State(state): State<AppState>,
    AxumPath((id, action)): AxumPath<(String, String)>,
) -> Response {
    match state.supervisor.control_plugin(&id, &action).await {
        Ok(()) => Json(json!({
            "ok": true,
            "data": state.supervisor.snapshot()
        }))
        .into_response(),
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": format!("{err:#}") })),
        )
            .into_response(),
    }
}

async fn post_raw_zenoh_query(
    State(state): State<AppState>,
    Json(body): Json<GenericZenohQueryBody>,
) -> Response {
    forward_zenoh(&state.session, &body.key_expr, body.payload).await
}

// --- Seerr ---
async fn get_discover(
    State(state): State<AppState>,
    AxumQuery(q): AxumQuery<DiscoverQuery>,
) -> Response {
    forward_zenoh(
        &state.session,
        keys::requests::DISCOVER,
        serde_json::to_value(q).ok(),
    )
    .await
}

async fn get_requests(State(state): State<AppState>) -> Response {
    forward_zenoh(&state.session, keys::requests::LIST, None).await
}

async fn post_create_request(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    forward_zenoh(&state.session, keys::requests::CREATE, Some(body)).await
}

async fn post_moderate_request(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    forward_zenoh(&state.session, keys::requests::MODERATE, Some(body)).await
}

async fn get_users(State(state): State<AppState>) -> Response {
    forward_zenoh(&state.session, keys::requests::USERS, None).await
}

async fn post_users(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    forward_zenoh(&state.session, keys::requests::USERS, Some(body)).await
}

async fn get_media_server(State(state): State<AppState>) -> Response {
    forward_zenoh(&state.session, keys::requests::MEDIA_SERVER, None).await
}

async fn post_media_server(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    forward_zenoh(&state.session, keys::requests::MEDIA_SERVER, Some(body)).await
}

// --- Radarr ---
async fn get_movies(State(state): State<AppState>) -> Response {
    forward_zenoh(&state.session, keys::movies::LIST, None).await
}

async fn post_add_movie(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    forward_zenoh(&state.session, keys::movies::ADD, Some(body)).await
}

async fn delete_movie(State(state): State<AppState>, AxumPath(id): AxumPath<String>) -> Response {
    forward_zenoh(
        &state.session,
        keys::movies::DELETE,
        serde_json::to_value(IdPayload { id }).ok(),
    )
    .await
}

async fn get_movie_profiles(State(state): State<AppState>) -> Response {
    forward_zenoh(&state.session, keys::movies::PROFILES, None).await
}

async fn get_movie_releases(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    forward_zenoh(
        &state.session,
        keys::movies::RELEASES,
        serde_json::to_value(IdPayload { id }).ok(),
    )
    .await
}

async fn post_grab_movie(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    forward_zenoh(&state.session, keys::movies::GRAB, Some(body)).await
}

// --- Sonarr ---
async fn get_tv_series(State(state): State<AppState>) -> Response {
    forward_zenoh(&state.session, keys::tv::SERIES, None).await
}

async fn post_add_series(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    forward_zenoh(&state.session, keys::tv::ADD, Some(body)).await
}

async fn delete_series(State(state): State<AppState>, AxumPath(id): AxumPath<String>) -> Response {
    forward_zenoh(
        &state.session,
        keys::tv::DELETE,
        serde_json::to_value(IdPayload { id }).ok(),
    )
    .await
}

async fn get_tv_episodes(
    State(state): State<AppState>,
    AxumQuery(q): AxumQuery<EpisodesFilter>,
) -> Response {
    forward_zenoh(
        &state.session,
        keys::tv::EPISODES,
        serde_json::to_value(q).ok(),
    )
    .await
}

async fn get_tv_releases(
    State(state): State<AppState>,
    AxumQuery(q): AxumQuery<TvReleaseQuery>,
) -> Response {
    forward_zenoh(
        &state.session,
        keys::tv::RELEASES,
        serde_json::to_value(q).ok(),
    )
    .await
}

async fn post_grab_tv(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    forward_zenoh(&state.session, keys::tv::GRAB, Some(body)).await
}

// --- Prowlarr ---
async fn get_indexers(State(state): State<AppState>) -> Response {
    forward_zenoh(&state.session, keys::indexer::LIST, None).await
}

async fn post_upsert_indexer(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    forward_zenoh(&state.session, keys::indexer::UPSERT, Some(body)).await
}

async fn delete_indexer(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    forward_zenoh(
        &state.session,
        keys::indexer::DELETE,
        serde_json::to_value(IdPayload { id }).ok(),
    )
    .await
}

async fn post_test_indexer(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    forward_zenoh(
        &state.session,
        keys::indexer::TEST,
        serde_json::to_value(IdPayload { id }).ok(),
    )
    .await
}

async fn post_indexer_search(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    forward_zenoh(&state.session, keys::indexer::SEARCH, Some(body)).await
}

async fn post_indexer_rss_sync(State(state): State<AppState>) -> Response {
    forward_zenoh(&state.session, keys::indexer::RSS_SYNC, None).await
}

// --- qBittorrent ---
async fn get_torrents(State(state): State<AppState>) -> Response {
    forward_zenoh(&state.session, keys::torrent::LIST, None).await
}

async fn post_add_torrent(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    forward_zenoh(&state.session, keys::torrent::ADD, Some(body)).await
}

async fn post_torrent_action(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    forward_zenoh(&state.session, keys::torrent::ACTION, Some(body)).await
}

async fn get_torrent_config(State(state): State<AppState>) -> Response {
    forward_zenoh(&state.session, keys::torrent::CONFIG, None).await
}
