//! Strongly-typed Serde contracts exchanged over the Eclipse Zenoh IPC/SHM bus.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BusResponse<T> {
    pub ok: bool,
    pub data: Option<T>,
    pub error: Option<String>,
}

impl<T> BusResponse<T> {
    pub fn success(data: T) -> Self {
        Self {
            ok: true,
            data: Some(data),
            error: None,
        }
    }

    pub fn err(msg: impl Into<String>) -> Self {
        Self {
            ok: false,
            data: None,
            error: Some(msg.into()),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IdPayload {
    pub id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZenohEventEnvelope<T = serde_json::Value> {
    pub event_id: String,
    pub timestamp: String,
    pub key_expr: String,
    pub plugin_id: String,
    pub summary: String,
    pub data: T,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PluginManifest {
    pub id: String,
    pub name: String,
    pub role: String,
    pub replaces: String,
    pub version: String,
    pub pid: u32,
    pub rss_kib: u64,
    pub uptime_secs: u64,
    pub transport: String,
    pub shm_enabled: bool,
    pub db_path: String,
    pub capabilities: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SupervisedPluginStatus {
    pub id: String,
    pub name: String,
    pub replaces: String,
    pub binary: String,
    pub enabled: bool,
    pub alive_on_zenoh: bool,
    pub process_running: bool,
    pub pid: Option<u32>,
    pub rss_kib: u64,
    pub restart_count: u32,
    pub uptime_secs: u64,
    pub ping_rtt_us: Option<u64>,
    pub capabilities: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PluginLogLine {
    pub plugin_id: String,
    pub timestamp: String,
    pub stream: String,
    pub line: String,
}

// ======================= QUALITY & PARSER =======================

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Resolution {
    Unknown,
    R480p,
    R720p,
    R1080p,
    R2160p,
}

impl Resolution {
    pub fn label(self) -> &'static str {
        match self {
            Self::R2160p => "2160p",
            Self::R1080p => "1080p",
            Self::R720p => "720p",
            Self::R480p => "480p",
            Self::Unknown => "Unknown",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ReleaseSource {
    Unknown,
    Cam,
    Hdtv,
    WebRip,
    WebDl,
    BluRay,
    Remux,
}

impl ReleaseSource {
    pub fn label(self) -> &'static str {
        match self {
            Self::Remux => "Remux",
            Self::BluRay => "BluRay",
            Self::WebDl => "WEB-DL",
            Self::WebRip => "WEBRip",
            Self::Hdtv => "HDTV",
            Self::Cam => "CAM",
            Self::Unknown => "Unknown",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum VideoCodec {
    Unknown,
    H264,
    Hevc,
    Av1,
}

impl VideoCodec {
    pub fn label(self) -> &'static str {
        match self {
            Self::Av1 => "AV1",
            Self::Hevc => "HEVC",
            Self::H264 => "H.264",
            Self::Unknown => "Unknown",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParsedReleaseMeta {
    pub clean_title: String,
    pub year: Option<u16>,
    pub resolution: Resolution,
    pub source: ReleaseSource,
    pub codec: VideoCodec,
    pub hdr: Option<String>,
    pub season: Option<u32>,
    pub episode: Option<u32>,
    pub is_season_pack: bool,
    pub release_group: Option<String>,
    pub quality_badge: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QualityProfile {
    pub id: String,
    pub name: String,
    pub min_resolution: Resolution,
    pub max_resolution: Resolution,
    pub preferred_resolution: Resolution,
    pub prefer_hdr: bool,
    pub prefer_hevc_av1: bool,
    pub reject_cam: bool,
}

// ======================= PROWLARR (INDEXER) =======================

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IndexerProtocol {
    Torznab,
    #[serde(rename = "filelist")]
    FileList,
    ArchiveOrg,
    LocalLoopbackSwarm,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexerConfig {
    pub id: String,
    pub name: String,
    pub protocol: IndexerProtocol,
    pub base_url: String,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub api_key: Option<String>,
    pub categories: Vec<u32>,
    pub priority: i32,
    pub enabled: bool,
    pub supports_rss: bool,
    pub supports_search: bool,
    pub last_latency_ms: Option<u64>,
    pub last_status: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct IndexerSearchRequest {
    pub query: String,
    pub media_type: Option<String>, // "movie" | "tv" | None
    pub year: Option<u16>,
    pub tmdb_id: Option<i64>,
    pub tvdb_id: Option<i64>,
    pub season: Option<u32>,
    pub episode: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReleaseCandidate {
    pub guid: String,
    pub indexer_id: String,
    pub indexer_name: String,
    pub title: String,
    pub size_bytes: u64,
    pub seeders: u32,
    pub leechers: u32,
    pub download_url: String,
    pub torrent_bytes_b64: Option<String>,
    pub initial_peers: Vec<String>,
    pub info_url: Option<String>,
    pub publish_date: String,
    pub categories: Vec<u32>,
    pub parsed: ParsedReleaseMeta,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScoredRelease {
    pub candidate: ReleaseCandidate,
    pub score: i32,
    pub approved: bool,
    pub rejections: Vec<String>,
}

// ======================= QBITTORRENT (TORRENT ENGINE) =======================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MediaReference {
    pub media_type: String, // "movie" | "tv"
    pub media_id: String,
    pub title: String,
    pub year: Option<u16>,
    pub season: Option<u32>,
    pub episode: Option<u32>,
    pub quality_badge: String,
    pub request_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TorrentAddRequest {
    pub name_hint: Option<String>,
    pub magnet_or_url: Option<String>,
    pub torrent_bytes_b64: Option<String>,
    pub initial_peers: Vec<String>,
    pub category: String, // "movies" | "tv" | "general"
    pub paused: bool,
    pub media_ref: Option<MediaReference>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TorrentActionKind {
    Pause,
    Resume,
    Delete { delete_files: bool },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TorrentActionRequest {
    pub info_hash: String,
    pub action: TorrentActionKind,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TorrentStatus {
    pub id: usize,
    pub info_hash: String,
    pub name: String,
    pub state: String, // "downloading" | "seeding" | "paused" | "initializing" | "completed" | "error"
    pub category: String,
    pub progress_pct: f64,
    pub progress_bytes: u64,
    pub total_bytes: u64,
    pub uploaded_bytes: u64,
    pub download_speed_bps: u64,
    pub upload_speed_bps: u64,
    pub peers_connected: u32,
    pub eta_secs: Option<u64>,
    pub save_path: String,
    pub content_path: Option<String>,
    pub files: Vec<String>,
    pub added_at: String,
    pub completed_at: Option<String>,
    pub media_ref: Option<MediaReference>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TorrentTelemetrySnapshot {
    pub active_count: usize,
    pub seeding_count: usize,
    pub total_download_bps: u64,
    pub total_upload_bps: u64,
    pub listen_port: Option<u16>,
    pub dht_enabled: bool,
    pub torrents: Vec<TorrentStatus>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TorrentCompletedEvent {
    pub info_hash: String,
    pub name: String,
    pub category: String,
    pub save_path: String,
    pub content_path: String,
    pub files: Vec<String>,
    pub total_bytes: u64,
    pub media_ref: Option<MediaReference>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateDemoSeedRequest {
    pub file_name: String,
    pub title: String,
    pub size_kib: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DemoSeedInfo {
    pub title: String,
    pub file_name: String,
    pub info_hash: String,
    pub size_bytes: u64,
    pub torrent_bytes_b64: String,
    pub seeder_peer_addr: String,
}

// ======================= RADARR (MOVIES) =======================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MovieItem {
    pub id: String,
    pub tmdb_id: Option<i64>,
    pub title: String,
    pub year: u16,
    pub overview: String,
    pub poster_url: Option<String>,
    pub quality_profile_id: String,
    pub monitored: bool,
    pub status: String, // "missing" | "downloading" | "downloaded"
    pub active_info_hash: Option<String>,
    pub file_path: Option<String>,
    pub file_size_bytes: Option<u64>,
    pub quality_badge: Option<String>,
    pub is_hardlink: Option<bool>,
    pub inode: Option<u64>,
    pub added_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AddMovieRequest {
    pub tmdb_id: Option<i64>,
    pub title: String,
    pub year: u16,
    pub overview: String,
    pub poster_url: Option<String>,
    pub quality_profile_id: Option<String>,
    pub monitored: bool,
    pub search_on_add: bool,
    pub request_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrabReleaseRequest {
    pub media_id: String,
    pub episode_id: Option<String>,
    pub candidate: ReleaseCandidate,
    pub request_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MovieImportedEvent {
    pub movie_id: String,
    pub title: String,
    pub year: u16,
    pub destination_path: String,
    pub quality_badge: String,
    pub is_hardlink: bool,
    pub inode: u64,
    pub size_bytes: u64,
    pub request_id: Option<String>,
}

// ======================= SONARR (TV SERIES) =======================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SeriesItem {
    pub id: String,
    pub tvdb_id: Option<i64>,
    pub title: String,
    pub year: u16,
    pub overview: String,
    pub poster_url: Option<String>,
    pub network: Option<String>,
    pub quality_profile_id: String,
    pub monitored: bool,
    pub status: String, // "continuing" | "ended"
    pub episode_count: usize,
    pub downloaded_count: usize,
    pub added_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EpisodeItem {
    pub id: String,
    pub series_id: String,
    pub series_title: String,
    pub season_number: u32,
    pub episode_number: u32,
    pub title: String,
    pub air_date: Option<String>,
    pub monitored: bool,
    pub status: String, // "missing" | "downloading" | "downloaded"
    pub active_info_hash: Option<String>,
    pub file_path: Option<String>,
    pub quality_badge: Option<String>,
    pub is_hardlink: Option<bool>,
    pub inode: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EpisodeSeedInput {
    pub season_number: u32,
    pub episode_number: u32,
    pub title: String,
    pub air_date: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AddSeriesRequest {
    pub tvdb_id: Option<i64>,
    pub title: String,
    pub year: u16,
    pub overview: String,
    pub poster_url: Option<String>,
    pub network: Option<String>,
    pub quality_profile_id: Option<String>,
    pub monitored: bool,
    pub search_on_add: bool,
    pub episodes: Vec<EpisodeSeedInput>,
    pub request_id: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EpisodesFilter {
    #[serde(default)]
    pub series_id: Option<String>,
    #[serde(default)]
    pub missing_only: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TvReleaseQuery {
    pub series_id: String,
    pub episode_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EpisodeImportedEvent {
    pub series_id: String,
    pub series_title: String,
    pub episode_id: String,
    pub season_number: u32,
    pub episode_number: u32,
    pub destination_path: String,
    pub quality_badge: String,
    pub is_hardlink: bool,
    pub inode: u64,
    pub size_bytes: u64,
    pub request_id: Option<String>,
}

// ======================= SEERR (DISCOVERY & REQUESTS) =======================

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DiscoverQuery {
    pub query: Option<String>,
    pub media_type: Option<String>, // "all" | "movie" | "tv"
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogMediaItem {
    pub catalog_id: String,
    pub media_type: String, // "movie" | "tv"
    pub external_id: Option<i64>,
    pub title: String,
    pub year: u16,
    pub overview: String,
    pub poster_url: Option<String>,
    pub backdrop_tone: String,
    pub rating: f32,
    pub genres: Vec<String>,
    pub availability: String, // "unrequested" | "pending" | "approved" | "downloading" | "available"
    pub open_license: Option<String>,
    pub default_episodes: Vec<EpisodeSeedInput>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MediaRequest {
    pub id: String,
    pub media_type: String, // "movie" | "tv"
    pub external_id: Option<i64>,
    pub title: String,
    pub year: u16,
    pub overview: String,
    pub poster_url: Option<String>,
    pub requested_by: String,
    pub quality_profile_id: String,
    pub seasons: Vec<u32>,
    pub status: String, // "pending" | "approved" | "downloading" | "available" | "declined"
    pub progress_pct: Option<f64>,
    pub active_info_hash: Option<String>,
    pub imported_path: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    pub default_episodes: Vec<EpisodeSeedInput>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateRequestPayload {
    pub media_type: String,
    #[serde(default)]
    pub external_id: Option<i64>,
    pub title: String,
    pub year: u16,
    #[serde(default)]
    pub overview: String,
    #[serde(default)]
    pub poster_url: Option<String>,
    #[serde(default)]
    pub requested_by: Option<String>,
    #[serde(default)]
    pub quality_profile_id: Option<String>,
    #[serde(default)]
    pub seasons: Vec<u32>,
    #[serde(default)]
    pub default_episodes: Vec<EpisodeSeedInput>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModerateRequestPayload {
    pub request_id: String,
    pub approve: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HouseholdUser {
    pub id: String,
    pub username: String,
    pub display_name: String,
    pub role: String, // "admin" | "member" | "guest"
    pub auto_approve: bool,
    pub movie_quota: Option<u32>,
    pub tv_quota: Option<u32>,
    pub requests_count: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MediaServerConfig {
    pub server_kind: String, // "jellyfin" | "plex" | "emby" | "none"
    pub base_url: String,
    #[serde(default)]
    pub api_token: Option<String>,
    #[serde(default)]
    pub api_token_configured: bool,
    pub notify_on_import: bool,
    #[serde(default)]
    pub last_sync: Option<String>,
}
