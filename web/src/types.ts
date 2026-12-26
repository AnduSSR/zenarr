export interface SupervisedPluginStatus {
  id: string;
  name: string;
  replaces: string;
  binary: string;
  enabled: boolean;
  alive_on_zenoh: boolean;
  process_running: boolean;
  pid: number | null;
  rss_kib: number;
  restart_count: number;
  uptime_secs: number;
  ping_rtt_us: number | null;
  capabilities: string[];
}

export interface SystemOverview {
  version: string;
  uptime_secs: number;
  core_pid: number;
  core_rss_kib: number;
  total_stack_rss_kib: number;
  zenoh_unix_endpoint: string;
  zenoh_tcp_endpoint: string | null;
  shm_enabled: boolean;
  same_zfs_dataset_hardlink_ready: boolean;
  data_dir: string;
  config_dir: string;
  plugins: SupervisedPluginStatus[];
}

export interface EpisodeSeedInput {
  season_number: number;
  episode_number: number;
  title: string;
  air_date: string | null;
}

export interface CatalogMediaItem {
  catalog_id: string;
  media_type: 'movie' | 'tv';
  external_id: number | null;
  title: string;
  year: number;
  overview: string;
  poster_url: string | null;
  backdrop_tone: string;
  rating: number;
  genres: string[];
  availability: string;
  open_license: string | null;
  default_episodes: EpisodeSeedInput[];
}

export interface MediaRequest {
  id: string;
  media_type: 'movie' | 'tv';
  external_id: number | null;
  title: string;
  year: number;
  overview: string;
  poster_url: string | null;
  requested_by: string;
  quality_profile_id: string;
  seasons: number[];
  status: string;
  progress_pct: number | null;
  active_info_hash: string | null;
  imported_path: string | null;
  created_at: string;
  updated_at: string;
}

export interface HouseholdUser {
  id: string;
  username: string;
  display_name: string;
  role: string;
  auto_approve: boolean;
  movie_quota: number | null;
  tv_quota: number | null;
  requests_count: number;
}

export interface MediaServerConfig {
  server_kind: string;
  base_url: string;
  api_token?: string | null;
  api_token_configured: boolean;
  notify_on_import: boolean;
  last_sync: string | null;
}

export interface QualityProfile {
  id: string;
  name: string;
  min_resolution: string;
  max_resolution: string;
  preferred_resolution: string;
  prefer_hdr: boolean;
  prefer_hevc_av1: boolean;
  reject_cam: boolean;
}

export interface MovieItem {
  id: string;
  tmdb_id: number | null;
  title: string;
  year: number;
  overview: string;
  poster_url: string | null;
  quality_profile_id: string;
  monitored: boolean;
  status: string;
  active_info_hash: string | null;
  file_path: string | null;
  file_size_bytes: number | null;
  quality_badge: string | null;
  is_hardlink: boolean | null;
  inode: number | null;
  added_at: string;
}

export interface SeriesItem {
  id: string;
  tvdb_id: number | null;
  title: string;
  year: number;
  overview: string;
  poster_url: string | null;
  network: string | null;
  quality_profile_id: string;
  monitored: boolean;
  status: string;
  episode_count: number;
  downloaded_count: number;
  added_at: string;
}

export interface EpisodeItem {
  id: string;
  series_id: string;
  series_title: string;
  season_number: number;
  episode_number: number;
  title: string;
  air_date: string | null;
  monitored: boolean;
  status: string;
  active_info_hash: string | null;
  file_path: string | null;
  quality_badge: string | null;
  is_hardlink: boolean | null;
  inode: number | null;
}

export interface ParsedReleaseMeta {
  clean_title: string;
  year: number | null;
  resolution: string;
  source: string;
  codec: string;
  hdr: string | null;
  season: number | null;
  episode: number | null;
  is_season_pack: boolean;
  release_group: string | null;
  quality_badge: string;
}

export interface ReleaseCandidate {
  guid: string;
  indexer_id: string;
  indexer_name: string;
  title: string;
  size_bytes: number;
  seeders: number;
  leechers: number;
  download_url: string;
  torrent_bytes_b64: string | null;
  initial_peers: string[];
  info_url: string | null;
  publish_date: string;
  categories: number[];
  parsed: ParsedReleaseMeta;
}

export interface ScoredRelease {
  candidate: ReleaseCandidate;
  score: number;
  approved: boolean;
  rejections: string[];
}

export interface IndexerConfig {
  id: string;
  name: string;
  protocol: 'torznab' | 'filelist' | 'archive_org' | 'local_loopback_swarm';
  base_url: string;
  username?: string | null;
  api_key: string | null;
  categories: number[];
  priority: number;
  enabled: boolean;
  supports_rss: boolean;
  supports_search: boolean;
  last_latency_ms: number | null;
  last_status: string;
}

export interface TorrentStatus {
  id: number;
  info_hash: string;
  name: string;
  state: string;
  category: string;
  progress_pct: number;
  progress_bytes: number;
  total_bytes: number;
  uploaded_bytes: number;
  download_speed_bps: number;
  upload_speed_bps: number;
  peers_connected: number;
  eta_secs: number | null;
  save_path: string;
  content_path: string | null;
  files: string[];
  added_at: string;
  completed_at: string | null;
  error: string | null;
}

export interface TorrentTelemetrySnapshot {
  active_count: number;
  seeding_count: number;
  total_download_bps: number;
  total_upload_bps: number;
  listen_port: number | null;
  dht_enabled: boolean;
  torrents: TorrentStatus[];
}

export interface ZenohBusFrame {
  type: 'snapshot' | 'event' | 'telemetry' | 'log' | 'liveliness' | 'bus';
  key_expr?: string;
  payload?: any;
  alive?: boolean;
  plugins?: SupervisedPluginStatus[];
  events?: any[];
}

export interface PluginLogLine {
  plugin_id: string;
  timestamp: string;
  stream: string;
  line: string;
}
