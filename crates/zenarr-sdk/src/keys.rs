//! Canonical Eclipse Zenoh key-expression namespace for ZenArr.
//!
//! Plugins communicate exclusively over this key space using Zenoh Queryables (RPC)
//! and Pub/Sub (reactive event choreography + telemetry).

pub const LIVELINESS_WILDCARD: &str = "zenarr/liveliness/plugin/*";
pub const EVENTS_WILDCARD: &str = "zenarr/events/**";
pub const TELEMETRY_WILDCARD: &str = "zenarr/telemetry/**";
pub const LOGS_WILDCARD: &str = "zenarr/logs/*";

pub fn plugin_liveliness(plugin_id: &str) -> String {
    format!("zenarr/liveliness/plugin/{plugin_id}")
}

pub fn plugin_info(plugin_id: &str) -> String {
    format!("zenarr/sys/plugins/{plugin_id}/info")
}

pub fn plugin_ping(plugin_id: &str) -> String {
    format!("zenarr/sys/plugins/{plugin_id}/ping")
}

pub fn plugin_telemetry(plugin_id: &str) -> String {
    format!("zenarr/telemetry/plugin/{plugin_id}")
}

pub fn plugin_logs(plugin_id: &str) -> String {
    format!("zenarr/logs/{plugin_id}")
}

pub mod indexer {
    pub const LIST: &str = "zenarr/indexer/list";
    pub const UPSERT: &str = "zenarr/indexer/upsert";
    pub const DELETE: &str = "zenarr/indexer/delete";
    pub const TEST: &str = "zenarr/indexer/test";
    pub const SEARCH: &str = "zenarr/indexer/search";
    pub const RSS_SYNC: &str = "zenarr/indexer/rss_sync";

    pub const EVENT_RSS_RELEASE: &str = "zenarr/events/indexer/rss_release";
    pub const EVENT_SEARCHED: &str = "zenarr/events/indexer/searched";
}

pub mod torrent {
    pub const LIST: &str = "zenarr/torrent/list";
    pub const ADD: &str = "zenarr/torrent/add";
    pub const ACTION: &str = "zenarr/torrent/action";
    pub const CONFIG: &str = "zenarr/torrent/config";
    pub const CREATE_DEMO_SEED: &str = "zenarr/torrent/create_demo_seed";

    pub const TELEMETRY_TORRENTS: &str = "zenarr/telemetry/torrents";
    pub const EVENT_ADDED: &str = "zenarr/events/torrent/added";
    pub const EVENT_COMPLETED: &str = "zenarr/events/torrent/completed";
}

pub mod movies {
    pub const LIST: &str = "zenarr/movies/list";
    pub const ADD: &str = "zenarr/movies/add";
    pub const DELETE: &str = "zenarr/movies/delete";
    pub const PROFILES: &str = "zenarr/movies/profiles";
    pub const RELEASES: &str = "zenarr/movies/releases";
    pub const GRAB: &str = "zenarr/movies/grab";

    pub const EVENT_IMPORTED: &str = "zenarr/events/movies/imported";
}

pub mod tv {
    pub const SERIES: &str = "zenarr/tv/series";
    pub const ADD: &str = "zenarr/tv/add";
    pub const DELETE: &str = "zenarr/tv/delete";
    pub const EPISODES: &str = "zenarr/tv/episodes";
    pub const RELEASES: &str = "zenarr/tv/releases";
    pub const GRAB: &str = "zenarr/tv/grab";

    pub const EVENT_IMPORTED: &str = "zenarr/events/tv/imported";
}

pub mod requests {
    pub const DISCOVER: &str = "zenarr/requests/discover";
    pub const LIST: &str = "zenarr/requests/list";
    pub const CREATE: &str = "zenarr/requests/create";
    pub const MODERATE: &str = "zenarr/requests/moderate";
    pub const USERS: &str = "zenarr/requests/users";
    pub const MEDIA_SERVER: &str = "zenarr/requests/media_server";

    pub const EVENT_CREATED: &str = "zenarr/events/requests/created";
    pub const EVENT_APPROVED: &str = "zenarr/events/requests/approved";
    pub const EVENT_AVAILABLE: &str = "zenarr/events/requests/available";
}
