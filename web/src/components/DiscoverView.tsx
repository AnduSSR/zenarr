import React, { useState } from 'react';
import {
  Sparkles,
  Check,
  Clock,
  Download,
  Search,
  ThumbsUp,
  ThumbsDown,
  Tv,
  Film,
  Server,
} from 'lucide-react';
import type {
  CatalogMediaItem,
  HouseholdUser,
  MediaRequest,
  MediaServerConfig,
  QualityProfile,
} from '../types';

interface DiscoverViewProps {
  catalog: CatalogMediaItem[];
  requests: MediaRequest[];
  users: HouseholdUser[];
  mediaServer: MediaServerConfig | null;
  profiles: QualityProfile[];
  activeUser: string;
  onSearchCatalog: (query: string, mediaType: string) => void;
  onRequestMedia: (item: CatalogMediaItem, profileId: string) => void;
  onModerateRequest: (requestId: string, approve: boolean) => void;
  onSaveMediaServer: (cfg: MediaServerConfig) => void;
}

export const DiscoverView: React.FC<DiscoverViewProps> = ({
  catalog,
  requests,
  users,
  mediaServer,
  profiles,
  activeUser,
  onSearchCatalog,
  onRequestMedia,
  onModerateRequest,
  onSaveMediaServer,
}) => {
  const [query, setQuery] = useState('');
  const [mediaType, setMediaType] = useState('all');
  const [selectedProfile, setSelectedProfile] = useState('any');
  const [serverKind, setServerKind] = useState(mediaServer?.server_kind ?? 'jellyfin');
  const [serverUrl, setServerUrl] = useState(mediaServer?.base_url ?? 'http://127.0.0.1:8096');
  const [serverApiKey, setServerApiKey] = useState('');

  const handleSearch = (e: React.FormEvent) => {
    e.preventDefault();
    onSearchCatalog(query, mediaType);
  };

  const renderAvailabilityAction = (item: CatalogMediaItem) => {
    switch (item.availability) {
      case 'available':
        return (
          <span className="badge badge-emerald">
            <Check size={12} /> Available on ZFS
          </span>
        );
      case 'downloading':
        return (
          <span className="badge badge-amber">
            <Download size={12} /> Downloading
          </span>
        );
      case 'approved':
        return (
          <span className="badge badge-cyan">
            <Clock size={12} /> Searching Swarm
          </span>
        );
      case 'pending':
        return (
          <span className="badge">
            <Clock size={12} /> Pending Approval
          </span>
        );
      default:
        return (
          <button
            id={`btn-request-${item.catalog_id}`}
            className="btn btn-sm btn-primary"
            onClick={() => onRequestMedia(item, selectedProfile)}
          >
            <Sparkles size={13} /> Request
          </button>
        );
    }
  };

  return (
    <section>
      <div className="page-header">
        <div>
          <h1>Discover & Requests</h1>
          <p className="page-subtitle">
            Unified Seerr plugin — 1-click requests trigger Prowlarr search, librqbit transfer, and
            atomic TrueNAS ZFS hardlinking over Zenoh.
          </p>
        </div>
        <div className="header-actions">
          <label className="muted mono" htmlFor="select-request-profile">
            Target Profile:
          </label>
          <select
            id="select-request-profile"
            className="select"
            value={selectedProfile}
            onChange={(e) => setSelectedProfile(e.target.value)}
          >
            {profiles.map((p) => (
              <option key={p.id} value={p.id}>
                {p.name}
              </option>
            ))}
          </select>
        </div>
      </div>

      <form className="search-bar" onSubmit={handleSearch}>
        <input
          id="input-discover-search"
          className="input input-grow"
          placeholder="Search Open-Media Swarm or live TVMaze / TMDB catalog (e.g. Sintel, Cosmos, Severance)..."
          value={query}
          onChange={(e) => setQuery(e.target.value)}
        />
        <select
          id="select-discover-type"
          className="select"
          value={mediaType}
          onChange={(e) => {
            setMediaType(e.target.value);
            onSearchCatalog(query, e.target.value);
          }}
        >
          <option value="all">All Media</option>
          <option value="movie">Movies</option>
          <option value="tv">TV Series</option>
        </select>
        <button id="btn-discover-search" type="submit" className="btn">
          <Search size={14} /> Search
        </button>
      </form>

      <div className="catalog-grid">
        {catalog.map((item) => (
          <article key={item.catalog_id} className="media-card">
            <div
              className={`media-poster tone-${item.backdrop_tone || 'amber'}`}
              style={
                item.poster_url
                  ? {
                      backgroundImage: `linear-gradient(180deg, rgba(10,14,18,0.35), rgba(10,14,18,0.92)), url(${item.poster_url})`,
                    }
                  : undefined
              }
            >
              <div className="media-poster-top">
                <span className="badge">
                  {item.media_type === 'movie' ? <Film size={11} /> : <Tv size={11} />}
                  {item.media_type === 'movie' ? 'MOVIE' : 'SERIES'} • {item.year}
                </span>
                <span className="badge badge-amber">★ {item.rating.toFixed(1)}</span>
              </div>
              <div>
                <div className="media-poster-title">{item.title}</div>
                {item.open_license && (
                  <span className="mono" style={{ fontSize: 11, color: 'hsl(162, 72%, 68%)' }}>
                    {item.open_license}
                  </span>
                )}
              </div>
            </div>
            <div className="media-body">
              <p className="media-overview">{item.overview}</p>
              <div className="genre-row">
                {item.genres.slice(0, 3).map((g) => (
                  <span key={g} className="badge">
                    {g}
                  </span>
                ))}
              </div>
              <div className="media-footer">
                <span className="muted mono" style={{ fontSize: 11 }}>
                  as {activeUser}
                </span>
                {renderAvailabilityAction(item)}
              </div>
            </div>
          </article>
        ))}
      </div>

      {/* Active & Historical Requests Queue */}
      <div className="panel">
        <div className="panel-header">
          <h2 className="panel-title">Requests Pipeline ({requests.length})</h2>
          <span className="muted mono">zenarr/requests/list • reactive status updates</span>
        </div>
        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>Media</th>
                <th>Type</th>
                <th>Requested By</th>
                <th>Profile</th>
                <th>Pipeline Status</th>
                <th>ZFS Media Path</th>
                <th>Moderation</th>
              </tr>
            </thead>
            <tbody>
              {requests.length === 0 ? (
                <tr>
                  <td colSpan={7} className="muted">
                    No media requests yet — click Request on any title above to watch the Zenoh
                    pipeline run live.
                  </td>
                </tr>
              ) : (
                requests.map((r) => (
                  <tr key={r.id}>
                    <td>
                      <strong>{r.title}</strong> <span className="muted">({r.year})</span>
                    </td>
                    <td className="mono">{r.media_type.toUpperCase()}</td>
                    <td className="mono">{r.requested_by}</td>
                    <td>
                      <span className="badge">{r.quality_profile_id}</span>
                    </td>
                    <td>
                      <span
                        className={`badge ${
                          r.status === 'available'
                            ? 'badge-emerald'
                            : r.status === 'downloading'
                              ? 'badge-amber'
                              : r.status === 'approved'
                                ? 'badge-cyan'
                                : r.status === 'declined'
                                  ? 'badge-danger'
                                  : ''
                        }`}
                      >
                        {r.status.toUpperCase()}
                      </span>
                    </td>
                    <td className="mono muted">{r.imported_path ?? '—'}</td>
                    <td>
                      {r.status === 'pending' ? (
                        <div style={{ display: 'flex', gap: 6 }}>
                          <button
                            id={`btn-approve-${r.id}`}
                            className="btn btn-sm btn-primary"
                            onClick={() => onModerateRequest(r.id, true)}
                          >
                            <ThumbsUp size={12} /> Approve
                          </button>
                          <button
                            id={`btn-decline-${r.id}`}
                            className="btn btn-sm btn-danger"
                            onClick={() => onModerateRequest(r.id, false)}
                          >
                            <ThumbsDown size={12} /> Decline
                          </button>
                        </div>
                      ) : (
                        <span className="muted mono">Auto-Choreographed</span>
                      )}
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </div>

      {/* Media Server Sync & Household Users */}
      <div className="form-grid">
        <div className="panel" style={{ marginBottom: 0 }}>
          <div className="panel-header">
            <h2 className="panel-title">
              <Server size={14} style={{ marginRight: 6, verticalAlign: 'middle' }} />
              TrueNAS Media Server Notification
            </h2>
          </div>
          <div style={{ padding: 16, display: 'flex', flexDirection: 'column', gap: 12 }}>
            <div className="form-field">
              <label htmlFor="select-media-server-kind">Server Integration</label>
              <select
                id="select-media-server-kind"
                className="select"
                value={serverKind}
                onChange={(e) => setServerKind(e.target.value)}
              >
                <option value="jellyfin">Jellyfin</option>
                <option value="plex">Plex Media Server</option>
                <option value="emby">Emby</option>
                <option value="none">Disabled</option>
              </select>
            </div>
            <div className="form-field">
              <label htmlFor="input-media-server-url">Internal TrueNAS URL</label>
              <input
                id="input-media-server-url"
                className="input"
                placeholder="http://<truenas-ip>:8096"
                value={serverUrl}
                onChange={(e) => setServerUrl(e.target.value)}
              />
            </div>
            <div className="form-field">
              <label htmlFor="input-media-server-token">
                API Key (Optional — triggers instant Jellyfin/Plex scan on import)
              </label>
              <input
                id="input-media-server-token"
                className="input"
                type="password"
                placeholder={
                  mediaServer?.api_token_configured
                    ? '•••••••••••••••• (saved)'
                    : 'Jellyfin Dashboard -> API Keys -> +'
                }
                value={serverApiKey}
                onChange={(e) => setServerApiKey(e.target.value)}
              />
            </div>
            <button
              id="btn-save-media-server"
              className="btn"
              onClick={() => {
                onSaveMediaServer({
                  server_kind: serverKind,
                  base_url: serverUrl,
                  api_token: serverApiKey.trim() || null,
                  api_token_configured:
                    Boolean(serverApiKey.trim()) || Boolean(mediaServer?.api_token_configured),
                  notify_on_import: true,
                  last_sync: null,
                });
                setServerApiKey('');
              }}
            >
              Save Integration
            </button>
          </div>
        </div>

        <div className="panel" style={{ marginBottom: 0 }}>
          <div className="panel-header">
            <h2 className="panel-title">Household Request Permissions</h2>
          </div>
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>User</th>
                  <th>Role</th>
                  <th>Approval Policy</th>
                  <th>Requests</th>
                </tr>
              </thead>
              <tbody>
                {users.map((u) => (
                  <tr key={u.id}>
                    <td>
                      <strong>{u.display_name}</strong>
                      <div className="mono muted">{u.username}</div>
                    </td>
                    <td className="mono">{u.role}</td>
                    <td>
                      {u.auto_approve ? (
                        <span className="badge badge-emerald">Auto-Approve</span>
                      ) : (
                        <span className="badge badge-amber">Moderator Queue</span>
                      )}
                    </td>
                    <td className="mono">{u.requests_count}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      </div>
    </section>
  );
};
