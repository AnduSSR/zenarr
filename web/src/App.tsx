import { useCallback, useEffect, useRef, useState } from 'react';
import {
  Activity,
  Compass,
  DownloadCloud,
  Film,
  HardDrive,
  Radio,
  Tv,
} from 'lucide-react';
import { apiRequest, formatKib, formatSpeed } from './api';
import type {
  CatalogMediaItem,
  EpisodeItem,
  HouseholdUser,
  IndexerConfig,
  MediaRequest,
  MediaServerConfig,
  MovieItem,
  PluginLogLine,
  QualityProfile,
  ReleaseCandidate,
  ScoredRelease,
  SeriesItem,
  SystemOverview,
  TorrentStatus,
  TorrentTelemetrySnapshot,
  ZenohBusFrame,
} from './types';
import { DiscoverView } from './components/DiscoverView';
import { MoviesView, TvView } from './components/LibraryViews';
import { IndexersView, SupervisorView, TransfersView } from './components/InfraViews';
import { ReleaseModal } from './components/ReleaseModal';

type NavTab = 'discover' | 'movies' | 'tv' | 'indexers' | 'transfers' | 'supervisor';

export function App() {
  const [tab, setTab] = useState<NavTab>('discover');
  const [wsConnected, setWsConnected] = useState(false);
  const [toast, setToast] = useState<string | null>(null);
  const [activeUser, setActiveUser] = useState('truenas-admin');

  // Domain & System State
  const [overview, setOverview] = useState<SystemOverview | null>(null);
  const [catalog, setCatalog] = useState<CatalogMediaItem[]>([]);
  const [requests, setRequests] = useState<MediaRequest[]>([]);
  const [users, setUsers] = useState<HouseholdUser[]>([]);
  const [mediaServer, setMediaServer] = useState<MediaServerConfig | null>(null);
  const [profiles, setProfiles] = useState<QualityProfile[]>([]);
  const [movies, setMovies] = useState<MovieItem[]>([]);
  const [series, setSeries] = useState<SeriesItem[]>([]);
  const [episodes, setEpisodes] = useState<EpisodeItem[]>([]);
  const [indexers, setIndexers] = useState<IndexerConfig[]>([]);
  const [torrents, setTorrents] = useState<TorrentStatus[]>([]);
  const [totalDlBps, setTotalDlBps] = useState(0);
  const [totalUlBps, setTotalUlBps] = useState(0);
  const [listenPort, setListenPort] = useState<number | null>(null);
  const [events, setEvents] = useState<any[]>([]);
  const [logs, setLogs] = useState<PluginLogLine[]>([]);

  // Prowlarr search workbench
  const [searchResults, setSearchResults] = useState<ReleaseCandidate[]>([]);
  const [searching, setSearching] = useState(false);

  // Interactive Release Modal state
  const [modalTarget, setModalTarget] = useState<{
    kind: 'movie' | 'tv';
    mediaId: string;
    episodeId?: string;
    title: string;
  } | null>(null);
  const [modalLoading, setModalLoading] = useState(false);
  const [modalReleases, setModalReleases] = useState<ScoredRelease[]>([]);

  const toastTimer = useRef<number | null>(null);
  const notify = useCallback((msg: string) => {
    setToast(msg);
    if (toastTimer.current) window.clearTimeout(toastTimer.current);
    toastTimer.current = window.setTimeout(() => setToast(null), 4200);
  }, []);

  const refreshDomainState = useCallback(async () => {
    const [ov, disc, reqs, usrs, ms, profs, movs, sers, eps, idxs, tors] =
      await Promise.allSettled([
        apiRequest<SystemOverview>('/api/v1/system/overview'),
        apiRequest<CatalogMediaItem[]>('/api/v1/discover'),
        apiRequest<MediaRequest[]>('/api/v1/requests'),
        apiRequest<HouseholdUser[]>('/api/v1/requests/users'),
        apiRequest<MediaServerConfig>('/api/v1/requests/media-server'),
        apiRequest<QualityProfile[]>('/api/v1/movies/profiles'),
        apiRequest<MovieItem[]>('/api/v1/movies'),
        apiRequest<SeriesItem[]>('/api/v1/tv/series'),
        apiRequest<EpisodeItem[]>('/api/v1/tv/episodes'),
        apiRequest<IndexerConfig[]>('/api/v1/indexers'),
        apiRequest<TorrentStatus[]>('/api/v1/torrents'),
      ]);

    if (ov.status === 'fulfilled') setOverview(ov.value.data);
    if (disc.status === 'fulfilled') setCatalog(disc.value.data);
    if (reqs.status === 'fulfilled') setRequests(reqs.value.data);
    if (usrs.status === 'fulfilled') setUsers(usrs.value.data);
    if (ms.status === 'fulfilled') setMediaServer(ms.value.data);
    if (profs.status === 'fulfilled') setProfiles(profs.value.data);
    if (movs.status === 'fulfilled') setMovies(movs.value.data);
    if (sers.status === 'fulfilled') setSeries(sers.value.data);
    if (eps.status === 'fulfilled') setEpisodes(eps.value.data);
    if (idxs.status === 'fulfilled') setIndexers(idxs.value.data);
    if (tors.status === 'fulfilled') setTorrents(tors.value.data);
  }, []);

  useEffect(() => {
    refreshDomainState();
    apiRequest<PluginLogLine[]>('/api/v1/system/logs')
      .then((r) => setLogs(r.data))
      .catch(() => {});

    // Periodic lightweight system overview refresh (RSS + microsecond ping RTT)
    const sysTimer = window.setInterval(() => {
      apiRequest<SystemOverview>('/api/v1/system/overview')
        .then((r) => setOverview(r.data))
        .catch(() => {});
    }, 3500);

    return () => window.clearInterval(sysTimer);
  }, [refreshDomainState]);

  // Live Zenoh WebSocket Connection (zero HTTP polling for events & torrent progress!)
  useEffect(() => {
    let ws: WebSocket | null = null;
    let reconnectTimer: number | null = null;

    const connect = () => {
      const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
      ws = new WebSocket(`${proto}//${window.location.host}/api/ws/zenoh`);

      ws.onopen = () => setWsConnected(true);
      ws.onclose = () => {
        setWsConnected(false);
        reconnectTimer = window.setTimeout(connect, 2000);
      };

      ws.onmessage = (ev) => {
        try {
          const frame: ZenohBusFrame = JSON.parse(ev.data);
          if (frame.type === 'snapshot') {
            if (frame.events) setEvents(frame.events);
          } else if (frame.type === 'telemetry' && frame.key_expr === 'zenarr/telemetry/torrents') {
            const snap = frame.payload as TorrentTelemetrySnapshot;
            setTorrents(snap.torrents);
            setTotalDlBps(snap.total_download_bps);
            setTotalUlBps(snap.total_upload_bps);
            setListenPort(snap.listen_port);
          } else if (frame.type === 'event') {
            setEvents((prev) => [...prev.slice(-180), frame]);
            const summary = frame.payload?.summary;
            if (
              summary &&
              frame.key_expr &&
              !frame.key_expr.endsWith('/searched')
            ) {
              notify(summary);
            }
            // Reactively refresh domain views when choreography milestones fire
            if (
              frame.key_expr?.includes('requests/') ||
              frame.key_expr?.includes('torrent/') ||
              frame.key_expr?.includes('imported')
            ) {
              refreshDomainState();
            }
          } else if (frame.type === 'log' && frame.payload) {
            setLogs((prev) => [...prev.slice(-240), frame.payload as PluginLogLine]);
          } else if (frame.type === 'liveliness') {
            apiRequest<SystemOverview>('/api/v1/system/overview')
              .then((r) => setOverview(r.data))
              .catch(() => {});
          }
        } catch {
          // ignore malformed frame
        }
      };
    };

    connect();
    return () => {
      if (reconnectTimer) window.clearTimeout(reconnectTimer);
      ws?.close();
    };
  }, [notify, refreshDomainState]);

  // --- Handlers ---
  const handleSearchCatalog = async (q: string, mtype: string) => {
    try {
      const params = new URLSearchParams();
      if (q.trim()) params.set('query', q.trim());
      if (mtype) params.set('media_type', mtype);
      const r = await apiRequest<CatalogMediaItem[]>(`/api/v1/discover?${params.toString()}`);
      setCatalog(r.data);
    } catch (e: any) {
      notify(e.message);
    }
  };

  const handleRequestMedia = async (item: CatalogMediaItem, profileId: string) => {
    try {
      await apiRequest('/api/v1/requests', {
        method: 'POST',
        body: JSON.stringify({
          media_type: item.media_type,
          external_id: item.external_id,
          title: item.title,
          year: item.year,
          overview: item.overview,
          poster_url: item.poster_url,
          requested_by: activeUser,
          quality_profile_id: profileId,
          seasons: item.media_type === 'tv' ? [1] : [],
          default_episodes: item.default_episodes,
        }),
      });
      await refreshDomainState();
    } catch (e: any) {
      notify(e.message);
    }
  };

  const handleModerateRequest = async (requestId: string, approve: boolean) => {
    try {
      await apiRequest('/api/v1/requests/moderate', {
        method: 'POST',
        body: JSON.stringify({ request_id: requestId, approve }),
      });
      await refreshDomainState();
    } catch (e: any) {
      notify(e.message);
    }
  };

  const handleSaveMediaServer = async (cfg: MediaServerConfig) => {
    try {
      const r = await apiRequest<MediaServerConfig>('/api/v1/requests/media-server', {
        method: 'POST',
        body: JSON.stringify(cfg),
      });
      setMediaServer(r.data);
      notify(`Saved ${cfg.server_kind} integration (${cfg.base_url})`);
    } catch (e: any) {
      notify(e.message);
    }
  };

  const handleAddMovie = async (
    title: string,
    year: number,
    profileId: string,
    searchNow: boolean
  ) => {
    try {
      await apiRequest('/api/v1/movies', {
        method: 'POST',
        body: JSON.stringify({
          tmdb_id: null,
          title,
          year,
          overview: 'Added via ZenArr Radarr library.',
          poster_url: null,
          quality_profile_id: profileId,
          monitored: true,
          search_on_add: searchNow,
          request_id: null,
        }),
      });
      await refreshDomainState();
    } catch (e: any) {
      notify(e.message);
    }
  };

  const handleDeleteMovie = async (id: string) => {
    await apiRequest(`/api/v1/movies/${id}`, { method: 'DELETE' });
    await refreshDomainState();
  };

  const openMovieReleases = async (movie: MovieItem) => {
    setModalTarget({ kind: 'movie', mediaId: movie.id, title: `${movie.title} (${movie.year})` });
    setModalLoading(true);
    setModalReleases([]);
    try {
      const r = await apiRequest<ScoredRelease[]>(`/api/v1/movies/${movie.id}/releases`);
      setModalReleases(r.data);
    } catch (e: any) {
      notify(e.message);
    } finally {
      setModalLoading(false);
    }
  };

  const handleAddSeries = async (title: string, year: number, profileId: string) => {
    try {
      await apiRequest('/api/v1/tv/series', {
        method: 'POST',
        body: JSON.stringify({
          tvdb_id: null,
          title,
          year,
          overview: 'Added via ZenArr Sonarr library.',
          poster_url: null,
          network: 'Open Network',
          quality_profile_id: profileId,
          monitored: true,
          search_on_add: true,
          episodes: [],
          request_id: null,
        }),
      });
      await refreshDomainState();
    } catch (e: any) {
      notify(e.message);
    }
  };

  const handleDeleteSeries = async (id: string) => {
    await apiRequest(`/api/v1/tv/series/${id}`, { method: 'DELETE' });
    await refreshDomainState();
  };

  const openEpisodeReleases = async (ep: EpisodeItem) => {
    const code = `S${String(ep.season_number).padStart(2, '0')}E${String(
      ep.episode_number
    ).padStart(2, '0')}`;
    setModalTarget({
      kind: 'tv',
      mediaId: ep.series_id,
      episodeId: ep.id,
      title: `${ep.series_title} ${code}`,
    });
    setModalLoading(true);
    setModalReleases([]);
    try {
      const r = await apiRequest<ScoredRelease[]>(
        `/api/v1/tv/releases?series_id=${ep.series_id}&episode_id=${ep.id}`
      );
      setModalReleases(r.data);
    } catch (e: any) {
      notify(e.message);
    } finally {
      setModalLoading(false);
    }
  };

  const handleModalGrab = async (candidate: ReleaseCandidate) => {
    if (!modalTarget) return;
    try {
      const endpoint = modalTarget.kind === 'movie' ? '/api/v1/movies/grab' : '/api/v1/tv/grab';
      await apiRequest(endpoint, {
        method: 'POST',
        body: JSON.stringify({
          media_id: modalTarget.mediaId,
          episode_id: modalTarget.episodeId ?? null,
          candidate,
          request_id: null,
        }),
      });
      setModalTarget(null);
      notify(`Dispatched '${candidate.title}' to qBittorrent micro-plugin`);
      await refreshDomainState();
    } catch (e: any) {
      notify(e.message);
    }
  };

  const handleAddIndexer = async (
    name: string,
    protocol: 'torznab' | 'filelist',
    baseUrl: string,
    username: string,
    apiKey: string
  ) => {
    try {
      await apiRequest('/api/v1/indexers', {
        method: 'POST',
        body: JSON.stringify({
          id: '',
          name,
          protocol,
          base_url: baseUrl,
          username: username || null,
          api_key: apiKey || null,
          categories: [2000, 5000],
          priority: protocol === 'filelist' ? 5 : 20,
          enabled: true,
          supports_rss: true,
          supports_search: true,
          last_latency_ms: null,
          last_status: 'healthy',
        }),
      });
      await refreshDomainState();
    } catch (e: any) {
      notify(e.message);
    }
  };

  const handleToggleIndexer = async (idx: IndexerConfig) => {
    try {
      await apiRequest('/api/v1/indexers', {
        method: 'POST',
        body: JSON.stringify({ ...idx, enabled: !idx.enabled }),
      });
      await refreshDomainState();
    } catch (e: any) {
      notify(e.message);
    }
  };

  const handleDeleteIndexer = async (id: string) => {
    await apiRequest(`/api/v1/indexers/${id}`, { method: 'DELETE' });
    await refreshDomainState();
  };

  const handleTestIndexer = async (id: string) => {
    try {
      const r = await apiRequest<any>(`/api/v1/indexers/${id}/test`, { method: 'POST' });
      notify(`Indexer ${id}: ${r.data.status} (${r.data.latency_ms} ms)`);
      await refreshDomainState();
    } catch (e: any) {
      notify(e.message);
    }
  };

  const handleTriggerRss = async () => {
    try {
      const r = await apiRequest<any>('/api/v1/indexers/rss-sync', { method: 'POST' });
      notify(`Broadcast ${r.data.announced_count} RSS releases onto Zenoh bus`);
    } catch (e: any) {
      notify(e.message);
    }
  };

  const handleGlobalSearch = async (q: string) => {
    setSearching(true);
    try {
      const r = await apiRequest<ReleaseCandidate[]>('/api/v1/indexers/search', {
        method: 'POST',
        body: JSON.stringify({ query: q }),
      });
      setSearchResults(r.data);
    } catch (e: any) {
      notify(e.message);
    } finally {
      setSearching(false);
    }
  };

  const handleDirectDownload = async (c: ReleaseCandidate) => {
    try {
      const cat = c.parsed.season ? 'tv' : 'movies';
      await apiRequest('/api/v1/torrents', {
        method: 'POST',
        body: JSON.stringify({
          name_hint: c.title,
          magnet_or_url: c.torrent_bytes_b64 ? null : c.download_url,
          torrent_bytes_b64: c.torrent_bytes_b64,
          initial_peers: c.initial_peers,
          category: cat,
          paused: false,
          media_ref: null,
        }),
      });
      setTab('transfers');
    } catch (e: any) {
      notify(e.message);
    }
  };

  const handleAddMagnet = async (magnetOrUrl: string, category: string) => {
    try {
      await apiRequest('/api/v1/torrents', {
        method: 'POST',
        body: JSON.stringify({
          name_hint: null,
          magnet_or_url: magnetOrUrl,
          torrent_bytes_b64: null,
          initial_peers: [],
          category,
          paused: false,
          media_ref: null,
        }),
      });
      await refreshDomainState();
    } catch (e: any) {
      notify(e.message);
    }
  };

  const handleTorrentAction = async (
    infoHash: string,
    kind: 'pause' | 'resume' | 'forget' | 'delete'
  ) => {
    const action =
      kind === 'pause'
        ? 'pause'
        : kind === 'resume'
          ? 'resume'
          : { delete: { delete_files: kind === 'delete' } };
    try {
      await apiRequest('/api/v1/torrents/action', {
        method: 'POST',
        body: JSON.stringify({ info_hash: infoHash, action }),
      });
      await refreshDomainState();
    } catch (e: any) {
      notify(e.message);
    }
  };

  const handleControlPlugin = async (
    pluginId: string,
    action: 'start' | 'stop' | 'restart'
  ) => {
    try {
      const r = await apiRequest<any>(`/api/v1/system/plugins/${pluginId}/${action}`, {
        method: 'POST',
      });
      if (overview) {
        setOverview({ ...overview, plugins: r.data });
      }
      notify(`Sent '${action}' to micro-plugin '${pluginId}'`);
    } catch (e: any) {
      notify(e.message);
    }
  };

  const handleRawZenohQuery = async (keyExpr: string, payloadStr: string) => {
    const payload = payloadStr.trim() ? JSON.parse(payloadStr) : null;
    return apiRequest('/api/v1/zenoh/query', {
      method: 'POST',
      body: JSON.stringify({ key_expr: keyExpr, payload }),
    });
  };

  const alivePlugins = overview?.plugins.filter((p) => p.alive_on_zenoh).length ?? 0;
  const totalPlugins = overview?.plugins.length ?? 5;

  return (
    <div className="app-shell">
      <aside className="nav-rail">
        <div className="brand-lockup">
          <div className="brand-mark">
            <HardDrive size={18} color="hsl(35, 84%, 56%)" />
          </div>
          <div>
            <div className="brand-title">ZenArr</div>
            <div className="brand-sub">zenoh 1.10 • truenas</div>
          </div>
        </div>

        <div className="nav-group-label">Media Plugins</div>
        <nav className="nav-list" aria-label="Primary Navigation">
          <button
            id="nav-tab-discover"
            className={`nav-btn ${tab === 'discover' ? 'active' : ''}`}
            onClick={() => setTab('discover')}
          >
            <span className="nav-btn-left">
              <Compass size={16} className="nav-icon" /> Discover (Seerr)
            </span>
            <span className="nav-count">{requests.length}</span>
          </button>

          <button
            id="nav-tab-movies"
            className={`nav-btn ${tab === 'movies' ? 'active' : ''}`}
            onClick={() => setTab('movies')}
          >
            <span className="nav-btn-left">
              <Film size={16} className="nav-icon" /> Movies (Radarr)
            </span>
            <span className="nav-count">{movies.length}</span>
          </button>

          <button
            id="nav-tab-tv"
            className={`nav-btn ${tab === 'tv' ? 'active' : ''}`}
            onClick={() => setTab('tv')}
          >
            <span className="nav-btn-left">
              <Tv size={16} className="nav-icon" /> TV Series (Sonarr)
            </span>
            <span className="nav-count">{series.length}</span>
          </button>

          <button
            id="nav-tab-indexers"
            className={`nav-btn ${tab === 'indexers' ? 'active' : ''}`}
            onClick={() => setTab('indexers')}
          >
            <span className="nav-btn-left">
              <Radio size={16} className="nav-icon" /> Indexers (Prowlarr)
            </span>
            <span className="nav-count">{indexers.length}</span>
          </button>

          <button
            id="nav-tab-transfers"
            className={`nav-btn ${tab === 'transfers' ? 'active' : ''}`}
            onClick={() => setTab('transfers')}
          >
            <span className="nav-btn-left">
              <DownloadCloud size={16} className="nav-icon" /> Transfers (qBit)
            </span>
            <span className="nav-count">{torrents.length}</span>
          </button>
        </nav>

        <div className="nav-group-label" style={{ marginTop: 12 }}>
          Architecture
        </div>
        <nav className="nav-list" aria-label="Architecture Navigation">
          <button
            id="nav-tab-supervisor"
            className={`nav-btn ${tab === 'supervisor' ? 'active' : ''}`}
            onClick={() => setTab('supervisor')}
          >
            <span className="nav-btn-left">
              <Activity size={16} className="nav-icon" /> Zenoh Bus & Plugins
            </span>
            <span className="nav-count">
              {alivePlugins}/{totalPlugins}
            </span>
          </button>
        </nav>

        <div className="rail-footer">
          <div className="rail-metric-row">
            <span className="rail-metric-label">Transport</span>
            <span className="rail-metric-val">UnixSock + SHM</span>
          </div>
          <div className="rail-metric-row">
            <span className="rail-metric-label">Stack RSS</span>
            <span className="rail-metric-val">
              {formatKib(overview?.total_stack_rss_kib ?? 0)}
            </span>
          </div>
          <div className="rail-metric-row">
            <span className="rail-metric-label">ZFS Hardlinks</span>
            <span
              className="rail-metric-val"
              style={{
                color: overview?.same_zfs_dataset_hardlink_ready
                  ? 'var(--status-emerald)'
                  : 'var(--accent-amber)',
              }}
            >
              {overview?.same_zfs_dataset_hardlink_ready ? 'Atomic (0-Copy)' : 'Copy Fallback'}
            </span>
          </div>
        </div>
      </aside>

      <div className="workspace">
        <header className="topbar">
          <div className="telemetry-strip">
            <span className="telemetry-chip">
              <span className={`status-dot ${wsConnected ? '' : 'offline'}`} />
              Zenoh WS: {wsConnected ? 'Connected' : 'Reconnecting'}
            </span>
            <span className="telemetry-chip">
              Plugins: {alivePlugins}/{totalPlugins} Live
            </span>
            <span className="telemetry-chip">↓ {formatSpeed(totalDlBps)}</span>
            <span className="telemetry-chip">↑ {formatSpeed(totalUlBps)}</span>
          </div>

          <div className="topbar-right">
            <label className="muted mono" htmlFor="select-active-user">
              Requesting User:
            </label>
            <select
              id="select-active-user"
              className="select"
              value={activeUser}
              onChange={(e) => setActiveUser(e.target.value)}
            >
              {users.length > 0 ? (
                users.map((u) => (
                  <option key={u.username} value={u.username}>
                    {u.display_name} ({u.auto_approve ? 'Auto-Approve' : 'Queued'})
                  </option>
                ))
              ) : (
                <option value="truenas-admin">TrueNAS Admin (Auto-Approve)</option>
              )}
            </select>
          </div>
        </header>

        <main className="content-area">
          {tab === 'discover' && (
            <DiscoverView
              catalog={catalog}
              requests={requests}
              users={users}
              mediaServer={mediaServer}
              profiles={profiles}
              activeUser={activeUser}
              onSearchCatalog={handleSearchCatalog}
              onRequestMedia={handleRequestMedia}
              onModerateRequest={handleModerateRequest}
              onSaveMediaServer={handleSaveMediaServer}
            />
          )}

          {tab === 'movies' && (
            <MoviesView
              movies={movies}
              profiles={profiles}
              onAddMovie={handleAddMovie}
              onDeleteMovie={handleDeleteMovie}
              onInteractiveSearch={openMovieReleases}
            />
          )}

          {tab === 'tv' && (
            <TvView
              series={series}
              episodes={episodes}
              profiles={profiles}
              onAddSeries={handleAddSeries}
              onDeleteSeries={handleDeleteSeries}
              onSearchEpisodeReleases={openEpisodeReleases}
            />
          )}

          {tab === 'indexers' && (
            <IndexersView
              indexers={indexers}
              searchResults={searchResults}
              searching={searching}
              onAddIndexer={handleAddIndexer}
              onToggleIndexer={handleToggleIndexer}
              onDeleteIndexer={handleDeleteIndexer}
              onTestIndexer={handleTestIndexer}
              onTriggerRss={handleTriggerRss}
              onGlobalSearch={handleGlobalSearch}
              onDirectDownload={handleDirectDownload}
            />
          )}

          {tab === 'transfers' && (
            <TransfersView
              torrents={torrents}
              totalDlBps={totalDlBps}
              totalUlBps={totalUlBps}
              listenPort={listenPort}
              onAddMagnet={handleAddMagnet}
              onTorrentAction={handleTorrentAction}
            />
          )}

          {tab === 'supervisor' && (
            <SupervisorView
              overview={overview}
              events={events}
              logs={logs}
              onControlPlugin={handleControlPlugin}
              onRawZenohQuery={handleRawZenohQuery}
            />
          )}
        </main>
      </div>

      {modalTarget && (
        <ReleaseModal
          title={modalTarget.title}
          loading={modalLoading}
          releases={modalReleases}
          onClose={() => setModalTarget(null)}
          onGrab={handleModalGrab}
        />
      )}

      {toast && (
        <div className="toast-banner" role="status">
          <span className="status-dot" />
          <span>{toast}</span>
        </div>
      )}
    </div>
  );
}

export default App;
