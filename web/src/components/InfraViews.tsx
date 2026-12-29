import React, { useState } from 'react';
import {
  Activity,
  Download,
  Pause,
  Play,
  Plus,
  Radio,
  RefreshCw,
  RotateCcw,
  Search,
  Square,
  Terminal,
  Trash2,
  Zap,
} from 'lucide-react';
import type {
  IndexerConfig,
  PluginLogLine,
  ReleaseCandidate,
  SystemOverview,
  TorrentStatus,
} from '../types';
import { formatBytes, formatKib, formatSpeed, formatUptime } from '../api';

/* ======================= PROWLARR INDEXERS VIEW ======================= */

interface IndexersViewProps {
  indexers: IndexerConfig[];
  searchResults: ReleaseCandidate[];
  searching: boolean;
  onAddIndexer: (
    name: string,
    protocol: 'torznab' | 'filelist',
    baseUrl: string,
    username: string,
    apiKey: string
  ) => void;
  onToggleIndexer: (idx: IndexerConfig) => void;
  onDeleteIndexer: (id: string) => void;
  onTestIndexer: (id: string) => void;
  onTriggerRss: () => void;
  onGlobalSearch: (q: string) => void;
  onDirectDownload: (candidate: ReleaseCandidate) => void;
}

export const IndexersView: React.FC<IndexersViewProps> = ({
  indexers,
  searchResults,
  searching,
  onAddIndexer,
  onToggleIndexer,
  onDeleteIndexer,
  onTestIndexer,
  onTriggerRss,
  onGlobalSearch,
  onDirectDownload,
}) => {
  const [query, setQuery] = useState('');
  const [showAdd, setShowAdd] = useState(false);
  const [protocol, setProtocol] = useState<'filelist' | 'torznab'>('filelist');
  const [name, setName] = useState('FileList');
  const [url, setUrl] = useState('https://filelist.io/api.php');
  const [username, setUsername] = useState('');
  const [apiKey, setApiKey] = useState('');

  const handleProtocolChange = (next: 'filelist' | 'torznab') => {
    setProtocol(next);
    if (next === 'filelist') {
      if (!name || name === 'Torznab Tracker') setName('FileList');
      if (!url || url.includes('tracker.example')) setUrl('https://filelist.io/api.php');
    } else {
      if (name === 'FileList') setName('');
      if (url === 'https://filelist.io/api.php') setUrl('');
    }
  };

  const handleAdd = (e: React.FormEvent) => {
    e.preventDefault();
    if (!name.trim() || !url.trim()) return;
    if (protocol === 'filelist' && (!username.trim() || !apiKey.trim())) return;
    onAddIndexer(name.trim(), protocol, url.trim(), username.trim(), apiKey.trim());
    setUsername('');
    setApiKey('');
    setShowAdd(false);
  };

  return (
    <section>
      <div className="page-header">
        <div>
          <h1>Indexer Mesh</h1>
          <p className="page-subtitle">
            Out-of-process Prowlarr micro-plugin — native FileList.io API, Torznab XML/JSON
            fan-out & reactive RSS publishing onto <code>zenarr/events/indexer/rss_release</code>.
          </p>
        </div>
        <div className="header-actions">
          <button id="btn-rss-sync" className="btn" onClick={onTriggerRss}>
            <Radio size={14} /> Broadcast RSS Sync
          </button>
          <button
            id="btn-toggle-add-indexer"
            className="btn btn-primary"
            onClick={() => setShowAdd((v) => !v)}
          >
            <Plus size={14} /> Add Indexer
          </button>
        </div>
      </div>

      {showAdd && (
        <form className="panel" style={{ padding: 18 }} onSubmit={handleAdd}>
          <div className="form-grid" style={{ alignItems: 'end' }}>
            <div className="form-field">
              <label htmlFor="select-idx-proto">Protocol</label>
              <select
                id="select-idx-proto"
                className="input"
                value={protocol}
                onChange={(e) => handleProtocolChange(e.target.value as 'filelist' | 'torznab')}
              >
                <option value="filelist">FileList (filelist.io API)</option>
                <option value="torznab">Torznab (Generic XML)</option>
              </select>
            </div>
            <div className="form-field">
              <label htmlFor="input-idx-name">Indexer Name</label>
              <input
                id="input-idx-name"
                className="input"
                placeholder={protocol === 'filelist' ? 'FileList' : 'e.g. Private Tracker Torznab'}
                value={name}
                onChange={(e) => setName(e.target.value)}
                required
              />
            </div>
            <div className="form-field">
              <label htmlFor="input-idx-url">
                {protocol === 'filelist' ? 'FileList API URL' : 'Torznab Endpoint URL'}
              </label>
              <input
                id="input-idx-url"
                className="input"
                placeholder={
                  protocol === 'filelist'
                    ? 'https://filelist.io/api.php'
                    : 'https://tracker.example/api'
                }
                value={url}
                onChange={(e) => setUrl(e.target.value)}
                required
              />
            </div>
            {protocol === 'filelist' && (
              <div className="form-field">
                <label htmlFor="input-idx-user">FileList Username</label>
                <input
                  id="input-idx-user"
                  className="input"
                  placeholder="Your FileList username"
                  value={username}
                  onChange={(e) => setUsername(e.target.value)}
                  required
                />
              </div>
            )}
            <div className="form-field">
              <label htmlFor="input-idx-key">
                {protocol === 'filelist' ? 'FileList Passkey' : 'API Key (Optional)'}
              </label>
              <input
                id="input-idx-key"
                className="input"
                type={protocol === 'filelist' ? 'password' : 'text'}
                placeholder={
                  protocol === 'filelist' ? 'Passkey from FileList Profile' : 'Torznab apikey'
                }
                value={apiKey}
                onChange={(e) => setApiKey(e.target.value)}
                required={protocol === 'filelist'}
              />
            </div>
            <button id="btn-submit-add-indexer" type="submit" className="btn btn-primary">
              Save Indexer
            </button>
          </div>
        </form>
      )}

      <div className="panel">
        <div className="panel-header">
          <h2 className="panel-title">Configured Indexers ({indexers.length})</h2>
          <span className="muted mono">zenarr/indexer/list</span>
        </div>
        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>Indexer</th>
                <th>Protocol</th>
                <th>Endpoint</th>
                <th>Priority</th>
                <th>Health / Latency</th>
                <th>Actions</th>
              </tr>
            </thead>
            <tbody>
              {indexers.map((idx) => (
                <tr key={idx.id} style={{ opacity: idx.enabled ? 1 : 0.5 }}>
                  <td>
                    <strong>{idx.name}</strong>
                    {idx.username && (
                      <div className="muted mono" style={{ fontSize: 11 }}>
                        user: {idx.username}
                      </div>
                    )}
                  </td>
                  <td>
                    <span className="badge badge-cyan">{idx.protocol}</span>
                  </td>
                  <td className="mono muted">{idx.base_url}</td>
                  <td className="mono">{idx.priority}</td>
                  <td>
                    <span className={`badge ${idx.enabled ? 'badge-emerald' : ''}`}>
                      {idx.enabled ? idx.last_status : 'disabled'}{' '}
                      {idx.enabled && idx.last_latency_ms !== null
                        ? `(${idx.last_latency_ms} ms)`
                        : ''}
                    </span>
                  </td>
                  <td>
                    <div style={{ display: 'flex', gap: 6 }}>
                      <button
                        id={`btn-idx-toggle-${idx.id}`}
                        className="btn btn-sm"
                        onClick={() => onToggleIndexer(idx)}
                      >
                        {idx.enabled ? 'Disable' : 'Enable'}
                      </button>
                      <button
                        id={`btn-idx-test-${idx.id}`}
                        className="btn btn-sm"
                        onClick={() => onTestIndexer(idx.id)}
                      >
                        <Zap size={12} /> Test
                      </button>
                      {idx.id !== 'open-swarm' && (
                        <button
                          id={`btn-idx-del-${idx.id}`}
                          className="btn btn-sm btn-danger"
                          onClick={() => onDeleteIndexer(idx.id)}
                        >
                          <Trash2 size={12} />
                        </button>
                      )}
                    </div>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>

      {/* Global Indexer Workbench */}
      <div className="panel">
        <div className="panel-header">
          <h2 className="panel-title">Manual Indexer Search Workbench</h2>
          <span className="muted mono">zenarr/indexer/search</span>
        </div>
        <div style={{ padding: 16 }}>
          <form
            className="search-bar"
            style={{ marginBottom: 14 }}
            onSubmit={(e) => {
              e.preventDefault();
              onGlobalSearch(query);
            }}
          >
            <input
              id="input-prowlarr-search"
              className="input input-grow"
              placeholder="Query all enabled indexers (leave empty to browse all seeded open-media releases)..."
              value={query}
              onChange={(e) => setQuery(e.target.value)}
            />
            <button id="btn-prowlarr-search" type="submit" className="btn btn-primary">
              <Search size={14} /> {searching ? 'Searching...' : 'Query Mesh'}
            </button>
          </form>

          {searchResults.length > 0 && (
            <div className="table-wrap">
              <table className="data-table">
                <thead>
                  <tr>
                    <th>Release</th>
                    <th>Indexer</th>
                    <th>Parsed Quality</th>
                    <th>Size</th>
                    <th>Seeders</th>
                    <th>Send to qBit</th>
                  </tr>
                </thead>
                <tbody>
                  {searchResults.map((r) => (
                    <tr key={r.guid}>
                      <td style={{ fontWeight: 600 }}>{r.title}</td>
                      <td className="muted">{r.indexer_name}</td>
                      <td>
                        <span className="badge badge-cyan">{r.parsed.quality_badge}</span>
                      </td>
                      <td className="mono">{formatBytes(r.size_bytes)}</td>
                      <td className="mono" style={{ color: 'var(--status-emerald)' }}>
                        {r.seeders}
                      </td>
                      <td>
                        <button
                          id={`btn-direct-dl-${r.guid}`}
                          className="btn btn-sm btn-primary"
                          onClick={() => onDirectDownload(r)}
                        >
                          <Download size={12} /> Download
                        </button>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </div>
      </div>
    </section>
  );
};

/* ======================= QBITTORRENT TRANSFERS VIEW ======================= */

interface TransfersViewProps {
  torrents: TorrentStatus[];
  totalDlBps: number;
  totalUlBps: number;
  listenPort: number | null;
  onAddMagnet: (magnetOrUrl: string, category: string) => void;
  onTorrentAction: (infoHash: string, action: 'pause' | 'resume' | 'forget' | 'delete') => void;
}

export const TransfersView: React.FC<TransfersViewProps> = ({
  torrents,
  totalDlBps,
  totalUlBps,
  listenPort,
  onAddMagnet,
  onTorrentAction,
}) => {
  const [uri, setUri] = useState('');
  const [category, setCategory] = useState('general');

  const submit = (e: React.FormEvent) => {
    e.preventDefault();
    if (!uri.trim()) return;
    onAddMagnet(uri.trim(), category);
    setUri('');
  };

  return (
    <section>
      <div className="page-header">
        <div>
          <h1>BitTorrent Transfers</h1>
          <p className="page-subtitle">
            Supervised headless <code>qbittorrent-nox</code> (<code>libtorrent</code> TCP + μTP)
            micro-plugin — streaming 1 Hz telemetry over Zenoh.
          </p>
        </div>
        <div className="header-actions">
          <span className="badge badge-emerald">↓ {formatSpeed(totalDlBps)}</span>
          <span className="badge badge-cyan">↑ {formatSpeed(totalUlBps)}</span>
          {listenPort && <span className="badge">TCP+μTP :{listenPort}</span>}
        </div>
      </div>

      <form className="panel" style={{ padding: 16 }} onSubmit={submit}>
        <div className="search-bar" style={{ marginBottom: 0 }}>
          <input
            id="input-add-magnet"
            className="input input-grow"
            placeholder="Paste magnet:?xt=urn:btih:... or https://.../.torrent URL"
            value={uri}
            onChange={(e) => setUri(e.target.value)}
          />
          <select
            id="select-magnet-category"
            className="select"
            value={category}
            onChange={(e) => setCategory(e.target.value)}
          >
            <option value="movies">Category: movies</option>
            <option value="tv">Category: tv</option>
            <option value="general">Category: general</option>
          </select>
          <button id="btn-add-magnet" type="submit" className="btn btn-primary">
            <Plus size={14} /> Enqueue Transfer
          </button>
        </div>
      </form>

      <div className="panel">
        <div className="panel-header">
          <h2 className="panel-title">Managed Transfers ({torrents.length})</h2>
          <span className="muted mono">zenarr/telemetry/torrents (Live WS)</span>
        </div>
        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>Transfer Name / Save Path</th>
                <th>Category</th>
                <th>State</th>
                <th>Progress</th>
                <th>Size</th>
                <th>DL / UL • Peers</th>
                <th>Controls</th>
              </tr>
            </thead>
            <tbody>
              {torrents.length === 0 ? (
                <tr>
                  <td colSpan={7} className="muted">
                    No active or seeding torrents yet. Request a title in Discover or enqueue a
                    magnet link above.
                  </td>
                </tr>
              ) : (
                torrents.map((t) => (
                  <tr key={t.info_hash}>
                    <td>
                      <strong>{t.name}</strong>
                      <div className="mono muted" style={{ fontSize: 11 }}>
                        {t.content_path ?? t.save_path} • {t.info_hash.slice(0, 12)}
                      </div>
                      {t.error && (
                        <div
                          className="mono"
                          style={{
                            fontSize: 11,
                            marginTop: 3,
                            color: t.error.toLowerCase().includes('error')
                              ? 'var(--status-rose, #f87171)'
                              : 'var(--accent-amber, #fbbf24)',
                          }}
                        >
                          {t.error}
                        </div>
                      )}
                    </td>
                    <td>
                      <span className="badge">{t.category}</span>
                    </td>
                    <td>
                      <span
                        className={`badge ${
                          t.state === 'seeding' || t.state === 'completed'
                            ? 'badge-emerald'
                            : t.state === 'downloading'
                              ? 'badge-amber'
                              : t.state === 'error'
                                ? 'badge-danger'
                                : ''
                        }`}
                      >
                        {t.state.toUpperCase()}
                      </span>
                    </td>
                    <td>
                      <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
                        <div className="progress-track">
                          <div
                            className={`progress-fill ${
                              t.state === 'downloading' ? 'downloading' : ''
                            }`}
                            style={{ width: `${t.progress_pct.toFixed(1)}%` }}
                          />
                        </div>
                        <span className="mono">{t.progress_pct.toFixed(0)}%</span>
                      </div>
                    </td>
                    <td className="mono">{formatBytes(t.total_bytes)}</td>
                    <td className="mono">
                      <div>
                        ↓ {formatSpeed(t.download_speed_bps)} / ↑ {formatSpeed(t.upload_speed_bps)}
                      </div>
                      <div className="muted" style={{ fontSize: 11 }}>
                        {t.peers_connected} connected peers
                      </div>
                    </td>
                    <td>
                      <div style={{ display: 'flex', gap: 5 }}>
                        {t.state === 'paused' ? (
                          <button
                            id={`btn-tor-resume-${t.info_hash}`}
                            className="btn btn-sm"
                            title="Resume"
                            onClick={() => onTorrentAction(t.info_hash, 'resume')}
                          >
                            <Play size={12} />
                          </button>
                        ) : (
                          <button
                            id={`btn-tor-pause-${t.info_hash}`}
                            className="btn btn-sm"
                            title="Pause"
                            onClick={() => onTorrentAction(t.info_hash, 'pause')}
                          >
                            <Pause size={12} />
                          </button>
                        )}
                        <button
                          id={`btn-tor-del-${t.info_hash}`}
                          className="btn btn-sm btn-danger"
                          title="Delete torrent & files"
                          onClick={() => onTorrentAction(t.info_hash, 'delete')}
                        >
                          <Trash2 size={12} />
                        </button>
                      </div>
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </div>
    </section>
  );
};

/* ======================= SUPERVISOR & ZENOH BUS INSPECTOR ======================= */

interface SupervisorViewProps {
  overview: SystemOverview | null;
  events: any[];
  logs: PluginLogLine[];
  onControlPlugin: (pluginId: string, action: 'start' | 'stop' | 'restart') => void;
  onRawZenohQuery: (keyExpr: string, payloadJson: string) => Promise<any>;
}

export const SupervisorView: React.FC<SupervisorViewProps> = ({
  overview,
  events,
  logs,
  onControlPlugin,
  onRawZenohQuery,
}) => {
  const [keyExpr, setKeyExpr] = useState('zenarr/sys/plugins/qbittorrent/info');
  const [payloadStr, setPayloadStr] = useState('');
  const [rpcResult, setRpcResult] = useState<string | null>(null);

  const runRpc = async (e: React.FormEvent) => {
    e.preventDefault();
    try {
      const res = await onRawZenohQuery(keyExpr, payloadStr);
      setRpcResult(JSON.stringify(res, null, 2));
    } catch (err: any) {
      setRpcResult(`Error: ${err.message}`);
    }
  };

  return (
    <section>
      <div className="page-header">
        <div>
          <h1>Micro-Plugin Supervisor & Zenoh Bus</h1>
          <p className="page-subtitle">
            Out-of-process Rust micro-plugins supervised by <code>zenarr-core</code> over{' '}
            <code>{overview?.zenoh_unix_endpoint ?? 'unixsock-stream'}</code> + POSIX Shared Memory.
          </p>
        </div>
        {overview && (
          <div className="header-actions">
            <span className="badge badge-emerald">
              Total Stack RAM: {formatKib(overview.total_stack_rss_kib)}
            </span>
            <span
              className={`badge ${
                overview.same_zfs_dataset_hardlink_ready ? 'badge-emerald' : 'badge-amber'
              }`}
            >
              {overview.same_zfs_dataset_hardlink_ready
                ? 'ZFS Single-Dataset Hardlink Ready'
                : 'Cross-Device Copy Fallback'}
            </span>
          </div>
        )}
      </div>

      {/* Out-of-process Micro-Plugin Table */}
      <div className="panel">
        <div className="panel-header">
          <h2 className="panel-title">Supervised Out-of-Process Micro-Plugins</h2>
          <span className="muted mono">zenarr/liveliness/plugin/* • /proc/PID/statm</span>
        </div>
        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>Plugin ID</th>
                <th>Replaces</th>
                <th>OS PID</th>
                <th>Zenoh Liveliness</th>
                <th>RSS Memory</th>
                <th>IPC Ping RTT</th>
                <th>Uptime / Restarts</th>
                <th>Process Control</th>
              </tr>
            </thead>
            <tbody>
              {overview?.plugins.map((p) => (
                <tr key={p.id}>
                  <td>
                    <strong>{p.name}</strong>
                    <div className="mono muted" style={{ fontSize: 11 }}>
                      {p.binary}
                    </div>
                  </td>
                  <td>{p.replaces}</td>
                  <td className="mono">{p.pid ?? '—'}</td>
                  <td>
                    {p.alive_on_zenoh ? (
                      <span className="badge badge-emerald">
                        <Activity size={11} /> LIVE ON BUS
                      </span>
                    ) : (
                      <span className="badge badge-danger">OFFLINE</span>
                    )}
                  </td>
                  <td className="mono">{formatKib(p.rss_kib)}</td>
                  <td className="mono">
                    {p.ping_rtt_us !== null ? (
                      <span className="badge badge-cyan">{p.ping_rtt_us} µs</span>
                    ) : (
                      '—'
                    )}
                  </td>
                  <td className="mono">
                    {formatUptime(p.uptime_secs)} • {p.restart_count} restarts
                  </td>
                  <td>
                    <div style={{ display: 'flex', gap: 6 }}>
                      {p.process_running ? (
                        <>
                          <button
                            id={`btn-plugin-restart-${p.id}`}
                            className="btn btn-sm"
                            onClick={() => onControlPlugin(p.id, 'restart')}
                          >
                            <RotateCcw size={12} /> Restart
                          </button>
                          <button
                            id={`btn-plugin-stop-${p.id}`}
                            className="btn btn-sm btn-danger"
                            onClick={() => onControlPlugin(p.id, 'stop')}
                          >
                            <Square size={12} /> Stop
                          </button>
                        </>
                      ) : (
                        <button
                          id={`btn-plugin-start-${p.id}`}
                          className="btn btn-sm btn-primary"
                          onClick={() => onControlPlugin(p.id, 'start')}
                        >
                          <Play size={12} /> Start
                        </button>
                      )}
                    </div>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>

      {/* Live Zenoh Queryable RPC Workbench */}
      <div className="panel">
        <div className="panel-header">
          <h2 className="panel-title">
            <Terminal size={14} style={{ marginRight: 6, verticalAlign: 'middle' }} />
            Interactive Zenoh Queryable Console
          </h2>
          <span className="muted mono">POST /api/v1/zenoh/query → session.get(key_expr)</span>
        </div>
        <div style={{ padding: 16 }}>
          <form className="search-bar" onSubmit={runRpc}>
            <select
              id="select-zenoh-preset"
              className="select"
              onChange={(e) => setKeyExpr(e.target.value)}
              value={keyExpr}
            >
              <option value="zenarr/sys/plugins/qbittorrent/info">
                zenarr/sys/plugins/qbittorrent/info
              </option>
              <option value="zenarr/sys/plugins/prowlarr/info">
                zenarr/sys/plugins/prowlarr/info
              </option>
              <option value="zenarr/sys/plugins/radarr/info">zenarr/sys/plugins/radarr/info</option>
              <option value="zenarr/sys/plugins/sonarr/info">zenarr/sys/plugins/sonarr/info</option>
              <option value="zenarr/sys/plugins/seerr/info">zenarr/sys/plugins/seerr/info</option>
              <option value="zenarr/torrent/config">zenarr/torrent/config</option>
              <option value="zenarr/indexer/list">zenarr/indexer/list</option>
              <option value="zenarr/movies/profiles">zenarr/movies/profiles</option>
            </select>
            <input
              id="input-zenoh-keyexpr"
              className="input input-grow mono"
              value={keyExpr}
              onChange={(e) => setKeyExpr(e.target.value)}
            />
            <input
              id="input-zenoh-payload"
              className="input mono"
              placeholder="Optional JSON payload"
              value={payloadStr}
              onChange={(e) => setPayloadStr(e.target.value)}
            />
            <button id="btn-zenoh-execute" type="submit" className="btn btn-primary">
              <RefreshCw size={13} /> Query Bus
            </button>
          </form>
          {rpcResult && (
            <pre
              className="console-stream"
              style={{ borderRadius: 8, margin: 0, maxHeight: 220, whiteSpace: 'pre-wrap' }}
            >
              {rpcResult}
            </pre>
          )}
        </div>
      </div>

      {/* Live Zenoh Choreography Event Stream */}
      <div className="panel">
        <div className="panel-header">
          <h2 className="panel-title">Live Zenoh Event Stream ({events.length})</h2>
          <span className="muted mono">zenarr/events/**</span>
        </div>
        <div className="console-stream">
          {events.length === 0 ? (
            <div className="muted">Listening for domain events on zenarr/events/**...</div>
          ) : (
            [...events].reverse().map((ev, idx) => {
              const p = ev.payload ?? ev;
              const ts = p.timestamp ? new Date(p.timestamp).toLocaleTimeString() : 'live';
              return (
                <div key={p.event_id ?? idx} className="console-row">
                  <span className="muted">{ts}</span>
                  <span style={{ color: 'var(--accent-amber)' }}>
                    {ev.key_expr ?? p.key_expr}
                  </span>
                  <span>{p.summary ?? JSON.stringify(p)}</span>
                </div>
              );
            })
          )}
        </div>
      </div>

      {/* Micro-Plugin Process Logs */}
      <div className="panel">
        <div className="panel-header">
          <h2 className="panel-title">Micro-Plugin Process Logs ({logs.length})</h2>
          <span className="muted mono">zenarr/logs/*</span>
        </div>
        <div className="console-stream">
          {logs.length === 0 ? (
            <div className="muted">No log lines captured yet.</div>
          ) : (
            [...logs]
              .slice(-80)
              .reverse()
              .map((l, i) => (
                <div key={i} className="console-row">
                  <span className="muted">{new Date(l.timestamp).toLocaleTimeString()}</span>
                  <span style={{ color: 'var(--status-cyan)' }}>plugin:{l.plugin_id}</span>
                  <span>{l.line}</span>
                </div>
              ))
          )}
        </div>
      </div>
    </section>
  );
};
