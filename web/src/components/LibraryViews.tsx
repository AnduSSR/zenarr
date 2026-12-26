import React, { useState } from 'react';
import { Film, Tv, Search, Trash2, Plus, HardDrive, Link2 } from 'lucide-react';
import type { EpisodeItem, MovieItem, QualityProfile, SeriesItem } from '../types';
import { formatBytes } from '../api';

interface MoviesViewProps {
  movies: MovieItem[];
  profiles: QualityProfile[];
  onAddMovie: (title: string, year: number, profileId: string, searchNow: boolean) => void;
  onDeleteMovie: (id: string) => void;
  onInteractiveSearch: (movie: MovieItem) => void;
}

export const MoviesView: React.FC<MoviesViewProps> = ({
  movies,
  profiles,
  onAddMovie,
  onDeleteMovie,
  onInteractiveSearch,
}) => {
  const [title, setTitle] = useState('');
  const [year, setYear] = useState(2024);
  const [profile, setProfile] = useState('any');
  const [showAdd, setShowAdd] = useState(false);

  const submit = (e: React.FormEvent) => {
    e.preventDefault();
    if (!title.trim()) return;
    onAddMovie(title.trim(), year, profile, true);
    setTitle('');
    setShowAdd(false);
  };

  return (
    <section>
      <div className="page-header">
        <div>
          <h1>Movies Library</h1>
          <p className="page-subtitle">
            Out-of-process Radarr micro-plugin — custom-format quality scoring & atomic ZFS
            hardlinking into <code>/data/media/movies</code>.
          </p>
        </div>
        <button
          id="btn-toggle-add-movie"
          className="btn btn-primary"
          onClick={() => setShowAdd((v) => !v)}
        >
          <Plus size={14} /> Add Movie
        </button>
      </div>

      {showAdd && (
        <form className="panel" style={{ padding: 18 }} onSubmit={submit}>
          <div className="form-grid" style={{ alignItems: 'end' }}>
            <div className="form-field">
              <label htmlFor="input-add-movie-title">Movie Title</label>
              <input
                id="input-add-movie-title"
                className="input"
                placeholder="e.g. Sintel or Spring"
                value={title}
                onChange={(e) => setTitle(e.target.value)}
                required
              />
            </div>
            <div className="form-field">
              <label htmlFor="input-add-movie-year">Release Year</label>
              <input
                id="input-add-movie-year"
                type="number"
                className="input"
                value={year}
                onChange={(e) => setYear(Number(e.target.value))}
              />
            </div>
            <div className="form-field">
              <label htmlFor="select-add-movie-profile">Quality Profile</label>
              <select
                id="select-add-movie-profile"
                className="select"
                value={profile}
                onChange={(e) => setProfile(e.target.value)}
              >
                {profiles.map((p) => (
                  <option key={p.id} value={p.id}>
                    {p.name}
                  </option>
                ))}
              </select>
            </div>
            <button id="btn-submit-add-movie" type="submit" className="btn btn-primary">
              <Film size={14} /> Monitor & Auto-Search
            </button>
          </div>
        </form>
      )}

      <div className="panel">
        <div className="panel-header">
          <h2 className="panel-title">Monitored Movies ({movies.length})</h2>
          <span className="muted mono">zenarr/movies/list</span>
        </div>
        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>Movie</th>
                <th>Profile</th>
                <th>Status</th>
                <th>Quality</th>
                <th>ZFS Storage / Inode</th>
                <th>Size</th>
                <th>Actions</th>
              </tr>
            </thead>
            <tbody>
              {movies.length === 0 ? (
                <tr>
                  <td colSpan={7} className="muted">
                    No movies tracked yet. Request a film from Discover or click Add Movie.
                  </td>
                </tr>
              ) : (
                movies.map((m) => (
                  <tr key={m.id}>
                    <td>
                      <strong>{m.title}</strong> <span className="muted">({m.year})</span>
                      {m.file_path && (
                        <div className="mono muted" style={{ fontSize: 11 }}>
                          {m.file_path}
                        </div>
                      )}
                    </td>
                    <td>
                      <span className="badge">{m.quality_profile_id}</span>
                    </td>
                    <td>
                      <span
                        className={`badge ${
                          m.status === 'downloaded'
                            ? 'badge-emerald'
                            : m.status === 'downloading'
                              ? 'badge-amber'
                              : ''
                        }`}
                      >
                        {m.status.toUpperCase()}
                      </span>
                    </td>
                    <td>
                      {m.quality_badge ? (
                        <span className="badge badge-cyan">{m.quality_badge}</span>
                      ) : (
                        <span className="muted">—</span>
                      )}
                    </td>
                    <td className="mono">
                      {m.inode ? (
                        <span className="badge badge-emerald">
                          <Link2 size={11} />
                          {m.is_hardlink ? 'ZFS Hardlink' : 'Copied'} • inode #{m.inode}
                        </span>
                      ) : (
                        <span className="muted">—</span>
                      )}
                    </td>
                    <td className="mono">{formatBytes(m.file_size_bytes)}</td>
                    <td>
                      <div style={{ display: 'flex', gap: 6 }}>
                        <button
                          id={`btn-movie-search-${m.id}`}
                          className="btn btn-sm"
                          onClick={() => onInteractiveSearch(m)}
                        >
                          <Search size={12} /> Releases
                        </button>
                        <button
                          id={`btn-movie-del-${m.id}`}
                          className="btn btn-sm btn-danger"
                          onClick={() => onDeleteMovie(m.id)}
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

interface TvViewProps {
  series: SeriesItem[];
  episodes: EpisodeItem[];
  profiles: QualityProfile[];
  onAddSeries: (title: string, year: number, profileId: string) => void;
  onDeleteSeries: (id: string) => void;
  onSearchEpisodeReleases: (ep: EpisodeItem) => void;
}

export const TvView: React.FC<TvViewProps> = ({
  series,
  episodes,
  profiles,
  onAddSeries,
  onDeleteSeries,
  onSearchEpisodeReleases,
}) => {
  const [title, setTitle] = useState('');
  const [year, setYear] = useState(2023);
  const [profile, setProfile] = useState('any');
  const [showAdd, setShowAdd] = useState(false);

  const submit = (e: React.FormEvent) => {
    e.preventDefault();
    if (!title.trim()) return;
    onAddSeries(title.trim(), year, profile);
    setTitle('');
    setShowAdd(false);
  };

  return (
    <section>
      <div className="page-header">
        <div>
          <h1>TV Series & Episode Calendar</h1>
          <p className="page-subtitle">
            Out-of-process Sonarr micro-plugin — SxxExx & Season-Pack release matching with ZFS
            atomic hardlinks into <code>/data/media/tv</code>.
          </p>
        </div>
        <button
          id="btn-toggle-add-series"
          className="btn btn-primary"
          onClick={() => setShowAdd((v) => !v)}
        >
          <Plus size={14} /> Add Series
        </button>
      </div>

      {showAdd && (
        <form className="panel" style={{ padding: 18 }} onSubmit={submit}>
          <div className="form-grid" style={{ alignItems: 'end' }}>
            <div className="form-field">
              <label htmlFor="input-add-series-title">Series Title</label>
              <input
                id="input-add-series-title"
                className="input"
                placeholder="e.g. Cosmos Laundromat or Wing It"
                value={title}
                onChange={(e) => setTitle(e.target.value)}
                required
              />
            </div>
            <div className="form-field">
              <label htmlFor="input-add-series-year">Premiere Year</label>
              <input
                id="input-add-series-year"
                type="number"
                className="input"
                value={year}
                onChange={(e) => setYear(Number(e.target.value))}
              />
            </div>
            <div className="form-field">
              <label htmlFor="select-add-series-profile">Quality Profile</label>
              <select
                id="select-add-series-profile"
                className="select"
                value={profile}
                onChange={(e) => setProfile(e.target.value)}
              >
                {profiles.map((p) => (
                  <option key={p.id} value={p.id}>
                    {p.name}
                  </option>
                ))}
              </select>
            </div>
            <button id="btn-submit-add-series" type="submit" className="btn btn-primary">
              <Tv size={14} /> Monitor & Search Seasons
            </button>
          </div>
        </form>
      )}

      <div className="panel">
        <div className="panel-header">
          <h2 className="panel-title">Monitored Series ({series.length})</h2>
          <span className="muted mono">zenarr/tv/series</span>
        </div>
        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>Series</th>
                <th>Profile</th>
                <th>EpisodesOnDisk</th>
                <th>Status</th>
                <th>Actions</th>
              </tr>
            </thead>
            <tbody>
              {series.length === 0 ? (
                <tr>
                  <td colSpan={5} className="muted">
                    No TV series tracked yet. Request a series from Discover or click Add Series.
                  </td>
                </tr>
              ) : (
                series.map((s) => (
                  <tr key={s.id}>
                    <td>
                      <strong>{s.title}</strong> <span className="muted">({s.year})</span>
                    </td>
                    <td>
                      <span className="badge">{s.quality_profile_id}</span>
                    </td>
                    <td className="mono">
                      <span
                        className={`badge ${
                          s.downloaded_count === s.episode_count && s.episode_count > 0
                            ? 'badge-emerald'
                            : 'badge-amber'
                        }`}
                      >
                        <HardDrive size={11} /> {s.downloaded_count} / {s.episode_count}
                      </span>
                    </td>
                    <td className="mono">{s.status.toUpperCase()}</td>
                    <td>
                      <button
                        id={`btn-series-del-${s.id}`}
                        className="btn btn-sm btn-danger"
                        onClick={() => onDeleteSeries(s.id)}
                      >
                        <Trash2 size={12} /> Remove
                      </button>
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </div>

      <div className="panel">
        <div className="panel-header">
          <h2 className="panel-title">Episodes & Air-Date Schedule ({episodes.length})</h2>
          <span className="muted mono">zenarr/tv/episodes</span>
        </div>
        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>Series</th>
                <th>Code</th>
                <th>Episode Title</th>
                <th>Air Date</th>
                <th>Status</th>
                <th>ZFS Hardlink / Inode</th>
                <th>Search</th>
              </tr>
            </thead>
            <tbody>
              {episodes.length === 0 ? (
                <tr>
                  <td colSpan={7} className="muted">
                    Episodes appear automatically once a series is added.
                  </td>
                </tr>
              ) : (
                episodes.map((ep) => (
                  <tr key={ep.id}>
                    <td>
                      <strong>{ep.series_title}</strong>
                    </td>
                    <td className="mono">
                      S{String(ep.season_number).padStart(2, '0')}E
                      {String(ep.episode_number).padStart(2, '0')}
                    </td>
                    <td>
                      {ep.title}
                      {ep.file_path && (
                        <div className="mono muted" style={{ fontSize: 11 }}>
                          {ep.file_path}
                        </div>
                      )}
                    </td>
                    <td className="mono muted">{ep.air_date ?? 'TBA'}</td>
                    <td>
                      <span
                        className={`badge ${
                          ep.status === 'downloaded'
                            ? 'badge-emerald'
                            : ep.status === 'downloading'
                              ? 'badge-amber'
                              : ''
                        }`}
                      >
                        {ep.status.toUpperCase()}
                      </span>
                    </td>
                    <td className="mono">
                      {ep.inode ? (
                        <span className="badge badge-emerald">
                          <Link2 size={11} />
                          {ep.is_hardlink ? 'ZFS Hardlink' : 'Copied'} • #{ep.inode}
                        </span>
                      ) : (
                        <span className="muted">—</span>
                      )}
                    </td>
                    <td>
                      <button
                        id={`btn-ep-search-${ep.id}`}
                        className="btn btn-sm"
                        onClick={() => onSearchEpisodeReleases(ep)}
                      >
                        <Search size={12} /> Releases
                      </button>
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
