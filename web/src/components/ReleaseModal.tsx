import React from 'react';
import { Download, ShieldAlert, CheckCircle2, X } from 'lucide-react';
import type { ReleaseCandidate, ScoredRelease } from '../types';
import { formatBytes } from '../api';

interface ReleaseModalProps {
  title: string;
  loading: boolean;
  releases: ScoredRelease[];
  onClose: () => void;
  onGrab: (candidate: ReleaseCandidate) => void;
}

export const ReleaseModal: React.FC<ReleaseModalProps> = ({
  title,
  loading,
  releases,
  onClose,
  onGrab,
}) => {
  return (
    <div className="modal-backdrop" onClick={onClose}>
      <div className="modal-card" onClick={(e) => e.stopPropagation()}>
        <div className="panel-header">
          <div>
            <h2 className="panel-title">Interactive Zenoh Indexer Search — {title}</h2>
            <span className="muted mono">
              zenarr/indexer/search → custom-format profile scorer
            </span>
          </div>
          <button id="btn-close-release-modal" className="btn btn-sm" onClick={onClose}>
            <X size={15} /> Close
          </button>
        </div>
        <div className="modal-body">
          {loading ? (
            <p className="muted">Querying active Prowlarr micro-plugin over Zenoh IPC...</p>
          ) : releases.length === 0 ? (
            <p className="muted">No matching releases returned by enabled indexers.</p>
          ) : (
            <div className="table-wrap">
              <table className="data-table">
                <thead>
                  <tr>
                    <th>Release Title</th>
                    <th>Indexer</th>
                    <th>Quality</th>
                    <th>Size</th>
                    <th>Peers</th>
                    <th>Score</th>
                    <th>Action</th>
                  </tr>
                </thead>
                <tbody>
                  {releases.map((sr) => (
                    <tr key={sr.candidate.guid}>
                      <td>
                        <div style={{ fontWeight: 600 }}>{sr.candidate.title}</div>
                        {!sr.approved && (
                          <div className="mono" style={{ color: 'hsl(4, 85%, 72%)', fontSize: 11 }}>
                            {sr.rejections.join(' • ')}
                          </div>
                        )}
                      </td>
                      <td className="muted">{sr.candidate.indexer_name}</td>
                      <td>
                        <span className="badge badge-cyan">
                          {sr.candidate.parsed.quality_badge}
                        </span>
                      </td>
                      <td className="mono">{formatBytes(sr.candidate.size_bytes)}</td>
                      <td className="mono">
                        <span style={{ color: 'var(--status-emerald)' }}>
                          {sr.candidate.seeders}S
                        </span>{' '}
                        / {sr.candidate.leechers}L
                      </td>
                      <td>
                        {sr.approved ? (
                          <span className="badge badge-emerald">
                            <CheckCircle2 size={12} /> +{sr.score}
                          </span>
                        ) : (
                          <span className="badge badge-danger">
                            <ShieldAlert size={12} /> {sr.score}
                          </span>
                        )}
                      </td>
                      <td>
                        <button
                          id={`btn-grab-${sr.candidate.guid}`}
                          className="btn btn-sm btn-primary"
                          onClick={() => onGrab(sr.candidate)}
                        >
                          <Download size={13} /> Grab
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
    </div>
  );
};
