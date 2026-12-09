import { useState } from "react";
import { canPause, formatBytes, formatRatio, stateLabel } from "../format";
import type { Details } from "../types";
import { IconFolder } from "./Icons";

type Tab = "general" | "files" | "trackers";

interface Props {
  d: Details | null;
  count: number;
  onOpenFolder: (id: string) => void;
  onCopy: (text: string, what: string) => void;
}

export function DetailsPane({ d, count, onOpenFolder, onCopy }: Props) {
  const [tab, setTab] = useState<Tab>("general");
  if (count !== 1 || !d) {
    return (
      <section className="details empty-details">
        {count > 1 ? `${count} torrents selected` : "Select a torrent to see its details"}
      </section>
    );
  }
  const t = d.torrent;
  return (
    <section className="details" aria-label="Torrent details">
      <div className="tabs" role="tablist">
        {(["general", "files", "trackers"] as Tab[]).map((x) => (
          <button key={x} role="tab" aria-selected={tab === x} className={tab === x ? "active" : ""} onClick={() => setTab(x)}>
            {x === "general" ? "General" : x === "files" ? `Files${d.files ? ` (${d.files.length})` : ""}` : `Trackers (${d.trackers.length})`}
          </button>
        ))}
      </div>
      <div className="tab-body">
        {tab === "general" && (
          <dl className="info">
            <dt>Name</dt>
            <dd>{t.name}</dd>
            <dt>Status</dt>
            <dd>
              {stateLabel(t)}
              {t.error && <div className="error-text">{t.error}</div>}
              {t.metadata && (
                <div className="muted">
                  Asking peers for the torrent's details: {t.metadata.knownPeers} known, {t.metadata.attempts} tried,{" "}
                  {t.metadata.connected} connected
                </div>
              )}
            </dd>
            <dt>Saved in</dt>
            <dd className="row">
              <span className="path">{t.saveDir}</span>
              <button className="small" onClick={() => onOpenFolder(t.id)}>
                <IconFolder size={14} /> Open
              </button>
            </dd>
            <dt>Size</dt>
            <dd>
              {t.totalBytes > 0 ? formatBytes(t.totalBytes) : "Not known yet"}
              {d.pieces !== null && d.pieceLength !== null && (
                <span className="muted">
                  {" "}
                  ({d.pieces} pieces of {formatBytes(d.pieceLength)})
                </span>
              )}
            </dd>
            <dt>Transferred</dt>
            <dd>
              {formatBytes(t.downloaded)} down, {formatBytes(t.uploaded)} up (ratio {formatRatio(t.ratio)})
            </dd>
            <dt>Peers</dt>
            <dd>
              {t.peers} connected, {t.knownPeers} known
            </dd>
            <dt>Info hash</dt>
            <dd className="mono">{t.id}</dd>
            <dt>Magnet link</dt>
            <dd className="row">
              <span className="path mono">{d.magnet}</span>
              <button className="small" onClick={() => onCopy(d.magnet, "Magnet link")}>
                Copy
              </button>
            </dd>
            {d.private && (
              <>
                <dt>Private</dt>
                <dd>Yes: trackers only (no DHT or peer exchange)</dd>
              </>
            )}
            {d.comment && (
              <>
                <dt>Comment</dt>
                <dd>{d.comment}</dd>
              </>
            )}
            <dt>Added</dt>
            <dd>{new Date(t.addedAt * 1000).toLocaleString()}</dd>
          </dl>
        )}
        {tab === "files" &&
          (d.files ? (
            <table className="sub">
              <thead>
                <tr>
                  <th>File</th>
                  <th className="num">Size</th>
                </tr>
              </thead>
              <tbody>
                {d.files.map((f) => (
                  <tr key={f.path}>
                    <td>{f.path}</td>
                    <td className="num">{formatBytes(f.size)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          ) : (
            <div className="muted pad">The file list arrives with the torrent's metadata.</div>
          ))}
        {tab === "trackers" &&
          (d.trackers.length ? (
            <table className="sub">
              <thead>
                <tr>
                  <th>Tracker</th>
                  <th>Via</th>
                  <th>Status</th>
                  <th className="num">Peers</th>
                  <th className="num">Seeds</th>
                  <th className="num">Leechers</th>
                </tr>
              </thead>
              <tbody>
                {d.trackers.map((tr) => (
                  <tr key={`${tr.url} ${tr.route}`}>
                    <td className="mono">{tr.url}</td>
                    <td>{tr.route === "ipv4" ? "IPv4" : "Default"}</td>
                    <td className={tr.status === "working" ? "ok" : tr.status === "error" ? "error-text" : "muted"}>
                      {tr.status === "working"
                        ? "Working"
                        : tr.status === "error"
                          ? tr.error
                          : canPause(d.torrent)
                            ? "Updating…"
                            : ""}
                    </td>
                    <td className="num">{tr.peers ?? ""}</td>
                    <td className="num">{tr.seeders ?? ""}</td>
                    <td className="num">{tr.leechers ?? ""}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          ) : (
            <div className="muted pad">This torrent has no trackers: its peers come from the DHT and from other peers.</div>
          ))}
      </div>
    </section>
  );
}
