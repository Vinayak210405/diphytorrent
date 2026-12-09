import { useState } from "react";
import { formatBytes, formatEta, formatPercent, formatRate, formatRatio, stateLabel } from "../format";
import type { Torrent } from "../types";

export type SortKey = "name" | "size" | "progress" | "status" | "down" | "up" | "peers" | "eta" | "ratio" | "added";

const COLUMNS: { key: SortKey; label: string; className?: string }[] = [
  { key: "name", label: "Name", className: "col-name" },
  { key: "size", label: "Size", className: "num" },
  { key: "progress", label: "Progress", className: "col-progress" },
  { key: "status", label: "Status" },
  { key: "down", label: "Down", className: "num" },
  { key: "up", label: "Up", className: "num" },
  { key: "peers", label: "Peers", className: "num" },
  { key: "eta", label: "ETA", className: "num" },
  { key: "ratio", label: "Ratio", className: "num" },
];

function sortValue(t: Torrent, k: SortKey): number | string {
  switch (k) {
    case "name":
      return t.name.toLowerCase();
    case "size":
      return t.totalBytes;
    case "progress":
      return t.progress;
    case "status":
      return stateLabel(t);
    case "down":
      return t.downRate;
    case "up":
      return t.upRate;
    case "peers":
      return t.peers;
    case "eta":
      return t.etaSecs ?? Number.MAX_SAFE_INTEGER;
    case "ratio":
      return t.ratio;
    case "added":
      return t.addedAt;
  }
}

export function sortTorrents(list: Torrent[], key: SortKey, asc: boolean): Torrent[] {
  return [...list].sort((a, b) => {
    const x = sortValue(a, key);
    const y = sortValue(b, key);
    const c = x < y ? -1 : x > y ? 1 : a.addedAt - b.addedAt;
    return asc ? c : -c;
  });
}

interface Props {
  torrents: Torrent[];
  selected: Set<string>;
  sort: { key: SortKey; asc: boolean };
  onSort: (key: SortKey) => void;
  onSelect: (ids: Set<string>) => void;
  onOpen: (id: string) => void;
  onContextMenu: (x: number, y: number) => void;
  emptyHint: React.ReactNode;
}

export function TorrentTable(p: Props) {
  const [anchor, setAnchor] = useState<string | null>(null);

  const click = (e: React.MouseEvent, id: string) => {
    if (e.shiftKey && anchor) {
      const ids = p.torrents.map((t) => t.id);
      const [a, b] = [ids.indexOf(anchor), ids.indexOf(id)].sort((x, y) => x - y);
      if (a >= 0) {
        p.onSelect(new Set(ids.slice(a, b + 1)));
        return;
      }
    }
    if (e.ctrlKey || e.metaKey) {
      const next = new Set(p.selected);
      if (next.has(id)) next.delete(id);
      else next.add(id);
      p.onSelect(next);
    } else {
      p.onSelect(new Set([id]));
    }
    setAnchor(id);
  };

  return (
    <div className="table-wrap">
      <table className="torrents" aria-label="Torrents" aria-multiselectable="true">
        <thead>
          <tr>
            {COLUMNS.map((c) => (
              <th
                key={c.key}
                className={c.className}
                onClick={() => p.onSort(c.key)}
                aria-sort={p.sort.key === c.key ? (p.sort.asc ? "ascending" : "descending") : "none"}
              >
                {c.label}
                {p.sort.key === c.key && <span className="arrow">{p.sort.asc ? " ▲" : " ▼"}</span>}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {p.torrents.map((t) => {
            const sel = p.selected.has(t.id);
            return (
              <tr
                key={t.id}
                className={`${sel ? "selected" : ""} state-${t.state}`}
                aria-selected={sel}
                onClick={(e) => click(e, t.id)}
                onDoubleClick={() => p.onOpen(t.id)}
                onContextMenu={(e) => {
                  e.preventDefault();
                  if (!p.selected.has(t.id)) p.onSelect(new Set([t.id]));
                  p.onContextMenu(e.clientX, e.clientY);
                }}
              >
                <td className="col-name" title={t.name}>
                  {t.name}
                </td>
                <td className="num">{t.totalBytes > 0 ? formatBytes(t.totalBytes) : "?"}</td>
                <td className="col-progress">
                  <div
                    className="bar"
                    role="progressbar"
                    aria-valuemin={0}
                    aria-valuemax={100}
                    aria-valuenow={Math.round(t.progress * 100)}
                  >
                    <div className="fill" style={{ width: `${Math.min(100, t.progress * 100)}%` }} />
                    <span>{formatPercent(t.progress)}</span>
                  </div>
                </td>
                <td className="status" title={t.error ?? undefined}>
                  {stateLabel(t)}
                </td>
                <td className="num">{formatRate(t.downRate)}</td>
                <td className="num">{formatRate(t.upRate)}</td>
                <td className="num">{t.peers > 0 ? t.peers : ""}</td>
                <td className="num">{t.state === "downloading" ? formatEta(t.etaSecs) : ""}</td>
                <td className="num">{formatRatio(t.ratio)}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
      {p.torrents.length === 0 && <div className="empty">{p.emptyHint}</div>}
    </div>
  );
}
