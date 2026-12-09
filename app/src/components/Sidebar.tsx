import { type Filter, matchesFilter } from "../format";
import type { Torrent } from "../types";

const FILTERS: { id: Filter; label: string }[] = [
  { id: "all", label: "All" },
  { id: "downloading", label: "Downloading" },
  { id: "seeding", label: "Seeding" },
  { id: "completed", label: "Completed" },
  { id: "paused", label: "Paused" },
  { id: "error", label: "Errors" },
];

export function Sidebar(p: { torrents: Torrent[]; filter: Filter; onFilter: (f: Filter) => void }) {
  return (
    <nav className="sidebar" aria-label="Filters">
      <div className="sidebar-title">Status</div>
      {FILTERS.map((f) => {
        const n = p.torrents.filter((t) => matchesFilter(t, f.id)).length;
        if (f.id === "error" && n === 0) return null;
        return (
          <button
            key={f.id}
            className={`filter ${p.filter === f.id ? "active" : ""} ${f.id === "error" ? "danger" : ""}`}
            onClick={() => p.onFilter(f.id)}
            aria-current={p.filter === f.id}
          >
            <span>{f.label}</span>
            <span className="count">{n}</span>
          </button>
        );
      })}
    </nav>
  );
}
