// How numbers are shown. Binary units (KiB, MiB, GiB), like the CLI.

import type { Torrent, TorrentStateName } from "./types";

const UNITS = ["B", "KiB", "MiB", "GiB", "TiB"];

export function formatBytes(n: number): string {
  if (!Number.isFinite(n) || n < 0) return "–";
  let v = n;
  let u = 0;
  while (v >= 1024 && u < UNITS.length - 1) {
    v /= 1024;
    u++;
  }
  if (u === 0) return `${Math.round(v)} B`;
  return `${v >= 100 ? v.toFixed(0) : v >= 10 ? v.toFixed(1) : v.toFixed(2)} ${UNITS[u]}`;
}

/** Bytes per second; blank when idle (a column full of "0 B/s" is noise). */
export function formatRate(bytesPerSec: number): string {
  if (!Number.isFinite(bytesPerSec) || bytesPerSec < 1) return "";
  return `${formatBytes(bytesPerSec)}/s`;
}

export function formatEta(secs: number | null): string {
  if (secs === null || !Number.isFinite(secs) || secs < 0) return "∞";
  if (secs < 60) return `${Math.max(1, Math.round(secs))}s`;
  const m = Math.floor(secs / 60);
  if (m < 60) return `${m}m ${Math.round(secs % 60)}s`;
  const h = Math.floor(m / 60);
  if (h < 24) return `${h}h ${m % 60}m`;
  const d = Math.floor(h / 24);
  return d > 99 ? "∞" : `${d}d ${h % 24}h`;
}

/** 0.0-1.0 to "42.3%"; never shows 100% until it really is. */
export function formatPercent(p: number): string {
  if (!Number.isFinite(p) || p <= 0) return "0%";
  if (p >= 1) return "100%";
  return `${Math.min(99.9, Math.floor(p * 1000) / 10).toFixed(1)}%`;
}

export function formatRatio(r: number): string {
  if (!Number.isFinite(r) || r < 0) return "–";
  return r.toFixed(2);
}

const LABELS: Record<TorrentStateName, string> = {
  metadata: "Getting metadata",
  starting: "Starting",
  checking: "Checking",
  downloading: "Downloading",
  seeding: "Seeding",
  completed: "Completed",
  paused: "Paused",
  error: "Error",
};

export function stateLabel(t: Torrent): string {
  if (t.state === "checking" && t.checking !== null) {
    return `Checking ${formatPercent(t.checking)}`;
  }
  if (t.state === "downloading" && t.peers === 0) return "Finding peers";
  return LABELS[t.state];
}

/** States a torrent can be resumed from / paused from. */
export const canResume = (t: Torrent) => ["paused", "error", "completed"].includes(t.state);
export const canPause = (t: Torrent) => !canResume(t);

export type Filter = "all" | "downloading" | "seeding" | "completed" | "paused" | "error";

export function matchesFilter(t: Torrent, f: Filter): boolean {
  switch (f) {
    case "all":
      return true;
    case "downloading":
      return ["metadata", "starting", "checking", "downloading"].includes(t.state);
    case "seeding":
      return t.state === "seeding";
    case "completed":
      return t.progress >= 1;
    case "paused":
      return t.state === "paused";
    case "error":
      return t.state === "error";
  }
}
