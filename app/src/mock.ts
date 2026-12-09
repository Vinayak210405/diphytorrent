// An in-memory Backend: for tests, and for working on the UI in a normal
// browser (`npm run dev`) without the engine.

import type { Backend } from "./backend";
import type { AddResult, Details, GlobalStatus, Settings, Torrent } from "./types";

const MiB = 1024 * 1024;

export function torrent(over: Partial<Torrent> = {}): Torrent {
  return {
    id: "a".repeat(40),
    name: "example.iso",
    state: "downloading",
    error: null,
    checking: null,
    totalBytes: 700 * MiB,
    haveBytes: 350 * MiB,
    progress: 0.5,
    downRate: 2 * MiB,
    upRate: 128 * 1024,
    peers: 12,
    knownPeers: 140,
    downloaded: 350 * MiB,
    uploaded: 40 * MiB,
    ratio: 40 / 700,
    etaSecs: 175,
    saveDir: "D:\\Downloads",
    addedAt: 1_765_000_000,
    metadata: null,
    ...over,
  };
}

export const sampleTorrents = (): Torrent[] => [
  torrent({
    id: "1".repeat(40),
    name: "debian-13.5.0-amd64-netinst.iso",
    totalBytes: 755 * MiB,
    haveBytes: 512 * MiB,
    progress: 512 / 755,
    downRate: 5.4 * MiB,
    etaSecs: 45,
    addedAt: 1,
  }),
  torrent({
    id: "2".repeat(40),
    name: "ubuntu-26.04.1-desktop-amd64.iso",
    state: "seeding",
    totalBytes: 6185 * MiB,
    haveBytes: 6185 * MiB,
    progress: 1,
    downRate: 0,
    upRate: 820 * 1024,
    etaSecs: null,
    uploaded: 4600 * MiB,
    ratio: 4600 / 6185,
    addedAt: 2,
  }),
  torrent({
    id: "3".repeat(40),
    name: "Big Buck Bunny",
    state: "metadata",
    totalBytes: 0,
    haveBytes: 0,
    progress: 0,
    downRate: 0,
    upRate: 0,
    peers: 0,
    etaSecs: null,
    metadata: { knownPeers: 37, attempts: 9, connected: 2 },
    addedAt: 3,
  }),
  torrent({
    id: "4".repeat(40),
    name: "linux-kernel-sources.tar.xz",
    state: "paused",
    totalBytes: 140 * MiB,
    haveBytes: 30 * MiB,
    progress: 30 / 140,
    downRate: 0,
    upRate: 0,
    peers: 0,
    etaSecs: null,
    addedAt: 4,
  }),
  torrent({
    id: "5".repeat(40),
    name: "photos-backup",
    state: "error",
    error: "Couldn't write to D:\\Backup: the disk is full",
    totalBytes: 2048 * MiB,
    haveBytes: 900 * MiB,
    progress: 900 / 2048,
    downRate: 0,
    upRate: 0,
    peers: 0,
    etaSecs: null,
    addedAt: 5,
  }),
];

export interface MockBackend extends Backend {
  torrents: Torrent[];
  settings: Settings;
  calls: { name: string; args: unknown[] }[];
  /** What the next file picker returns. */
  nextPicked: string[];
  /** Simulate a drop. */
  drop(paths: string[]): void;
  /** Simulate a torrent opened from outside. */
  external(r: AddResult): void;
}

export function mockBackend(initial: Torrent[] = sampleTorrents()): MockBackend {
  let dropHandler: ((p: string[]) => void) | null = null;
  let addedHandler: ((r: AddResult) => void) | null = null;
  const m: MockBackend = {
    torrents: initial,
    settings: {
      downloadDir: "D:\\Downloads",
      port: 6881,
      dht: true,
      encryption: "prefer",
      maxPeers: 50,
      maxUploadKib: 0,
      seed: true,
    },
    calls: [],
    nextPicked: [],
    async list() {
      return m.torrents.map((t) => ({ ...t }));
    },
    async details(id): Promise<Details | null> {
      const t = m.torrents.find((x) => x.id === id);
      if (!t) return null;
      const known = t.state !== "metadata";
      return {
        torrent: { ...t },
        files: known
          ? [
              { path: t.name, size: Math.round(t.totalBytes * 0.9) },
              { path: "extras/readme.txt", size: Math.round(t.totalBytes * 0.1) },
            ]
          : null,
        pieceLength: known ? 262144 : null,
        pieces: known ? Math.ceil(t.totalBytes / 262144) : null,
        private: false,
        comment: known ? "Debian CD from cdimage.debian.org" : null,
        magnet: `magnet:?xt=urn:btih:${t.id}&dn=${encodeURIComponent(t.name)}`,
        trackers: [
          {
            url: "http://bttracker.debian.org:6969/announce",
            route: "default",
            status: "working",
            peers: 50,
            error: null,
            seeders: 1203,
            leechers: 17,
          },
          {
            url: "udp://tracker.opentrackr.org:1337/announce",
            route: "ipv4",
            status: "error",
            peers: null,
            error: "timed out",
            seeders: null,
            leechers: null,
          },
          {
            url: "udp://tracker.example.org:6969/announce",
            route: "default",
            status: "pending",
            peers: null,
            error: null,
            seeders: null,
            leechers: null,
          },
        ],
      };
    },
    async global(): Promise<GlobalStatus> {
      return {
        port: m.settings.port,
        downRate: m.torrents.reduce((a, t) => a + t.downRate, 0),
        upRate: m.torrents.reduce((a, t) => a + t.upRate, 0),
        torrents: m.torrents.length,
        dht: m.settings.dht,
        dhtNodes: 214,
      };
    },
    async add(items, paused = false) {
      m.calls.push({ name: "add", args: [items, paused] });
      const r: AddResult = { added: [], failed: [] };
      for (const it of items) {
        if (it.startsWith("magnet:") || it.endsWith(".torrent")) {
          const id = (m.torrents.length + 10).toString(16).padStart(40, "0");
          m.torrents.push(
            torrent({ id, name: it.split(/[\\/]/).pop() ?? it, state: "starting", addedAt: 100 + m.torrents.length }),
          );
          r.added.push(id);
        } else {
          r.failed.push([it, "Not a torrent file or magnet link."]);
        }
      }
      return r;
    },
    async pause(ids) {
      m.calls.push({ name: "pause", args: [ids] });
      for (const t of m.torrents) if (ids.includes(t.id)) t.state = "paused";
    },
    async resume(ids) {
      m.calls.push({ name: "resume", args: [ids] });
      for (const t of m.torrents)
        if (ids.includes(t.id)) t.state = t.progress >= 1 ? "seeding" : "downloading";
    },
    async remove(ids, deleteData) {
      m.calls.push({ name: "remove", args: [ids, deleteData] });
      m.torrents = m.torrents.filter((t) => !ids.includes(t.id));
    },
    async getSettings() {
      return { ...m.settings };
    },
    async saveSettings(s) {
      m.calls.push({ name: "saveSettings", args: [s] });
      if (s.maxPeers < 1 || s.maxPeers > 500) throw "Peers per torrent must be between 1 and 500.";
      const changed = JSON.stringify(s) !== JSON.stringify(m.settings);
      m.settings = { ...s };
      return changed;
    },
    async openFolder(id) {
      m.calls.push({ name: "openFolder", args: [id] });
    },
    async pickTorrentFiles() {
      return m.nextPicked;
    },
    async pickFolder() {
      return "E:\\Torrents";
    },
    onDrop(handler) {
      dropHandler = handler;
      return () => (dropHandler = null);
    },
    onItemsAdded(handler) {
      addedHandler = handler;
      return () => (addedHandler = null);
    },
    async copyText(text) {
      m.calls.push({ name: "copyText", args: [text] });
    },
    drop(paths) {
      dropHandler?.(paths);
    },
    external(r) {
      addedHandler?.(r);
    },
  };
  return m;
}
