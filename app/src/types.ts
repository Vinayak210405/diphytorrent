// What the Rust side sends (crates/api/src/views.rs). The Rust test
// `the_app_flow_and_its_json` pins these field names.

export type TorrentStateName =
  | "metadata"
  | "starting"
  | "checking"
  | "downloading"
  | "seeding"
  | "completed"
  | "paused"
  | "error";

export interface MetadataView {
  knownPeers: number;
  attempts: number;
  connected: number;
}

export interface Torrent {
  id: string;
  name: string;
  state: TorrentStateName;
  error: string | null;
  checking: number | null;
  totalBytes: number;
  haveBytes: number;
  progress: number;
  downRate: number;
  upRate: number;
  peers: number;
  knownPeers: number;
  downloaded: number;
  uploaded: number;
  ratio: number;
  etaSecs: number | null;
  saveDir: string;
  addedAt: number;
  metadata: MetadataView | null;
}

export interface FileView {
  path: string;
  size: number;
}

export interface TrackerView {
  url: string;
  route: "default" | "ipv4";
  /** "pending": not heard from yet. */
  status: "pending" | "working" | "error";
  peers: number | null;
  error: string | null;
  seeders: number | null;
  leechers: number | null;
}

export interface Details {
  torrent: Torrent;
  files: FileView[] | null;
  pieceLength: number | null;
  pieces: number | null;
  private: boolean;
  comment: string | null;
  magnet: string;
  trackers: TrackerView[];
}

export interface GlobalStatus {
  port: number;
  downRate: number;
  upRate: number;
  torrents: number;
  dht: boolean;
  dhtNodes: number;
}

export interface Settings {
  downloadDir: string;
  port: number;
  dht: boolean;
  encryption: "prefer" | "require" | "off";
  maxPeers: number;
  maxUploadKib: number;
  seed: boolean;
}

export interface AddResult {
  added: string[];
  /** [what, why] */
  failed: [string, string][];
}
