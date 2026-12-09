// Everything the UI asks of the engine goes through a Backend. In the app
// it's the Tauri commands; in tests (and in a plain browser) it's a mock.

import type { AddResult, Details, GlobalStatus, Settings, Torrent } from "./types";

export interface Backend {
  list(): Promise<Torrent[]>;
  details(id: string): Promise<Details | null>;
  global(): Promise<GlobalStatus>;
  add(items: string[], paused?: boolean): Promise<AddResult>;
  pause(ids: string[]): Promise<void>;
  resume(ids: string[]): Promise<void>;
  remove(ids: string[], deleteData: boolean): Promise<void>;
  getSettings(): Promise<Settings>;
  /** Resolves to whether a restart is needed. */
  saveSettings(s: Settings): Promise<boolean>;
  openFolder(id: string): Promise<void>;
  /** File picker for .torrent files; [] if cancelled. */
  pickTorrentFiles(): Promise<string[]>;
  /** Folder picker; null if cancelled. */
  pickFolder(current: string): Promise<string | null>;
  /** Files dropped on the window, and `hovering` while dragging over it. */
  onDrop(handler: (paths: string[]) => void, hovering: (over: boolean) => void): () => void;
  /** Torrents added from outside (opened from Explorer, a magnet link). */
  onItemsAdded(handler: (r: AddResult) => void): () => void;
  copyText(text: string): Promise<void>;
}

export function inTauri(): boolean {
  return typeof window !== "undefined" && "__TAURI_INTERNALS__" in window;
}

export async function tauriBackend(): Promise<Backend> {
  const { invoke } = await import("@tauri-apps/api/core");
  const { listen } = await import("@tauri-apps/api/event");
  const { getCurrentWebview } = await import("@tauri-apps/api/webview");
  const dialog = await import("@tauri-apps/plugin-dialog");
  const unlisteners = (p: Promise<() => void>) => () => {
    p.then((f) => f());
  };
  return {
    list: () => invoke("list_torrents"),
    details: (id) => invoke("torrent_details", { id }),
    global: () => invoke("global_status"),
    add: (items, paused = false) => invoke("add_items", { items, saveDir: null, paused }),
    pause: (ids) => invoke("pause", { ids }),
    resume: (ids) => invoke("resume", { ids }),
    remove: (ids, deleteData) => invoke("remove", { ids, deleteData }),
    getSettings: () => invoke("get_settings"),
    saveSettings: (settings) => invoke("save_settings", { settings }),
    openFolder: (id) => invoke("open_torrent_folder", { id }),
    pickTorrentFiles: async () => {
      const r = await dialog.open({
        multiple: true,
        title: "Add torrent files",
        filters: [{ name: "Torrent files", extensions: ["torrent"] }],
      });
      if (!r) return [];
      return Array.isArray(r) ? r : [r];
    },
    pickFolder: async (current) => {
      const r = await dialog.open({ directory: true, defaultPath: current || undefined });
      return typeof r === "string" ? r : null;
    },
    onDrop: (handler, hovering) =>
      unlisteners(
        getCurrentWebview().onDragDropEvent((e) => {
          const p = e.payload;
          if (p.type === "over" || p.type === "enter") hovering(true);
          else if (p.type === "leave") hovering(false);
          else if (p.type === "drop") {
            hovering(false);
            handler(p.paths);
          }
        }),
      ),
    onItemsAdded: (handler) =>
      unlisteners(listen<AddResult>("items-added", (e) => handler(e.payload))),
    copyText: (text) => navigator.clipboard.writeText(text),
  };
}
