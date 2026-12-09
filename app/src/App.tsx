import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { Backend } from "./backend";
import { DetailsPane } from "./components/DetailsPane";
import { AddMagnetDialog, RemoveDialog, SettingsDialog } from "./components/Dialogs";
import { IconFolder, IconPause, IconPlay, IconTrash } from "./components/Icons";
import { Sidebar } from "./components/Sidebar";
import { StatusBar } from "./components/StatusBar";
import { type SortKey, TorrentTable, sortTorrents } from "./components/TorrentTable";
import { Toolbar } from "./components/Toolbar";
import { type Filter, canPause, canResume, matchesFilter } from "./format";
import type { AddResult, Details, GlobalStatus, Settings, Torrent } from "./types";

interface Toast {
  id: number;
  text: string;
  kind: "info" | "error";
}

type Dialog =
  | { kind: "magnet" }
  | { kind: "remove"; ids: string[] }
  | { kind: "settings"; settings: Settings }
  | null;

/** Poll `fn` every `ms` (and once at once) while mounted. */
function usePoll(fn: () => void, ms: number) {
  const ref = useRef(fn);
  ref.current = fn;
  useEffect(() => {
    ref.current();
    const t = setInterval(() => ref.current(), ms);
    return () => clearInterval(t);
  }, [ms]);
}

const isMagnet = (s: string) => s.trim().toLowerCase().startsWith("magnet:?");

export function App({ backend, pollMs = 1000 }: { backend: Backend; pollMs?: number }) {
  const [torrents, setTorrents] = useState<Torrent[]>([]);
  const [global, setGlobal] = useState<GlobalStatus | null>(null);
  const [selected, setSelected] = useState<Set<string>>(new Set());
  const [details, setDetails] = useState<Details | null>(null);
  const [filter, setFilter] = useState<Filter>("all");
  const [search, setSearch] = useState("");
  const [sort, setSort] = useState<{ key: SortKey; asc: boolean }>({ key: "added", asc: true });
  const [dialog, setDialog] = useState<Dialog>(null);
  const [toasts, setToasts] = useState<Toast[]>([]);
  const [menu, setMenu] = useState<{ x: number; y: number } | null>(null);
  const [dragging, setDragging] = useState(false);
  const [restartNeeded, setRestartNeeded] = useState(false);
  const [loadError, setLoadError] = useState<string | null>(null);
  const nextToast = useRef(1);

  const toast = useCallback((text: string, kind: Toast["kind"] = "info") => {
    const id = nextToast.current++;
    setToasts((t) => [...t.slice(-3), { id, text, kind }]);
    setTimeout(() => setToasts((t) => t.filter((x) => x.id !== id)), kind === "error" ? 9000 : 4000);
  }, []);

  const refresh = useCallback(async () => {
    try {
      const list = await backend.list();
      setTorrents(list);
      setLoadError(null);
      // Forget selections of torrents that are gone.
      setSelected((s) => {
        const ids = new Set(list.map((t) => t.id));
        const kept = [...s].filter((id) => ids.has(id));
        return kept.length === s.size ? s : new Set(kept);
      });
    } catch (e) {
      setLoadError(String(e));
    }
  }, [backend]);

  const single = selected.size === 1 ? [...selected][0] : null;
  usePoll(refresh, pollMs);
  usePoll(() => {
    backend.global().then(setGlobal).catch(() => {});
  }, pollMs * 2);
  usePoll(() => {
    if (single) backend.details(single).then(setDetails).catch(() => {});
    else setDetails(null);
  }, pollMs);

  const report = useCallback(
    (r: AddResult) => {
      if (r.added.length) toast(r.added.length === 1 ? "Torrent added" : `${r.added.length} torrents added`);
      for (const [what, why] of r.failed) {
        // Magnet errors already say "magnet link"; files get their name.
        const text = what.toLowerCase().startsWith("magnet:") ? why : `${what.split(/[\\/]/).pop()}: ${why}`;
        toast(text, "error");
      }
      refresh();
    },
    [toast, refresh],
  );

  const add = useCallback(
    async (items: string[]) => {
      if (!items.length) return;
      try {
        report(await backend.add(items));
      } catch (e) {
        toast(String(e), "error");
      }
    },
    [backend, report, toast],
  );

  // Files dropped on the window, and torrents opened from outside.
  useEffect(() => {
    const offDrop = backend.onDrop(
      (paths) => {
        const torrentsOnly = paths.filter((p) => p.toLowerCase().endsWith(".torrent"));
        if (torrentsOnly.length < paths.length) toast("Only .torrent files can be added by dropping.", "error");
        add(torrentsOnly);
      },
      setDragging,
    );
    const offAdded = backend.onItemsAdded(report);
    return () => {
      offDrop();
      offAdded();
    };
  }, [backend, add, report, toast]);

  const selectedTorrents = torrents.filter((t) => selected.has(t.id));
  const act = useCallback(
    async (what: "pause" | "resume", ids: string[]) => {
      if (!ids.length) return;
      try {
        await (what === "pause" ? backend.pause(ids) : backend.resume(ids));
      } catch (e) {
        toast(String(e), "error");
      }
      refresh();
    },
    [backend, refresh, toast],
  );
  const pauseIds = selectedTorrents.filter(canPause).map((t) => t.id);
  const resumeIds = selectedTorrents.filter(canResume).map((t) => t.id);

  const addFiles = useCallback(async () => add(await backend.pickTorrentFiles()), [add, backend]);
  const openSettings = useCallback(async () => {
    try {
      setDialog({ kind: "settings", settings: await backend.getSettings() });
    } catch (e) {
      toast(String(e), "error");
    }
  }, [backend, toast]);

  // Keyboard shortcuts and pasting magnet links anywhere.
  useEffect(() => {
    const typing = (e: Event) => {
      const el = e.target as HTMLElement | null;
      return !!el && (el.tagName === "INPUT" || el.tagName === "TEXTAREA" || el.tagName === "SELECT");
    };
    const onKey = (e: KeyboardEvent) => {
      if (dialog || typing(e)) return;
      const mod = e.ctrlKey || e.metaKey;
      if (e.key === "Delete" && selected.size) {
        e.preventDefault();
        setDialog({ kind: "remove", ids: [...selected] });
      } else if (mod && e.key.toLowerCase() === "a") {
        e.preventDefault();
        setSelected(new Set(visibleIds.current));
      } else if (mod && e.key.toLowerCase() === "o") {
        e.preventDefault();
        addFiles();
      } else if (mod && e.key.toLowerCase() === "u") {
        e.preventDefault();
        setDialog({ kind: "magnet" });
      } else if (e.key === "Escape") {
        setMenu(null);
      }
    };
    const onPaste = (e: ClipboardEvent) => {
      if (dialog || typing(e)) return;
      const text = e.clipboardData?.getData("text") ?? "";
      const links = text.split(/\s+/).filter(isMagnet);
      if (links.length) {
        e.preventDefault();
        add(links);
      }
    };
    window.addEventListener("keydown", onKey);
    window.addEventListener("paste", onPaste);
    return () => {
      window.removeEventListener("keydown", onKey);
      window.removeEventListener("paste", onPaste);
    };
  }, [dialog, selected, add, addFiles]);

  const visible = useMemo(() => {
    const q = search.trim().toLowerCase();
    return sortTorrents(
      torrents.filter((t) => matchesFilter(t, filter) && (!q || t.name.toLowerCase().includes(q))),
      sort.key,
      sort.asc,
    );
  }, [torrents, filter, search, sort]);
  const visibleIds = useRef<string[]>([]);
  visibleIds.current = visible.map((t) => t.id);

  const copy = async (text: string, what: string) => {
    try {
      await backend.copyText(text);
      toast(`${what} copied`);
    } catch {
      toast("Couldn't copy to the clipboard.", "error");
    }
  };

  const openFolder = (id: string) =>
    backend.openFolder(id).catch((e: unknown) => toast(String(e), "error"));

  return (
    <div className="app" onClick={() => setMenu(null)}>
      <Toolbar
        canResume={resumeIds.length > 0}
        canPause={pauseIds.length > 0}
        canRemove={selected.size > 0}
        search={search}
        onSearch={setSearch}
        onAddFiles={addFiles}
        onAddMagnet={() => setDialog({ kind: "magnet" })}
        onResume={() => act("resume", resumeIds)}
        onPause={() => act("pause", pauseIds)}
        onRemove={() => setDialog({ kind: "remove", ids: [...selected] })}
        onSettings={openSettings}
      />
      <div className="main">
        <Sidebar torrents={torrents} filter={filter} onFilter={setFilter} />
        <div className="content">
          {loadError && <div className="banner error-text">Lost contact with the engine: {loadError}</div>}
          <TorrentTable
            torrents={visible}
            selected={selected}
            sort={sort}
            onSort={(key) => setSort((s) => ({ key, asc: s.key === key ? !s.asc : true }))}
            onSelect={setSelected}
            onOpen={openFolder}
            onContextMenu={(x, y) =>
              // Keep the menu inside the window near the edges.
              setMenu({ x: Math.min(x, window.innerWidth - 200), y: Math.min(y, window.innerHeight - 190) })
            }
            emptyHint={
              torrents.length === 0 ? (
                <>
                  <div className="big">No torrents yet</div>
                  Add a .torrent file, paste a magnet link (Ctrl+V), or drop .torrent files here.
                </>
              ) : (
                "Nothing matches this filter."
              )
            }
          />
          <DetailsPane d={details} count={selected.size} onOpenFolder={openFolder} onCopy={copy} />
        </div>
      </div>
      <StatusBar g={global} restartNeeded={restartNeeded} />

      {menu && selected.size > 0 && (
        <ul className="menu" style={{ left: menu.x, top: menu.y }} role="menu">
          <li role="menuitem" aria-disabled={!resumeIds.length} onClick={() => resumeIds.length && act("resume", resumeIds)}>
            <IconPlay size={14} /> Resume
          </li>
          <li role="menuitem" aria-disabled={!pauseIds.length} onClick={() => pauseIds.length && act("pause", pauseIds)}>
            <IconPause size={14} /> Pause
          </li>
          {single && (
            <li role="menuitem" onClick={() => openFolder(single)}>
              <IconFolder size={14} /> Open folder
            </li>
          )}
          {single && (
            <li
              role="menuitem"
              onClick={async () => {
                const d = await backend.details(single);
                if (d) copy(d.magnet, "Magnet link");
              }}
            >
              Copy magnet link
            </li>
          )}
          <li role="menuitem" className="danger" onClick={() => setDialog({ kind: "remove", ids: [...selected] })}>
            <IconTrash size={14} /> Remove…
          </li>
        </ul>
      )}

      {dragging && <div className="dropzone">Drop .torrent files to add them</div>}

      {dialog?.kind === "magnet" && (
        <AddMagnetDialog
          onClose={() => setDialog(null)}
          onAdd={(links) => {
            setDialog(null);
            add(links);
          }}
        />
      )}
      {dialog?.kind === "remove" && (
        <RemoveDialog
          names={torrents.filter((t) => dialog.ids.includes(t.id)).map((t) => t.name)}
          onClose={() => setDialog(null)}
          onRemove={async (deleteData) => {
            const ids = dialog.ids;
            setDialog(null);
            try {
              await backend.remove(ids, deleteData);
              setSelected(new Set());
              toast(ids.length === 1 ? "Torrent removed" : `${ids.length} torrents removed`);
            } catch (e) {
              toast(String(e), "error");
            }
            refresh();
          }}
        />
      )}
      {dialog?.kind === "settings" && (
        <SettingsDialog
          initial={dialog.settings}
          onClose={() => setDialog(null)}
          onPickFolder={backend.pickFolder}
          onSave={async (s) => {
            const restart = await backend.saveSettings(s);
            setDialog(null);
            if (restart) setRestartNeeded(true);
            toast(restart ? "Settings saved: restart Diphytorrent to apply them" : "Settings saved");
          }}
        />
      )}

      <div className="toasts" aria-live="polite">
        {toasts.map((t) => (
          <div key={t.id} className={`toast ${t.kind}`}>
            {t.text}
          </div>
        ))}
      </div>
    </div>
  );
}
