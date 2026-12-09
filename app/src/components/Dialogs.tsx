import { useEffect, useRef, useState } from "react";
import type { Settings } from "../types";

export function Modal(p: { title: string; onClose: () => void; children: React.ReactNode }) {
  useEffect(() => {
    const k = (e: KeyboardEvent) => e.key === "Escape" && p.onClose();
    window.addEventListener("keydown", k);
    return () => window.removeEventListener("keydown", k);
  }, [p]);
  return (
    <div className="backdrop" onMouseDown={(e) => e.target === e.currentTarget && p.onClose()}>
      <div className="modal" role="dialog" aria-modal="true" aria-label={p.title}>
        <h2>{p.title}</h2>
        {p.children}
      </div>
    </div>
  );
}

export function AddMagnetDialog(p: { onAdd: (links: string[]) => void; onClose: () => void }) {
  const [text, setText] = useState("");
  const ref = useRef<HTMLTextAreaElement>(null);
  useEffect(() => ref.current?.focus(), []);
  const links = text
    .split(/\s+/)
    .map((s) => s.trim())
    .filter(Boolean);
  const bad = links.filter((l) => !l.toLowerCase().startsWith("magnet:?"));
  return (
    <Modal title="Add magnet links" onClose={p.onClose}>
      <p className="muted">Paste one or more magnet links, one per line.</p>
      <textarea
        ref={ref}
        rows={5}
        value={text}
        onChange={(e) => setText(e.target.value)}
        placeholder="magnet:?xt=urn:btih:…"
        aria-label="Magnet links"
        spellCheck={false}
      />
      {bad.length > 0 && (
        <div className="error-text">
          {bad.length === 1 ? "This isn't" : `${bad.length} of these aren't`} a magnet link (they start with
          "magnet:?").
        </div>
      )}
      <div className="buttons">
        <button onClick={p.onClose}>Cancel</button>
        <button className="primary" disabled={links.length === 0 || bad.length > 0} onClick={() => p.onAdd(links)}>
          Add
        </button>
      </div>
    </Modal>
  );
}

export function RemoveDialog(p: {
  names: string[];
  onRemove: (deleteData: boolean) => void;
  onClose: () => void;
}) {
  const [deleteData, setDeleteData] = useState(false);
  const what = p.names.length === 1 ? `"${p.names[0]}"` : `${p.names.length} torrents`;
  return (
    <Modal title="Remove" onClose={p.onClose}>
      <p>Remove {what} from the list?</p>
      <label className="check">
        <input type="checkbox" checked={deleteData} onChange={(e) => setDeleteData(e.target.checked)} />
        Also delete the downloaded files
      </label>
      {deleteData && (
        <p className="error-text">
          The torrent's files will be deleted from disk. Other files in the same folders are left alone.
        </p>
      )}
      <div className="buttons">
        <button onClick={p.onClose}>Cancel</button>
        <button className={deleteData ? "danger" : "primary"} onClick={() => p.onRemove(deleteData)}>
          {deleteData ? "Remove and delete files" : "Remove"}
        </button>
      </div>
    </Modal>
  );
}

export function SettingsDialog(p: {
  initial: Settings;
  onPickFolder: (current: string) => Promise<string | null>;
  onSave: (s: Settings) => Promise<void>;
  onClose: () => void;
}) {
  const [s, setS] = useState<Settings>(p.initial);
  const [error, setError] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);
  const set = <K extends keyof Settings>(k: K, v: Settings[K]) => setS({ ...s, [k]: v });
  const num = (v: string) => (v.trim() === "" ? NaN : Number(v));
  const localError =
    !Number.isInteger(s.port) || s.port < 0 || s.port > 65535
      ? "Port must be a whole number from 0 to 65535."
      : !Number.isInteger(s.maxPeers) || s.maxPeers < 1 || s.maxPeers > 500
        ? "Peers per torrent must be between 1 and 500."
        : !Number.isInteger(s.maxUploadKib) || s.maxUploadKib < 0
          ? "Upload limit must be 0 (unlimited) or more."
          : s.downloadDir.trim() === ""
            ? "Choose a download folder."
            : null;
  const save = async () => {
    setSaving(true);
    setError(null);
    try {
      await p.onSave(s);
    } catch (e) {
      setError(String(e));
      setSaving(false);
    }
  };
  return (
    <Modal title="Settings" onClose={p.onClose}>
      <div className="form">
        <label>Download folder</label>
        <div className="row">
          <input value={s.downloadDir} onChange={(e) => set("downloadDir", e.target.value)} aria-label="Download folder" />
          <button
            onClick={async () => {
              const d = await p.onPickFolder(s.downloadDir);
              if (d) set("downloadDir", d);
            }}
          >
            Browse…
          </button>
        </div>

        <label htmlFor="port">Listening port</label>
        <input id="port" type="number" value={Number.isNaN(s.port) ? "" : s.port} onChange={(e) => set("port", num(e.target.value))} />

        <label htmlFor="enc">Encryption</label>
        <select id="enc" value={s.encryption} onChange={(e) => set("encryption", e.target.value as Settings["encryption"])}>
          <option value="prefer">Prefer encrypted (allow plain)</option>
          <option value="require">Require encryption</option>
          <option value="off">Off</option>
        </select>

        <label htmlFor="peers">Peers per torrent</label>
        <input id="peers" type="number" value={Number.isNaN(s.maxPeers) ? "" : s.maxPeers} onChange={(e) => set("maxPeers", num(e.target.value))} />

        <label htmlFor="up">Upload limit (KiB/s, 0 = none)</label>
        <input id="up" type="number" value={Number.isNaN(s.maxUploadKib) ? "" : s.maxUploadKib} onChange={(e) => set("maxUploadKib", num(e.target.value))} />

        <span />
        <label className="check">
          <input type="checkbox" checked={s.dht} onChange={(e) => set("dht", e.target.checked)} />
          Use the DHT to find peers (needed for most magnet links)
        </label>
        <span />
        <label className="check">
          <input type="checkbox" checked={s.seed} onChange={(e) => set("seed", e.target.checked)} />
          Keep seeding after a download completes
        </label>
      </div>
      <p className="muted">Changes take effect the next time Diphytorrent starts.</p>
      {(localError || error) && <div className="error-text">{localError ?? error}</div>}
      <div className="buttons">
        <button onClick={p.onClose}>Cancel</button>
        <button className="primary" disabled={!!localError || saving} onClick={save}>
          Save
        </button>
      </div>
    </Modal>
  );
}
