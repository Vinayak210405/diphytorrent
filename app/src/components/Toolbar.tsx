import {
  IconAdd,
  IconMagnet,
  IconPause,
  IconPlay,
  IconSearch,
  IconSettings,
  IconTrash,
} from "./Icons";

interface Props {
  canResume: boolean;
  canPause: boolean;
  canRemove: boolean;
  search: string;
  onSearch: (s: string) => void;
  onAddFiles: () => void;
  onAddMagnet: () => void;
  onResume: () => void;
  onPause: () => void;
  onRemove: () => void;
  onSettings: () => void;
}

export function Toolbar(p: Props) {
  return (
    <header className="toolbar" role="toolbar" aria-label="Actions">
      <button onClick={p.onAddFiles} title="Add torrent files (Ctrl+O)">
        <IconAdd /> <span>Add torrent</span>
      </button>
      <button onClick={p.onAddMagnet} title="Add a magnet link (Ctrl+U)">
        <IconMagnet /> <span>Add magnet</span>
      </button>
      <div className="sep" />
      <button onClick={p.onResume} disabled={!p.canResume} title="Resume">
        <IconPlay /> <span>Resume</span>
      </button>
      <button onClick={p.onPause} disabled={!p.canPause} title="Pause">
        <IconPause /> <span>Pause</span>
      </button>
      <button onClick={p.onRemove} disabled={!p.canRemove} title="Remove (Delete)">
        <IconTrash /> <span>Remove</span>
      </button>
      <div className="grow" />
      <label className="search">
        <IconSearch size={16} />
        <input
          type="search"
          placeholder="Filter torrents…"
          value={p.search}
          onChange={(e) => p.onSearch(e.target.value)}
          aria-label="Filter torrents by name"
        />
      </label>
      <button onClick={p.onSettings} title="Settings" aria-label="Settings" className="icon-only">
        <IconSettings />
      </button>
    </header>
  );
}
