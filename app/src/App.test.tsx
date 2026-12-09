// The app's behaviour against the in-memory backend: what a user can do,
// and that each action asks the backend for exactly the right thing.

import { act, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it } from "vitest";
import { App } from "./App";
import { type MockBackend, mockBackend } from "./mock";

const DEBIAN = "1".repeat(40);
const UBUNTU = "2".repeat(40);
const PAUSED = "4".repeat(40);

async function setup(b: MockBackend = mockBackend()) {
  const user = userEvent.setup();
  render(<App backend={b} pollMs={50} />);
  await screen.findByText("debian-13.5.0-amd64-netinst.iso");
  return { b, user };
}

const row = (name: string) => screen.getByText(name).closest("tr")!;
const calls = (b: MockBackend, name: string) => b.calls.filter((c) => c.name === name);

describe("the torrent list", () => {
  it("shows every torrent with its state and numbers", async () => {
    await setup();
    const debian = row("debian-13.5.0-amd64-netinst.iso");
    expect(within(debian).getByText("755 MiB")).toBeInTheDocument();
    expect(within(debian).getByText("67.8%")).toBeInTheDocument();
    expect(within(debian).getByText("5.40 MiB/s")).toBeInTheDocument();
    expect(within(debian).getByText("45s")).toBeInTheDocument();
    expect(within(row("ubuntu-26.04.1-desktop-amd64.iso")).getByText("Seeding")).toBeInTheDocument();
    expect(within(row("Big Buck Bunny")).getByText("Getting metadata")).toBeInTheDocument();
    expect(within(row("Big Buck Bunny")).getByText("?")).toBeInTheDocument();
    expect(within(row("photos-backup")).getByText("Error")).toBeInTheDocument();
  });

  it("filters by status and by name, and sorts", async () => {
    const { user } = await setup();
    await user.click(screen.getByRole("button", { name: /^Seeding/ }));
    expect(screen.queryByText("debian-13.5.0-amd64-netinst.iso")).not.toBeInTheDocument();
    expect(screen.getByText("ubuntu-26.04.1-desktop-amd64.iso")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: /^All/ }));
    await user.type(screen.getByLabelText("Filter torrents by name"), "kernel");
    expect(screen.getAllByRole("row")).toHaveLength(2); // header + 1
    await user.clear(screen.getByLabelText("Filter torrents by name"));
    // Sort by size, largest first (click twice).
    await user.click(screen.getByRole("columnheader", { name: /Size/ }));
    await user.click(screen.getByRole("columnheader", { name: /Size/ }));
    const names = screen
      .getAllByRole("row")
      .slice(1)
      .map((r) => (r as HTMLTableRowElement).cells[0].textContent);
    expect(names[0]).toBe("ubuntu-26.04.1-desktop-amd64.iso");
    expect(names.at(-1)).toBe("Big Buck Bunny");
  });

  it("says what to do when empty", async () => {
    render(<App backend={mockBackend([])} pollMs={50} />);
    expect(await screen.findByText("No torrents yet")).toBeInTheDocument();
  });
});

describe("actions", () => {
  it("pause and resume only what makes sense, for the whole selection", async () => {
    const { b, user } = await setup();
    const pause = screen.getByRole("button", { name: "Pause" });
    const resume = screen.getByRole("button", { name: "Resume" });
    expect(pause).toBeDisabled(); // nothing selected
    await user.click(row("debian-13.5.0-amd64-netinst.iso"));
    // Ctrl-click adds the paused one to the selection.
    await user.keyboard("{Control>}");
    await user.click(row("linux-kernel-sources.tar.xz"));
    await user.keyboard("{/Control}");
    expect(pause).toBeEnabled();
    expect(resume).toBeEnabled();
    await user.click(pause);
    // Only the running one is asked to pause.
    expect(calls(b, "pause").at(-1)!.args[0]).toEqual([DEBIAN]);
    await user.click(resume);
    await waitFor(() => expect(calls(b, "resume").length).toBe(1));
    expect(new Set(calls(b, "resume")[0].args[0] as string[])).toEqual(new Set([DEBIAN, PAUSED]));
  });

  it("remove asks first, keeps files by default, and deletes only when ticked", async () => {
    const { b, user } = await setup();
    await user.click(row("ubuntu-26.04.1-desktop-amd64.iso"));
    await user.keyboard("{Delete}");
    const dialog = await screen.findByRole("dialog", { name: "Remove" });
    expect(within(dialog).getByText(/ubuntu-26.04.1/)).toBeInTheDocument();
    await user.click(within(dialog).getByRole("button", { name: "Cancel" }));
    expect(calls(b, "remove")).toHaveLength(0);

    await user.click(screen.getByRole("button", { name: /Remove/ }));
    let d = await screen.findByRole("dialog", { name: "Remove" });
    await user.click(within(d).getByRole("button", { name: "Remove" }));
    expect(calls(b, "remove")[0].args).toEqual([[UBUNTU], false]);

    await user.click(row("debian-13.5.0-amd64-netinst.iso"));
    await user.click(screen.getByRole("button", { name: /Remove/ }));
    d = await screen.findByRole("dialog", { name: "Remove" });
    await user.click(within(d).getByRole("checkbox"));
    expect(within(d).getByText(/will be deleted from disk/)).toBeInTheDocument();
    await user.click(within(d).getByRole("button", { name: "Remove and delete files" }));
    expect(calls(b, "remove")[1].args).toEqual([[DEBIAN], true]);
    await waitFor(() => expect(screen.queryByText("debian-13.5.0-amd64-netinst.iso")).not.toBeInTheDocument());
  });

  it("adds magnet links from the dialog, refusing things that aren't", async () => {
    const { b, user } = await setup();
    await user.click(screen.getByRole("button", { name: /Add magnet/ }));
    const d = await screen.findByRole("dialog", { name: "Add magnet links" });
    const box = within(d).getByLabelText("Magnet links");
    await user.type(box, "https://example.com/file.torrent");
    expect(within(d).getByText(/isn't a magnet link/)).toBeInTheDocument();
    expect(within(d).getByRole("button", { name: "Add" })).toBeDisabled();
    await user.clear(box);
    await user.type(box, "magnet:?xt=urn:btih:aaa{Enter}magnet:?xt=urn:btih:bbb");
    await user.click(within(d).getByRole("button", { name: "Add" }));
    expect(calls(b, "add")[0].args[0]).toEqual(["magnet:?xt=urn:btih:aaa", "magnet:?xt=urn:btih:bbb"]);
    expect(await screen.findByText("2 torrents added")).toBeInTheDocument();
  });

  it("pasting a magnet link anywhere adds it; pasting other text does nothing", async () => {
    const { b } = await setup();
    const paste = (text: string) => {
      const e = new Event("paste", { bubbles: true, cancelable: true }) as Event & {
        clipboardData: { getData: () => string };
      };
      e.clipboardData = { getData: () => text };
      act(() => {
        window.dispatchEvent(e);
      });
    };
    paste("just some text");
    expect(calls(b, "add")).toHaveLength(0);
    paste("  magnet:?xt=urn:btih:ccc  ");
    await waitFor(() => expect(calls(b, "add")).toHaveLength(1));
    expect(calls(b, "add")[0].args[0]).toEqual(["magnet:?xt=urn:btih:ccc"]);
  });

  it("dropped files: .torrent files are added, others explained", async () => {
    const { b } = await setup();
    act(() => b.drop(["C:\\a\\one.torrent", "C:\\a\\holiday.jpg"]));
    await waitFor(() => expect(calls(b, "add")).toHaveLength(1));
    expect(calls(b, "add")[0].args[0]).toEqual(["C:\\a\\one.torrent"]);
    expect(await screen.findByText(/Only .torrent files/)).toBeInTheDocument();
  });

  it("torrents opened from outside are reported, failures with the reason", async () => {
    const { b } = await setup();
    act(() => b.external({ added: ["x"], failed: [["D:\\bad.torrent", "invalid torrent file: truncated"]] }));
    expect(await screen.findByText("Torrent added")).toBeInTheDocument();
    expect(await screen.findByText("bad.torrent: invalid torrent file: truncated")).toBeInTheDocument();
  });

  it("Add torrent opens the file picker and adds what was picked", async () => {
    const b = mockBackend();
    b.nextPicked = ["D:\\Downloads\\one.torrent", "D:\\Downloads\\two.torrent"];
    const { user } = await setup(b);
    await user.click(screen.getByRole("button", { name: /Add torrent/ }));
    await waitFor(() => expect(calls(b, "add")).toHaveLength(1));
    expect(calls(b, "add")[0].args[0]).toEqual(b.nextPicked);
    // Cancelled picker: nothing happens.
    b.nextPicked = [];
    await user.click(screen.getByRole("button", { name: /Add torrent/ }));
    expect(calls(b, "add")).toHaveLength(1);
  });
});

describe("details", () => {
  it("shows general info, files and trackers for one torrent", async () => {
    const { b, user } = await setup();
    expect(screen.getByText("Select a torrent to see its details")).toBeInTheDocument();
    await user.click(row("debian-13.5.0-amd64-netinst.iso"));
    const pane = await screen.findByRole("region", { name: "Torrent details" });
    expect(within(pane).getByText(DEBIAN)).toBeInTheDocument();
    await user.click(within(pane).getByRole("button", { name: "Copy" }));
    expect(calls(b, "copyText")[0].args[0]).toMatch(/^magnet:\?xt=urn:btih:1{40}/);
    await user.click(within(pane).getByRole("button", { name: /Open/ }));
    expect(calls(b, "openFolder")[0].args[0]).toBe(DEBIAN);
    await user.click(within(pane).getByRole("tab", { name: /Files/ }));
    expect(within(pane).getByText("extras/readme.txt")).toBeInTheDocument();
    await user.click(within(pane).getByRole("tab", { name: /Trackers/ }));
    expect(within(pane).getByText("Working")).toBeInTheDocument();
    expect(within(pane).getByText("timed out")).toBeInTheDocument();
    // Not heard from yet: updating while the torrent runs.
    expect(within(pane).getByText("Updating…")).toBeInTheDocument();
    // Two selected: a summary instead.
    await user.keyboard("{Control>}");
    await user.click(row("photos-backup"));
    await user.keyboard("{/Control}");
    expect(await screen.findByText("2 torrents selected")).toBeInTheDocument();
  });

  it("a paused torrent's unanswered tracker isn't shown as updating", async () => {
    const { user } = await setup();
    await user.click(row("linux-kernel-sources.tar.xz"));
    const pane = await screen.findByRole("region", { name: "Torrent details" });
    await user.click(within(pane).getByRole("tab", { name: /Trackers/ }));
    expect(within(pane).getByText("udp://tracker.example.org:6969/announce")).toBeInTheDocument();
    expect(within(pane).queryByText("Updating…")).not.toBeInTheDocument();
  });

  it("a magnet still fetching its metadata says so", async () => {
    const { user } = await setup();
    await user.click(row("Big Buck Bunny"));
    const pane = await screen.findByRole("region", { name: "Torrent details" });
    expect(within(pane).getByText(/37 known, 9 tried/)).toBeInTheDocument();
    await user.click(within(pane).getByRole("tab", { name: /Files/ }));
    expect(within(pane).getByText(/arrives with the torrent's metadata/)).toBeInTheDocument();
  });
});

describe("settings", () => {
  it("validates, saves, and flags a restart only when something changed", async () => {
    const { b, user } = await setup();
    await user.click(screen.getByRole("button", { name: "Settings" }));
    let d = await screen.findByRole("dialog", { name: "Settings" });
    const peers = within(d).getByLabelText("Peers per torrent");
    await user.clear(peers);
    await user.type(peers, "0");
    expect(within(d).getByText(/between 1 and 500/)).toBeInTheDocument();
    expect(within(d).getByRole("button", { name: "Save" })).toBeDisabled();
    await user.clear(peers);
    await user.type(peers, "80");
    await user.selectOptions(within(d).getByLabelText("Encryption"), "require");
    await user.click(within(d).getByRole("button", { name: "Browse…" }));
    expect(within(d).getByLabelText("Download folder")).toHaveValue("E:\\Torrents");
    await user.click(within(d).getByRole("button", { name: "Save" }));
    const saved = calls(b, "saveSettings")[0].args[0] as { maxPeers: number; encryption: string; downloadDir: string };
    expect(saved).toMatchObject({ maxPeers: 80, encryption: "require", downloadDir: "E:\\Torrents" });
    expect(await screen.findByText(/Restart Diphytorrent to apply the new settings/)).toBeInTheDocument();

    // Saving unchanged settings: no restart message from that save.
    await user.click(screen.getByRole("button", { name: "Settings" }));
    d = await screen.findByRole("dialog", { name: "Settings" });
    await user.click(within(d).getByRole("button", { name: "Save" }));
    expect(await screen.findByText("Settings saved")).toBeInTheDocument();
  });

  it("Escape closes a dialog without saving", async () => {
    const { b, user } = await setup();
    await user.click(screen.getByRole("button", { name: "Settings" }));
    await screen.findByRole("dialog", { name: "Settings" });
    fireEvent.keyDown(window, { key: "Escape" });
    await waitFor(() => expect(screen.queryByRole("dialog")).not.toBeInTheDocument());
    expect(calls(b, "saveSettings")).toHaveLength(0);
  });
});

describe("keyboard", () => {
  it("Ctrl+A selects everything visible; Delete then offers to remove all of it", async () => {
    const { user } = await setup();
    await user.click(row("Big Buck Bunny"));
    await user.keyboard("{Control>}a{/Control}");
    await user.keyboard("{Delete}");
    const d = await screen.findByRole("dialog", { name: "Remove" });
    expect(within(d).getByText(/Remove 5 torrents/)).toBeInTheDocument();
  });
});
