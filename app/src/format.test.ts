import { describe, expect, it } from "vitest";
import { canPause, canResume, formatBytes, formatEta, formatPercent, formatRate, matchesFilter, stateLabel } from "./format";
import { torrent } from "./mock";

describe("formatting", () => {
  it("bytes in binary units", () => {
    expect(formatBytes(0)).toBe("0 B");
    expect(formatBytes(1023)).toBe("1023 B");
    expect(formatBytes(1024)).toBe("1.00 KiB");
    expect(formatBytes(755 * 1024 * 1024)).toBe("755 MiB");
    expect(formatBytes(6.04 * 1024 ** 3)).toBe("6.04 GiB");
    expect(formatBytes(15.5 * 1024 ** 3)).toBe("15.5 GiB");
    expect(formatBytes(-1)).toBe("–");
    expect(formatBytes(NaN)).toBe("–");
  });

  it("rates are blank when idle", () => {
    expect(formatRate(0)).toBe("");
    expect(formatRate(0.4)).toBe("");
    expect(formatRate(5.5 * 1024 * 1024)).toBe("5.50 MiB/s");
  });

  it("ETA", () => {
    expect(formatEta(null)).toBe("∞");
    expect(formatEta(0.2)).toBe("1s");
    expect(formatEta(45)).toBe("45s");
    expect(formatEta(125)).toBe("2m 5s");
    expect(formatEta(3 * 3600 + 120)).toBe("3h 2m");
    expect(formatEta(50 * 3600)).toBe("2d 2h");
    expect(formatEta(1e9)).toBe("∞");
  });

  it("percent never rounds up to 100% early", () => {
    expect(formatPercent(0)).toBe("0%");
    expect(formatPercent(0.4237)).toBe("42.3%");
    expect(formatPercent(0.99999)).toBe("99.9%");
    expect(formatPercent(1)).toBe("100%");
  });

  it("state labels", () => {
    expect(stateLabel(torrent({ state: "checking", checking: 0.5 }))).toBe("Checking 50.0%");
    expect(stateLabel(torrent({ state: "downloading", peers: 0 }))).toBe("Finding peers");
    expect(stateLabel(torrent({ state: "downloading", peers: 3 }))).toBe("Downloading");
    expect(stateLabel(torrent({ state: "metadata" }))).toBe("Getting metadata");
  });

  it("what can be paused or resumed", () => {
    for (const s of ["paused", "error", "completed"] as const) {
      expect(canResume(torrent({ state: s }))).toBe(true);
      expect(canPause(torrent({ state: s }))).toBe(false);
    }
    for (const s of ["metadata", "starting", "checking", "downloading", "seeding"] as const) {
      expect(canPause(torrent({ state: s }))).toBe(true);
    }
  });

  it("filters", () => {
    const seed = torrent({ state: "seeding", progress: 1 });
    const meta = torrent({ state: "metadata", progress: 0 });
    expect(matchesFilter(seed, "seeding")).toBe(true);
    expect(matchesFilter(seed, "completed")).toBe(true);
    expect(matchesFilter(seed, "downloading")).toBe(false);
    expect(matchesFilter(meta, "downloading")).toBe(true);
    expect(matchesFilter(meta, "completed")).toBe(false);
  });
});
