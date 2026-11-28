# Diphytorrent

Our own BitTorrent engine, written in Rust, aiming for a µTorrent-style desktop client.

**Status:** reads `.torrent` files (v1) and asks HTTP/HTTPS trackers for peers.

## Layout

```
crates/
  bencode/   strict bencode decoder/encoder + raw-span lookup for info hashes
  core/      engine core: metainfo parsing, InfoHash, PeerId
  tracker/   tracker announces (HTTP/HTTPS; UDP later)
cli/         `diphy` command-line client
```

## Build and run (Windows / Linux / macOS)

```powershell
cargo build
cargo test
cargo run -p diphy-cli -- info path\to\file.torrent
cargo run -p diphy-cli -- info path\to\file.torrent --files
cargo run -p diphy-cli -- peers path\to\file.torrent
cargo run -p diphy-cli -- peers path\to\file.torrent --verbose --all --limit 0
```

Check the printed info hash against qBittorrent (torrent Properties → General → "Info Hash v1").

## Roadmap

1. ~~Bencode + metainfo + info hash~~
2. ~~HTTP tracker announce (compact peer list)~~
3. Peer wire protocol: handshake, bitfield, choke/unchoke, pipelined requests
4. Piece manager: rarest-first, endgame, SHA-1 verification, file mapping
5. Storage: pre-allocation, resume data
6. UDP trackers (BEP 15)
7. Magnet links (BEP 9) + DHT (BEP 5) + PEX (BEP 11)
8. µTP (BEP 29)
9. Tauri desktop app + web UI
10. BitTorrent v2 (BEP 52)

## Design notes

- **Info hash = SHA-1 of the original `info` bytes.** We never re-encode the parsed dict, because real torrents can have unsorted keys or extra fields that a re-encode would change.
- **`InfoHash` is an enum** (`V1` today), so v2's 32-byte SHA-256 hashes can be added without touching callers.
- **TLS uses rustls + `ring`**, not reqwest's default `aws-lc-rs`, which can need CMake and NASM to build on Windows.
- **Info hash goes to trackers as 20 raw bytes, percent-encoded**, never as hex. Covered by a test against a local mock tracker.
- **Path components are validated** (`..`, separators, NUL rejected) so a malicious torrent can't write outside the download folder.
