# Diphytorrent

Our own BitTorrent engine, written in Rust, aiming for a µTorrent-style desktop client.

**Status:** reads `.torrent` files (v1), gets peers from HTTP/HTTPS trackers, and downloads and verifies a piece from real peers over IPv4 or IPv6.

## Layout

```
crates/
  bencode/   strict bencode decoder/encoder + raw-span lookup for info hashes
  core/      engine core: metainfo parsing, InfoHash, PeerId
  tracker/   tracker announces (HTTP/HTTPS; UDP later)
  peer/      peer wire protocol: handshake, messages, bitfield, piece download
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
cargo run -p diphy-cli -- connect path\to\file.torrent
cargo run -p diphy-cli -- connect path\to\file.torrent --piece 100 --verbose --out piece.bin
```

Check the printed info hash against qBittorrent (torrent Properties → General → "Info Hash v1").

## Roadmap

1. ~~Bencode + metainfo + info hash~~
2. ~~HTTP tracker announce (compact peer list)~~
3. ~~Peer wire protocol: handshake, bitfield, choke/unchoke, pipelined requests~~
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
- **Peers come from a channel (the peer pool).** Trackers write addresses into it today; UDP trackers, DHT and PEX will write into the same channel later.
- **IPv4 and IPv6 are treated equally.** We announce over the default route and forced over IPv4 (trackers mostly return peers of the family you reached them by), then alternate IPv4/IPv6 connection attempts.
- **The handshake records the peer's reserved bits** (DHT, extension protocol, fast) and unknown message IDs are skipped, so those features can be added without touching the core protocol code.
- **Path components are validated** (`..`, separators, NUL rejected) so a malicious torrent can't write outside the download folder.
