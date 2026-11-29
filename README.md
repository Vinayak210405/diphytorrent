# Diphytorrent

Our own BitTorrent engine, written in Rust, aiming for a µTorrent-style desktop client.

**Status:** downloads whole torrents (v1) from HTTP/HTTPS-tracker swarms over IPv4 and IPv6, with SHA-1 verification, resume, and protection against peers sending bad data.

## Layout

```
crates/
  bencode/   strict bencode decoder/encoder + raw-span lookup for info hashes
  core/      engine core: metainfo parsing, InfoHash, PeerId
  tracker/   tracker announces (HTTP/HTTPS; UDP later)
  peer/      peer wire protocol: handshake, messages, bitfield, piece download
  engine/    download engine: piece picker, storage, resume, swarm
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
cargo run -p diphy-cli -- download path\to\file.torrent -o D:\Downloads
cargo run -p diphy-cli -- download path\to\file.torrent -o D:\Downloads --verbose --recheck
cargo run -p diphy-cli -- connect path\to\file.torrent
cargo run -p diphy-cli -- connect path\to\file.torrent --piece 100 --verbose --out piece.bin
```

Check the printed info hash against qBittorrent (torrent Properties → General → "Info Hash v1").

## Roadmap

1. ~~Bencode + metainfo + info hash~~
2. ~~HTTP tracker announce (compact peer list)~~
3. ~~Peer wire protocol: handshake, bitfield, choke/unchoke, pipelined requests~~
4. ~~Piece manager: rarest-first, endgame, SHA-1 verification, file mapping~~
5. ~~Storage: pre-allocation, resume data~~
5b. Uploading/seeding (unchoking peers, serving requests)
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
- **Rarest first, endgame, bounded memory.** Blocks of started pieces first, then the rarest piece; in endgame, the last blocks are requested from several peers and the losers get `cancel`. At most ~64 MiB of pieces are in progress at once.
- **Bad data:** a piece sent entirely by one peer that fails SHA-1 gets that peer banned and its other blocks discarded. If several peers contributed, they go on *parole* and must each complete pieces alone, so the guilty one is found without banning innocent peers.
- **Resume data is only saved after a flush**, so it never claims a piece that isn't on disk. It's written to a temp file and renamed into place.
- **File names are made safe on every OS** (`CON`, `aux.txt`, `:`, `?`, trailing dots...), so a torrent made on Linux downloads fine on Windows.
- **Path components are validated** (`..`, separators, NUL rejected) so a malicious torrent can't write outside the download folder.
