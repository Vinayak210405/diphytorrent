# Diphytorrent

Our own BitTorrent engine, written in Rust, aiming for a µTorrent-style desktop client.

**Status:** downloads and seeds whole torrents (v1) on HTTP, HTTPS and UDP tracker swarms over IPv4 and IPv6, with SHA-1 verification, resume, tit-for-tat uploading, and protection against peers sending bad data.

## Layout

```
crates/
  bencode/   strict bencode decoder/encoder + raw-span lookup for info hashes
  core/      engine core: metainfo parsing, InfoHash, PeerId
  tracker/   tracker announces: HTTP/HTTPS and UDP (BEP 15)
  peer/      peer wire protocol: handshake, messages, bitfield, piece download
  engine/    engine: piece picker, storage, resume, choker, listener, swarm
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
cargo run -p diphy-cli -- download path\to\file.torrent -o D:\Downloads --seed --max-upload 512
cargo run -p diphy-cli -- seed path\to\file.torrent -o D:\Downloads --port 6881
cargo run -p diphy-cli -- download path\to\file.torrent --tracker udp://tracker.opentrackr.org:1337/announce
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
5b. ~~Uploading/seeding (unchoking peers, serving requests)~~
6. ~~UDP trackers (BEP 15)~~
7. ~~PEX (BEP 11)~~ · Magnet links (BEP 9) + DHT (BEP 5)
7b. Protocol encryption (MSE/PE)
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
- **Uploading uses tit-for-tat.** Every 10 s the choker unchokes the interested peers that are best for us (fastest to us while downloading, fastest from us while seeding), plus one optimistic slot that rotates every 30 s. Requests are validated (range, size, pieces we have), capped per peer, and served from disk within an optional upload limit.
- **Incoming connections on IPv4 and IPv6** through two explicit sockets (the IPv6 one is IPv6-only), so behaviour is the same on Windows and Linux. We read the peer's handshake before sending ours, and allow one connection per peer id.
- **UDP trackers (BEP 15)** with random transaction ids (stray replies ignored), cached connection ids, retransmits with growing timeouts, tracker error messages, IPv4/IPv6 peer formats, and BEP 41 URL data so passkey URLs work. `--tracker URL` adds extra trackers to any torrent.
- **PEX (BEP 10 + BEP 11).** Peers that advertise the extension protocol exchange lists of who they're connected to: the first update 5 s after connecting, then every minute. At most 50 added peers per message, incoming floods are ignored, and we keep at most 2000 known peers. **Private torrents never use PEX** (BEP 27).
- **One connection per peer, decided the same way on both sides.** When two peers dial each other at once, both keep the connection opened by the smaller peer id, so they never close both.
- **Listening sockets set SO_REUSEADDR on Linux/macOS,** so restarting doesn't silently move to another port while old connections sit in TIME_WAIT. (On Windows that option means something unsafe, and isn't needed.)
- **Errors never include the announce URL**, so private-tracker passkeys don't end up in logs.
- **Honest announces.** The real listening port and upload total are reported; a seed that started complete never sends `completed`.
- **Resume data is only saved after a flush**, so it never claims a piece that isn't on disk. It's written to a temp file and renamed into place.
- **File names are made safe on every OS** (`CON`, `aux.txt`, `:`, `?`, trailing dots...), so a torrent made on Linux downloads fine on Windows.
- **Path components are validated** (`..`, separators, NUL rejected) so a malicious torrent can't write outside the download folder.
