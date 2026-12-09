# Diphytorrent

Our own BitTorrent engine, written in Rust, aiming for a µTorrent-style desktop client.

**Status:** downloads and seeds whole torrents (v1) from `.torrent` files or magnet links, finding peers through HTTP/HTTPS/UDP trackers, the DHT and PEX, over IPv4 and IPv6, with protocol encryption, with SHA-1 verification, resume, tit-for-tat uploading, and protection against peers sending bad data.

## Layout

```
crates/
  bencode/   strict bencode decoder/encoder + raw-span lookup for info hashes
  core/      engine core: metainfo parsing, magnet links, InfoHash, PeerId
  tracker/   tracker announces: HTTP/HTTPS and UDP (BEP 15)
  peer/      peer wire protocol: handshake, messages, bitfield, PEX, ut_metadata,
             protocol encryption (MSE/PE)
  engine/    engine: piece picker, storage, resume, choker, listener, swarm,
             magnet metadata fetching
  dht/       mainline DHT (BEP 5 + BEP 32): routing table, lookups, announces
  client/    many torrents at once on one port: router, shared DHT, saved session
  api/       what the desktop app calls: JSON views, settings, friendly errors
cli/         `diphy` command-line client
app/         Diphytorrent desktop app (Tauri + React)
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

# Magnet links: always in quotes (PowerShell treats & as an operator).
cargo run -p diphy-cli -- info "magnet:?xt=urn:btih:..."
cargo run -p diphy-cli -- download "magnet:?xt=urn:btih:..." -o D:\Downloads
# DHT only, no trackers: a test that the DHT works on this network.
cargo run -p diphy-cli -- dht "magnet:?xt=urn:btih:..."
cargo run -p diphy-cli -- download path\to\file.torrent --no-dht
# Protocol encryption: prefer (default), require, or off.
cargo run -p diphy-cli -- download path\to\file.torrent --encryption require
```

A magnet download first fetches the torrent's metadata from peers and saves it as `<info hash>.torrent` in the output folder; running the same magnet link again reuses it (and resumes the data). The DHT routing table is kept in `%APPDATA%\Diphytorrent\dht.dat` (Windows) or `~/.config/diphytorrent/dht.dat`, so later runs rejoin the DHT in a second.

Check the printed info hash against qBittorrent (torrent Properties → General → "Info Hash v1").

## Desktop app

The app lives in `app/`: a React UI (`app/src`) in a Tauri window (`app/src-tauri`). It needs [Node.js](https://nodejs.org) 22 or newer as well as Rust.

```powershell
cd app
npm install
npm run tauri dev      # run it (rebuilds as you edit)
npm test               # the UI's tests
npm run tauri build    # an installer: app\src-tauri\target\release\bundle\nsis\
```

What it does: add `.torrent` files (button, Ctrl+O, drag and drop, or double-click one in Explorer once installed) and magnet links (button, Ctrl+U, paste anywhere, or click one in a browser once installed); pause, resume and remove (optionally deleting the downloaded files, and only those); per-torrent details, files and trackers; filters, search and sorting; settings for the download folder, port, DHT, encryption, peers, upload limit and seeding. All torrents share one listening port. Closing the window stops every torrent cleanly; they come back on the next start.

Its state (the torrent list, settings, the DHT table) is kept in `%APPDATA%\com.diphytorrent.app` on Windows and `~/.local/share/com.diphytorrent.app` on Linux. `npm run dev` alone opens the UI in a browser with made-up torrents, for working on the UI.

## Roadmap

1. ~~Bencode + metainfo + info hash~~
2. ~~HTTP tracker announce (compact peer list)~~
3. ~~Peer wire protocol: handshake, bitfield, choke/unchoke, pipelined requests~~
4. ~~Piece manager: rarest-first, endgame, SHA-1 verification, file mapping~~
5. ~~Storage: pre-allocation, resume data~~
5b. ~~Uploading/seeding (unchoking peers, serving requests)~~
6. ~~UDP trackers (BEP 15)~~
7. ~~PEX (BEP 11)~~ · ~~Magnet links (BEP 9) + DHT (BEP 5, BEP 32)~~
7b. ~~Protocol encryption (MSE/PE)~~
8. µTP (BEP 29)
9. ~~Tauri desktop app~~ · web UI
10. BitTorrent v2 (BEP 52)

## Design notes

- **Info hash = SHA-1 of the original `info` bytes.** We never re-encode the parsed dict, because real torrents can have unsorted keys or extra fields that a re-encode would change.
- **`InfoHash` is an enum** (`V1` today), so v2's 32-byte SHA-256 hashes can be added without touching callers.
- **TLS uses rustls + `ring`**, not reqwest's default `aws-lc-rs`, which can need CMake and NASM to build on Windows.
- **Info hash goes to trackers as 20 raw bytes, percent-encoded**, never as hex. Covered by a test against a local mock tracker.
- **Peers come from a channel (the peer pool).** Trackers, the DHT and PEX all write addresses into the same channel, so the engine doesn't care where a peer came from.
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
- **The DHT (BEP 5) runs one node per address family** (IPv4 and IPv6, BEP 32) on the same UDP port number as the TCP listener. Each node is a single task that owns its state: a 160-bucket Kademlia routing table, pending queries, lookups and the peers announced to it. Lookups ask 3 nodes at a time and stop when the 8 closest have answered; slow nodes stop blocking after ~1 s. Protections: replies must come from the address we asked (forged transaction ids are ignored); nodes enter the routing table as trusted only after answering us; one node per IP; a known id keeps its address; announce tokens are bound to the sender's IP and expire in 5-10 minutes; incoming queries are rate-limited; every list from the network is capped. Windows' "connection reset" errors on UDP sockets are ignored.
- **Magnet links (BEP 9).** Metadata is fetched from up to 12 peers at once, each attempt getting the whole info dictionary from one peer and checking its SHA-1 against the info hash, so lying peers can't slip in fake metadata. Our sessions serve metadata to others (with a request limit). The DHT handshake bit and `port` message (BEP 5) connect peers' DHT nodes to ours.
- **Private torrents (BEP 27) never use the DHT, PEX or metadata exchange.**
- **Protocol encryption (MSE/PE).** A Diffie-Hellman exchange (768-bit prime) and RC4 (first 1 KiB of keystream discarded) hide the BitTorrent protocol from traffic inspection; the info hash never crosses the wire. Default `prefer`: dial encrypted first and fall back to plaintext for peers that don't speak MSE (spotted at once when they answer with a plaintext handshake), accept both kinds of incoming connection (told apart by the first 20 bytes), and pick RC4 over plaintext when both are offered. `require` refuses plaintext both ways; `off` is plain BitTorrent. Tested against a by-the-book implementation of the spec written separately in the tests, not just against itself. It's obfuscation, not real security.
- **Errors never include the announce URL**, so private-tracker passkeys don't end up in logs.
- **Honest announces.** The real listening port and upload total are reported; a seed that started complete never sends `completed`.
- **Resume data is only saved after a flush**, so it never claims a piece that isn't on disk. It's written to a temp file and renamed into place.
- **File names are made safe on every OS** (`CON`, `aux.txt`, `:`, `?`, trailing dots...), so a torrent made on Linux downloads fine on Windows.
- **Path components are validated** (`..`, separators, NUL rejected) so a malicious torrent can't write outside the download folder.
