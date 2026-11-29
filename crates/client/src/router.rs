//! One listening port for every torrent.
//!
//! An incoming peer says which torrent it wants in its handshake: plainly
//! (the info hash is in the BitTorrent handshake) or, for an encrypted
//! connection, hidden in the MSE handshake (the `req2` hash, which we
//! match against every torrent we have). The router reads just enough to
//! know, then hands the connection to that torrent's engine.

use diphy_peer::mse::{self, CRYPTO_PLAINTEXT, CRYPTO_RC4};
use diphy_peer::{Encryption, MseStream};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinSet;

pub type Incoming = (MseStream<TcpStream>, SocketAddr);

/// Handshakes in progress at once (a flood of half-open connections
/// can't tie up unbounded tasks).
const MAX_PENDING_HANDSHAKES: usize = 64;
/// Connections queued per torrent before new ones are dropped.
const QUEUE: usize = 32;

#[derive(Default)]
struct Routes(HashMap<[u8; 20], mpsc::Sender<Incoming>>);

#[derive(Debug, Default, Clone, Copy)]
pub struct RouterStats {
    pub accepted: u64,
    pub routed_plain: u64,
    pub routed_encrypted: u64,
    /// For a torrent we don't have (or have paused).
    pub unknown_torrent: u64,
    pub failed: u64,
}

pub struct Router {
    routes: Arc<Mutex<Routes>>,
    stats: Arc<Mutex<RouterStats>>,
    port: u16,
    tasks: JoinSet<()>,
}

impl Router {
    /// Start accepting on `listeners` (all on the same port).
    pub fn start(listeners: Vec<TcpListener>, policy: Encryption, timeout: Duration) -> Router {
        let port = listeners
            .first()
            .and_then(|l| l.local_addr().ok())
            .map_or(0, |a| a.port());
        let routes = Arc::new(Mutex::new(Routes::default()));
        let stats = Arc::new(Mutex::new(RouterStats::default()));
        let limit = Arc::new(Semaphore::new(MAX_PENDING_HANDSHAKES));
        let mut tasks = JoinSet::new();
        for l in listeners {
            let (routes, stats, limit) = (routes.clone(), stats.clone(), limit.clone());
            tasks.spawn(async move {
                loop {
                    let (stream, addr) = match l.accept().await {
                        Ok(c) => c,
                        Err(_) => {
                            // e.g. out of file handles: back off briefly.
                            tokio::time::sleep(Duration::from_millis(200)).await;
                            continue;
                        }
                    };
                    stats.lock().expect("stats lock").accepted += 1;
                    let Ok(permit) = limit.clone().try_acquire_owned() else {
                        continue; // too many handshakes in flight: drop it
                    };
                    let (routes, stats) = (routes.clone(), stats.clone());
                    tokio::spawn(async move {
                        let _ = stream.set_nodelay(true);
                        let r = tokio::time::timeout(
                            timeout,
                            route(stream, addr, &routes, policy, &stats),
                        )
                        .await;
                        if r.is_err() {
                            stats.lock().expect("stats lock").failed += 1;
                        }
                        drop(permit);
                    });
                }
            });
        }
        Router {
            routes,
            stats,
            port,
            tasks,
        }
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    /// Start receiving connections for `info_hash` (replacing any earlier
    /// registration).
    pub fn register(&self, info_hash: [u8; 20]) -> mpsc::Receiver<Incoming> {
        let (tx, rx) = mpsc::channel(QUEUE);
        self.routes
            .lock()
            .expect("routes lock")
            .0
            .insert(info_hash, tx);
        rx
    }

    pub fn unregister(&self, info_hash: &[u8; 20]) {
        self.routes.lock().expect("routes lock").0.remove(info_hash);
    }

    pub fn stats(&self) -> RouterStats {
        *self.stats.lock().expect("stats lock")
    }

    pub fn shutdown(&mut self) {
        self.tasks.abort_all();
    }
}

impl Drop for Router {
    fn drop(&mut self) {
        self.tasks.abort_all();
    }
}

async fn route(
    mut stream: TcpStream,
    addr: SocketAddr,
    routes: &Mutex<Routes>,
    policy: Encryption,
    stats: &Mutex<RouterStats>,
) {
    let fail = || stats.lock().expect("stats lock").failed += 1;
    let mut first = vec![0u8; 20];
    if stream.read_exact(&mut first).await.is_err() {
        return fail();
    }
    let (conn, info_hash, encrypted) = if mse::is_plaintext_start(&first) {
        if policy == Encryption::Require {
            return fail();
        }
        // The rest of the handshake: reserved bytes, then the info hash.
        first.resize(68, 0);
        if stream.read_exact(&mut first[20..]).await.is_err() {
            return fail();
        }
        let ih: [u8; 20] = first[28..48].try_into().expect("20 bytes");
        (MseStream::plain_with(stream, first), ih, false)
    } else {
        let allowed = match policy {
            Encryption::Off => return fail(),
            Encryption::Require => CRYPTO_RC4,
            Encryption::Prefer => CRYPTO_RC4 | CRYPTO_PLAINTEXT,
        };
        let hashes: Vec<[u8; 20]> = routes
            .lock()
            .expect("routes lock")
            .0
            .keys()
            .copied()
            .collect();
        match mse::respond_any(stream, first, &hashes, allowed).await {
            Ok((s, ih)) => (s, ih, true),
            Err(diphy_peer::PeerError::InfoHashMismatch) => {
                stats.lock().expect("stats lock").unknown_torrent += 1;
                return;
            }
            Err(_) => return fail(),
        }
    };
    let tx = routes
        .lock()
        .expect("routes lock")
        .0
        .get(&info_hash)
        .cloned();
    let Some(tx) = tx else {
        stats.lock().expect("stats lock").unknown_torrent += 1;
        return; // dropping the stream closes it
    };
    if tx.try_send((conn, addr)).is_ok() {
        let mut s = stats.lock().expect("stats lock");
        if encrypted {
            s.routed_encrypted += 1;
        } else {
            s.routed_plain += 1;
        }
    }
}
