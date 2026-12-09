//! What happens while a torrent runs, beyond the engine's progress
//! numbers: tracker answers, DHT lookups, magnet metadata. The CLI prints
//! these; the app shows them (e.g. tracker status in a details pane).

use diphy_core::Metainfo;
use diphy_engine::MetadataProgress;
use std::net::SocketAddr;
use std::path::PathBuf;
use tokio::sync::mpsc;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Route {
    /// Whatever the OS picks (often IPv6 when available).
    Default,
    /// Forced over IPv4 (trackers return peers of the family you reach
    /// them by, so we ask both ways).
    Ipv4,
}

#[derive(Debug, Clone)]
pub enum Event {
    TrackerOk {
        url: String,
        route: Route,
        peers: usize,
        seeders: Option<u64>,
        leechers: Option<u64>,
    },
    TrackerError {
        url: String,
        route: Route,
        error: String,
    },
    /// No HTTP/UDP trackers to ask.
    NoTrackers,
    /// The DHT wasn't bootstrapped in time; lookups go ahead anyway.
    DhtSlowBootstrap,
    DhtLookup {
        new_peers: usize,
        nodes_v4: usize,
        nodes_v6: usize,
        secs: f64,
    },
    /// Magnet link: fetching the metadata.
    Metadata(MetadataProgress),
    /// Magnet link: metadata from an earlier run was reused.
    MetadataCached { path: PathBuf },
    /// Magnet link: metadata arrived (and was saved to `saved_to`).
    MetadataReceived {
        from: SocketAddr,
        meta: Box<Metainfo>,
        saved_to: Result<PathBuf, String>,
    },
    /// The torrent turned out to be private: DHT and PEX are off for it.
    PrivateTorrent,
}

/// Where events go. Sending never fails: nobody listening is fine.
#[derive(Clone, Debug, Default)]
pub struct Events(Option<mpsc::UnboundedSender<Event>>);

impl Events {
    pub fn new() -> (Events, mpsc::UnboundedReceiver<Event>) {
        let (tx, rx) = mpsc::unbounded_channel();
        (Events(Some(tx)), rx)
    }

    /// Events that go nowhere.
    pub fn none() -> Events {
        Events(None)
    }

    pub fn emit(&self, e: Event) {
        if let Some(tx) = &self.0 {
            let _ = tx.send(e);
        }
    }
}
