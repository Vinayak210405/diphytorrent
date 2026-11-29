//! The Diphytorrent client: everything above the engine.
//!
//! - [`runner`]: one torrent from start to finish (magnet metadata,
//!   trackers, DHT, the engine). The CLI uses this directly.
//! - [`Client`]: many torrents at once behind one listening port
//!   ([`router`]) and one DHT, with a saved session. The desktop app uses
//!   this.
//! - [`trackers`], [`dht`]: finding peers. [`events`]: what happened.

pub mod client;
pub mod dht;
pub mod events;
pub mod router;
pub mod runner;
pub mod state;
pub mod trackers;

pub use client::{
    Client, ClientConfig, ClientError, FileStatus, GlobalStatus, TorrentDetails, TorrentState,
    TorrentStatus, TrackerStatus,
};
pub use events::{Event, Events, Route};
pub use runner::{Context, PeerPool, RunConfig, RunResult, Source};
