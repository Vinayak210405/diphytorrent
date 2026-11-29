//! The mainline DHT (BEP 5), over IPv4 and IPv6 (BEP 32).
//!
//! Millions of BitTorrent clients together form one distributed "phone
//! book" keyed by info hash. Each node stores which peers have the torrents
//! whose info hashes are closest to its own node id, and knows enough other
//! nodes to find whoever stores the rest. This finds peers without any
//! tracker, and is what makes magnet links work.
//!
//! Layers, bottom to top:
//! - [`id`]: 160-bit ids and XOR distance.
//! - [`krpc`]: the bencoded UDP message format.
//! - [`routing`]: the k-bucket routing table.
//! - [`token`], [`store`]: accepting announces from other nodes.
//! - [`lookup`]: the iterative search, as a pure state machine.
//! - [`node`]: the running node ([`Dht`]): socket, timers, everything else.
//! - [`state`]: saving the routing table between runs.

pub mod id;
pub mod krpc;
pub mod lookup;
pub mod node;
pub mod routing;
pub mod state;
pub mod store;
pub mod token;

pub use id::NodeId;
pub use node::{DEFAULT_ROUTERS, Dht, DhtConfig, DhtStats, LookupReport, PeerLookup};
pub use state::SavedState;
