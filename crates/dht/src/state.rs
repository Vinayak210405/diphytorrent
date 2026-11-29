//! Saving the routing table between runs.
//!
//! Starting from saved nodes gets us back into the DHT in a second or two,
//! even when the well-known bootstrap routers are slow, down or blocked.
//! Keeping the same node id also keeps us "close" to the same info hashes,
//! which is what other nodes expect.
//!
//! File format (bencoded): `{"id": <20 bytes>, "nodes": <compact IPv4 node
//! infos>, "nodes6": <compact IPv6 node infos>}`.

use bencode::Value;
use std::collections::BTreeMap;
use std::io;
use std::path::Path;

use crate::id::NodeId;
use crate::krpc::{NodeInfo, decode_addr, encode_nodes, usable_addr};

/// Most nodes loaded per address family.
const MAX_SAVED_NODES: usize = 400;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SavedState {
    pub id: NodeId,
    pub nodes: Vec<NodeInfo>,
}

fn decode_all(b: &[u8], v6: bool, out: &mut Vec<NodeInfo>) {
    let entry = if v6 { 38 } else { 26 };
    if b.len() % entry != 0 {
        return;
    }
    for c in b.chunks_exact(entry).take(MAX_SAVED_NODES) {
        let id = NodeId::from_slice(&c[..20]).expect("20 bytes");
        if let Some(addr) = decode_addr(&c[20..]).filter(usable_addr) {
            if !out.iter().any(|n| n.addr == addr) {
                out.push(NodeInfo { id, addr });
            }
        }
    }
}

impl SavedState {
    pub fn encode(&self) -> Vec<u8> {
        let mut d = BTreeMap::new();
        d.insert(b"id".to_vec(), Value::Bytes(self.id.0.to_vec()));
        d.insert(
            b"nodes".to_vec(),
            Value::Bytes(encode_nodes(&self.nodes, false)),
        );
        d.insert(
            b"nodes6".to_vec(),
            Value::Bytes(encode_nodes(&self.nodes, true)),
        );
        bencode::encode(&Value::Dict(d))
    }

    /// `None` for anything that isn't a valid state file.
    pub fn decode(data: &[u8]) -> Option<SavedState> {
        let v = bencode::decode(data).ok()?;
        let id = v
            .get("id")
            .and_then(Value::as_bytes)
            .and_then(NodeId::from_slice)?;
        let mut nodes = Vec::new();
        if let Some(b) = v.get("nodes").and_then(Value::as_bytes) {
            decode_all(b, false, &mut nodes);
        }
        if let Some(b) = v.get("nodes6").and_then(Value::as_bytes) {
            decode_all(b, true, &mut nodes);
        }
        Some(SavedState { id, nodes })
    }

    pub fn load(path: &Path) -> Option<SavedState> {
        SavedState::decode(&std::fs::read(path).ok()?)
    }

    /// Write atomically: a crash mid-save leaves the old file intact.
    pub fn save(&self, path: &Path) -> io::Result<()> {
        if let Some(dir) = path.parent() {
            if !dir.as_os_str().is_empty() {
                std::fs::create_dir_all(dir)?;
            }
        }
        let tmp = path.with_extension("tmp");
        {
            use std::io::Write;
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(&self.encode())?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_both_families() {
        let s = SavedState {
            id: NodeId([3; 20]),
            nodes: vec![
                NodeInfo {
                    id: NodeId([1; 20]),
                    addr: "1.2.3.4:6881".parse().unwrap(),
                },
                NodeInfo {
                    id: NodeId([2; 20]),
                    addr: "[2001:db8::1]:6881".parse().unwrap(),
                },
            ],
        };
        assert_eq!(SavedState::decode(&s.encode()), Some(s.clone()));
        let dir = std::env::temp_dir().join(format!("diphy-dht-state-{}", NodeId::random()));
        let path = dir.join("sub").join("dht.dat");
        s.save(&path).unwrap();
        assert_eq!(SavedState::load(&path), Some(s));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn garbage_is_ignored() {
        assert_eq!(SavedState::decode(b""), None);
        assert_eq!(SavedState::decode(b"not bencode"), None);
        assert_eq!(SavedState::decode(b"d2:id3:abce"), None);
        // Valid id, broken node list: keep the id, drop the nodes.
        let s = SavedState::decode(b"d2:id20:abcdefghij01234567895:nodes5:xxxxxe").unwrap();
        assert!(s.nodes.is_empty());
        assert!(SavedState::load(Path::new("/definitely/not/here/dht.dat")).is_none());
    }
}
