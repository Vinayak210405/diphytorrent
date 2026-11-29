//! KRPC: the DHT's message format (BEP 5). Every message is one bencoded
//! dictionary in one UDP datagram:
//!
//! ```text
//! query:    {"t": <tid>, "y": "q", "q": <method>, "a": {"id": <20 bytes>, ...}}
//! response: {"t": <tid>, "y": "r", "r": {"id": <20 bytes>, ...}}
//! error:    {"t": <tid>, "y": "e", "e": [<code>, <message>]}
//! ```
//!
//! The transaction id `t` is chosen by the querier and echoed back, which is
//! how a response is matched with its query.
//!
//! Node lists use "compact node info": 20-byte id + 4-byte IPv4 + 2-byte
//! port (26 bytes) in `nodes`, or 20 + 16 + 2 = 38 bytes for IPv6 in
//! `nodes6` (BEP 32). Peers in `values` are 6 (IPv4) or 18 (IPv6) bytes.
//!
//! Everything here comes from strangers on the internet, so decoding is
//! strict about types and caps every list.

use bencode::Value;
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use thiserror::Error;

use crate::id::NodeId;

/// Our client id in the `v` field: two letters + two version bytes.
pub const CLIENT_VERSION: &[u8; 4] = b"DP\x00\x01";
/// Most nodes we take from one `nodes`/`nodes6` field. Honest nodes send
/// 8; a hostile one sending many fake "closer" nodes delays lookups by one
/// timeout per fake, so don't take many more.
pub const MAX_NODES_PER_REPLY: usize = 16;
/// Most peers we take from one `values` list.
pub const MAX_VALUES_PER_REPLY: usize = 200;
const MAX_TID_LEN: usize = 32;
const MAX_TOKEN_LEN: usize = 64;

pub mod error_code {
    pub const GENERIC: i64 = 201;
    pub const SERVER: i64 = 202;
    pub const PROTOCOL: i64 = 203;
    pub const METHOD_UNKNOWN: i64 = 204;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct NodeInfo {
    pub id: NodeId,
    pub addr: SocketAddr,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Query {
    Ping,
    FindNode {
        target: NodeId,
    },
    GetPeers {
        info_hash: NodeId,
    },
    AnnouncePeer {
        info_hash: NodeId,
        port: u16,
        /// Use the UDP source port instead of `port` (for peers behind NAT).
        implied_port: bool,
        token: Vec<u8>,
    },
    /// A method we don't implement (answered with error 204).
    Unknown(Vec<u8>),
}

impl Query {
    pub fn method(&self) -> &[u8] {
        match self {
            Query::Ping => b"ping",
            Query::FindNode { .. } => b"find_node",
            Query::GetPeers { .. } => b"get_peers",
            Query::AnnouncePeer { .. } => b"announce_peer",
            Query::Unknown(m) => m,
        }
    }
}

/// Fields a response may carry; which ones depends on the query.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Response {
    pub nodes: Vec<NodeInfo>,
    pub nodes6: Vec<NodeInfo>,
    pub values: Vec<SocketAddr>,
    pub token: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Body {
    Query { id: NodeId, query: Query },
    Response { id: NodeId, r: Response },
    Error { code: i64, message: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    pub tid: Vec<u8>,
    pub body: Body,
    /// BEP 43: the sender is read-only (don't add it to routing tables).
    pub read_only: bool,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum KrpcError {
    #[error("not a KRPC message: {0}")]
    Malformed(String),
    /// A query we can identify but not serve; worth an error reply.
    #[error("bad query: {reason}")]
    BadQuery { tid: Vec<u8>, reason: String },
}

fn malformed(why: impl Into<String>) -> KrpcError {
    KrpcError::Malformed(why.into())
}

// ---- compact formats ---------------------------------------------------------

pub fn encode_addr(addr: &SocketAddr, out: &mut Vec<u8>) {
    match addr.ip() {
        IpAddr::V4(ip) => out.extend_from_slice(&ip.octets()),
        IpAddr::V6(ip) => out.extend_from_slice(&ip.octets()),
    }
    out.extend_from_slice(&addr.port().to_be_bytes());
}

/// 6 bytes = IPv4 + port, 18 bytes = IPv6 + port.
pub fn decode_addr(b: &[u8]) -> Option<SocketAddr> {
    let (ip, port) = match b.len() {
        6 => (
            IpAddr::V4(Ipv4Addr::new(b[0], b[1], b[2], b[3])),
            u16::from_be_bytes([b[4], b[5]]),
        ),
        18 => {
            let o: [u8; 16] = b[..16].try_into().ok()?;
            (
                IpAddr::V6(Ipv6Addr::from(o)),
                u16::from_be_bytes([b[16], b[17]]),
            )
        }
        _ => return None,
    };
    Some(SocketAddr::new(ip, port))
}

/// An address worth contacting: real port, unicast, not "any".
pub fn usable_addr(a: &SocketAddr) -> bool {
    let ip = a.ip();
    a.port() != 0 && !ip.is_unspecified() && !ip.is_multicast() && !is_broadcast(&ip)
}

fn is_broadcast(ip: &IpAddr) -> bool {
    matches!(ip, IpAddr::V4(v4) if v4.is_broadcast())
}

pub fn encode_nodes(nodes: &[NodeInfo], v6: bool) -> Vec<u8> {
    let mut out = Vec::new();
    for n in nodes {
        if n.addr.is_ipv6() != v6 {
            continue;
        }
        out.extend_from_slice(&n.id.0);
        encode_addr(&n.addr, &mut out);
    }
    out
}

/// Parse a `nodes` (`v6` = false) or `nodes6` field. A length that isn't a
/// whole number of entries means the field is garbage: ignore all of it.
pub fn decode_nodes(b: &[u8], v6: bool) -> Vec<NodeInfo> {
    let entry = if v6 { 38 } else { 26 };
    if b.len() % entry != 0 {
        return Vec::new();
    }
    let mut out: Vec<NodeInfo> = Vec::new();
    for c in b.chunks_exact(entry).take(MAX_NODES_PER_REPLY) {
        let id = NodeId::from_slice(&c[..20]).expect("20 bytes");
        let Some(addr) = decode_addr(&c[20..]) else {
            continue;
        };
        if usable_addr(&addr) && !out.iter().any(|n| n.addr == addr) {
            out.push(NodeInfo { id, addr });
        }
    }
    out
}

// ---- encoding ------------------------------------------------------------------

fn bytes(b: &[u8]) -> Value {
    Value::Bytes(b.to_vec())
}

impl Message {
    pub fn query(tid: Vec<u8>, id: NodeId, query: Query) -> Message {
        Message {
            tid,
            body: Body::Query { id, query },
            read_only: false,
        }
    }

    pub fn response(tid: Vec<u8>, id: NodeId, r: Response) -> Message {
        Message {
            tid,
            body: Body::Response { id, r },
            read_only: false,
        }
    }

    pub fn error(tid: Vec<u8>, code: i64, message: &str) -> Message {
        Message {
            tid,
            body: Body::Error {
                code,
                message: message.to_string(),
            },
            read_only: false,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut d = BTreeMap::new();
        d.insert(b"t".to_vec(), bytes(&self.tid));
        d.insert(b"v".to_vec(), bytes(CLIENT_VERSION));
        if self.read_only {
            d.insert(b"ro".to_vec(), Value::Int(1));
        }
        match &self.body {
            Body::Query { id, query } => {
                d.insert(b"y".to_vec(), bytes(b"q"));
                d.insert(b"q".to_vec(), bytes(query.method()));
                let mut a = BTreeMap::new();
                a.insert(b"id".to_vec(), bytes(&id.0));
                match query {
                    Query::Ping | Query::Unknown(_) => {}
                    Query::FindNode { target } => {
                        a.insert(b"target".to_vec(), bytes(&target.0));
                    }
                    Query::GetPeers { info_hash } => {
                        a.insert(b"info_hash".to_vec(), bytes(&info_hash.0));
                    }
                    Query::AnnouncePeer {
                        info_hash,
                        port,
                        implied_port,
                        token,
                    } => {
                        a.insert(b"info_hash".to_vec(), bytes(&info_hash.0));
                        a.insert(b"port".to_vec(), Value::Int(*port as i64));
                        a.insert(b"token".to_vec(), bytes(token));
                        if *implied_port {
                            a.insert(b"implied_port".to_vec(), Value::Int(1));
                        }
                    }
                }
                d.insert(b"a".to_vec(), Value::Dict(a));
            }
            Body::Response { id, r } => {
                d.insert(b"y".to_vec(), bytes(b"r"));
                let mut m = BTreeMap::new();
                m.insert(b"id".to_vec(), bytes(&id.0));
                if !r.nodes.is_empty() {
                    m.insert(
                        b"nodes".to_vec(),
                        Value::Bytes(encode_nodes(&r.nodes, false)),
                    );
                }
                if !r.nodes6.is_empty() {
                    m.insert(
                        b"nodes6".to_vec(),
                        Value::Bytes(encode_nodes(&r.nodes6, true)),
                    );
                }
                if !r.values.is_empty() {
                    let vals = r
                        .values
                        .iter()
                        .map(|a| {
                            let mut b = Vec::with_capacity(18);
                            encode_addr(a, &mut b);
                            Value::Bytes(b)
                        })
                        .collect();
                    m.insert(b"values".to_vec(), Value::List(vals));
                }
                if let Some(t) = &r.token {
                    m.insert(b"token".to_vec(), bytes(t));
                }
                d.insert(b"r".to_vec(), Value::Dict(m));
            }
            Body::Error { code, message } => {
                d.insert(b"y".to_vec(), bytes(b"e"));
                d.insert(
                    b"e".to_vec(),
                    Value::List(vec![Value::Int(*code), bytes(message.as_bytes())]),
                );
            }
        }
        bencode::encode(&Value::Dict(d))
    }

    // ---- decoding --------------------------------------------------------------

    pub fn decode(packet: &[u8]) -> Result<Message, KrpcError> {
        // Lenient about trailing bytes after the dictionary (some clients
        // pad datagrams); strict about everything inside it.
        let (v, _) = bencode::decode_prefix(packet).map_err(|e| malformed(e.to_string()))?;
        let d = v.as_dict().ok_or_else(|| malformed("not a dictionary"))?;
        let get = |k: &str| d.get(k.as_bytes());
        let tid = get("t")
            .and_then(Value::as_bytes)
            .ok_or_else(|| malformed("missing transaction id"))?;
        if tid.is_empty() || tid.len() > MAX_TID_LEN {
            return Err(malformed(format!("transaction id of {} bytes", tid.len())));
        }
        let tid = tid.to_vec();
        let read_only = get("ro").and_then(Value::as_int) == Some(1);
        let y = get("y")
            .and_then(Value::as_bytes)
            .ok_or_else(|| malformed("missing message type"))?;
        let body = match y {
            b"q" => decode_query(d, &tid)?,
            b"r" => decode_response(d)?,
            b"e" => {
                let e = get("e").and_then(Value::as_list).unwrap_or(&[]);
                let code = e
                    .first()
                    .and_then(Value::as_int)
                    .unwrap_or(error_code::GENERIC);
                let message = e
                    .get(1)
                    .and_then(Value::as_bytes)
                    .map(|b| String::from_utf8_lossy(&b[..b.len().min(200)]).into_owned())
                    .unwrap_or_default();
                Body::Error { code, message }
            }
            other => {
                return Err(malformed(format!(
                    "message type {:?}",
                    String::from_utf8_lossy(other)
                )));
            }
        };
        Ok(Message {
            tid,
            body,
            read_only,
        })
    }
}

fn id_field(d: &BTreeMap<Vec<u8>, Value>, key: &str) -> Option<NodeId> {
    d.get(key.as_bytes())
        .and_then(Value::as_bytes)
        .and_then(NodeId::from_slice)
}

fn decode_query(d: &BTreeMap<Vec<u8>, Value>, tid: &[u8]) -> Result<Body, KrpcError> {
    let bad = |why: &str| KrpcError::BadQuery {
        tid: tid.to_vec(),
        reason: why.to_string(),
    };
    let method = d
        .get(b"q".as_slice())
        .and_then(Value::as_bytes)
        .ok_or_else(|| bad("missing method"))?;
    let a = d
        .get(b"a".as_slice())
        .and_then(Value::as_dict)
        .ok_or_else(|| bad("missing arguments"))?;
    let id = id_field(a, "id").ok_or_else(|| bad("missing or invalid id"))?;
    let query = match method {
        b"ping" => Query::Ping,
        b"find_node" => Query::FindNode {
            target: id_field(a, "target").ok_or_else(|| bad("missing or invalid target"))?,
        },
        b"get_peers" => Query::GetPeers {
            info_hash: id_field(a, "info_hash")
                .ok_or_else(|| bad("missing or invalid info_hash"))?,
        },
        b"announce_peer" => {
            let info_hash =
                id_field(a, "info_hash").ok_or_else(|| bad("missing or invalid info_hash"))?;
            let implied_port = a.get(b"implied_port".as_slice()).and_then(Value::as_int) == Some(1);
            let port = match a.get(b"port".as_slice()).and_then(Value::as_int) {
                Some(p) => u16::try_from(p).map_err(|_| bad("invalid port"))?,
                None if implied_port => 0,
                None => return Err(bad("missing port")),
            };
            let token = a
                .get(b"token".as_slice())
                .and_then(Value::as_bytes)
                .ok_or_else(|| bad("missing token"))?;
            if token.len() > MAX_TOKEN_LEN {
                return Err(bad("token too long"));
            }
            Query::AnnouncePeer {
                info_hash,
                port,
                implied_port,
                token: token.to_vec(),
            }
        }
        other => Query::Unknown(other[..other.len().min(32)].to_vec()),
    };
    Ok(Body::Query { id, query })
}

fn decode_response(d: &BTreeMap<Vec<u8>, Value>) -> Result<Body, KrpcError> {
    let r = d
        .get(b"r".as_slice())
        .and_then(Value::as_dict)
        .ok_or_else(|| malformed("response without `r`"))?;
    let id = id_field(r, "id").ok_or_else(|| malformed("response without a valid id"))?;
    let field = |k: &str| r.get(k.as_bytes()).and_then(Value::as_bytes).unwrap_or(&[]);
    let nodes = decode_nodes(field("nodes"), false);
    let nodes6 = decode_nodes(field("nodes6"), true);
    let mut values: Vec<SocketAddr> = Vec::new();
    if let Some(list) = r.get(b"values".as_slice()).and_then(Value::as_list) {
        for v in list {
            if values.len() >= MAX_VALUES_PER_REPLY {
                break;
            }
            if let Some(a) = v.as_bytes().and_then(decode_addr) {
                if usable_addr(&a) && !values.contains(&a) {
                    values.push(a);
                }
            }
        }
    }
    let token = r
        .get(b"token".as_slice())
        .and_then(Value::as_bytes)
        .filter(|t| !t.is_empty() && t.len() <= MAX_TOKEN_LEN)
        .map(<[u8]>::to_vec);
    Ok(Body::Response {
        id,
        r: Response {
            nodes,
            nodes6,
            values,
            token,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(b: u8) -> NodeId {
        NodeId([b; 20])
    }

    fn round_trip(m: Message) {
        let back = Message::decode(&m.encode()).unwrap();
        assert_eq!(back, m);
    }

    #[test]
    fn queries_round_trip() {
        round_trip(Message::query(b"aa".to_vec(), id(1), Query::Ping));
        round_trip(Message::query(
            b"ab".to_vec(),
            id(1),
            Query::FindNode { target: id(2) },
        ));
        round_trip(Message::query(
            b"ac".to_vec(),
            id(1),
            Query::GetPeers { info_hash: id(3) },
        ));
        round_trip(Message::query(
            b"ad".to_vec(),
            id(1),
            Query::AnnouncePeer {
                info_hash: id(3),
                port: 6881,
                implied_port: true,
                token: b"tok".to_vec(),
            },
        ));
        let mut ro = Message::query(b"ae".to_vec(), id(1), Query::Ping);
        ro.read_only = true;
        round_trip(ro);
    }

    #[test]
    fn responses_round_trip() {
        let r = Response {
            nodes: vec![
                NodeInfo {
                    id: id(4),
                    addr: "1.2.3.4:6881".parse().unwrap(),
                },
                NodeInfo {
                    id: id(5),
                    addr: "5.6.7.8:1".parse().unwrap(),
                },
            ],
            nodes6: vec![NodeInfo {
                id: id(6),
                addr: "[2001:db8::1]:51413".parse().unwrap(),
            }],
            values: vec![
                "9.9.9.9:80".parse().unwrap(),
                "[2001:db8::2]:443".parse().unwrap(),
            ],
            token: Some(b"secret".to_vec()),
        };
        round_trip(Message::response(b"zz".to_vec(), id(9), r));
        round_trip(Message::response(
            b"zy".to_vec(),
            id(9),
            Response::default(),
        ));
        round_trip(Message::error(b"zx".to_vec(), 203, "bad token"));
    }

    #[test]
    fn decodes_a_bep5_example() {
        // Straight from BEP 5.
        let ping = b"d1:ad2:id20:abcdefghij0123456789e1:q4:ping1:t2:aa1:y1:qe";
        let m = Message::decode(ping).unwrap();
        assert_eq!(m.tid, b"aa");
        assert_eq!(
            m.body,
            Body::Query {
                id: NodeId(*b"abcdefghij0123456789"),
                query: Query::Ping
            }
        );
        let peers = b"d1:rd2:id20:abcdefghij01234567895:token8:aoeusnth6:valuesl6:axje.u6:idhtnmee1:t2:aa1:y1:re";
        let m = Message::decode(peers).unwrap();
        let Body::Response { r, .. } = m.body else {
            panic!("not a response")
        };
        assert_eq!(r.token.as_deref(), Some(b"aoeusnth".as_slice()));
        assert_eq!(r.values.len(), 2);
        let err = b"d1:eli201e23:A Generic Error Ocurrede1:t2:aa1:y1:ee";
        assert_eq!(
            Message::decode(err).unwrap().body,
            Body::Error {
                code: 201,
                message: "A Generic Error Ocurred".into()
            }
        );
    }

    #[test]
    fn bad_queries_keep_their_tid_for_the_error_reply() {
        // find_node without a target.
        let q = b"d1:ad2:id20:abcdefghij0123456789e1:q9:find_node1:t2:xy1:y1:qe";
        match Message::decode(q) {
            Err(KrpcError::BadQuery { tid, .. }) => assert_eq!(tid, b"xy"),
            other => panic!("{other:?}"),
        }
        // Short id.
        let q = b"d1:ad2:id3:abce1:q4:ping1:t2:xy1:y1:qe";
        assert!(matches!(
            Message::decode(q),
            Err(KrpcError::BadQuery { .. })
        ));
        // Announce with an out-of-range port.
        let q = b"d1:ad2:id20:abcdefghij01234567899:info_hash20:abcdefghij01234567894:porti70000e5:token1:xe1:q13:announce_peer1:t2:xy1:y1:qe";
        assert!(matches!(
            Message::decode(q),
            Err(KrpcError::BadQuery { .. })
        ));
        // Unknown methods decode (we answer them with error 204).
        let q = b"d1:ad2:id20:abcdefghij0123456789e1:q8:sample_x1:t2:xy1:y1:qe";
        assert!(matches!(
            Message::decode(q).unwrap().body,
            Body::Query {
                query: Query::Unknown(_),
                ..
            }
        ));
    }

    #[test]
    fn rejects_garbage() {
        for bad in [
            &b""[..],
            b"garbage",
            b"le",
            b"d1:y1:qe",                                        // no tid
            b"d1:t0:1:y1:qe",                                   // empty tid
            b"d1:t2:aa1:y1:xe",                                 // unknown type
            b"d1:t2:aa1:y1:re",                                 // response without r
            b"d1:rd2:id2:xxe1:t2:aa1:y1:re",                    // short id
            b"d1:t33:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa1:y1:qe", // huge tid
        ] {
            assert!(
                Message::decode(bad).is_err(),
                "{:?}",
                String::from_utf8_lossy(bad)
            );
        }
    }

    #[test]
    fn node_lists_are_defensive() {
        let mut nodes = Vec::new();
        for i in 0..100u8 {
            nodes.push(NodeInfo {
                id: id(i),
                addr: SocketAddr::from(([10, 0, 0, i], 6881)),
            });
        }
        let enc = encode_nodes(&nodes, false);
        assert_eq!(decode_nodes(&enc, false).len(), MAX_NODES_PER_REPLY);
        // Truncated list: ignored entirely.
        assert!(decode_nodes(&enc[..enc.len() - 1], false).is_empty());
        // Port 0, 0.0.0.0, multicast and duplicates are dropped.
        let junk = [
            NodeInfo {
                id: id(1),
                addr: "1.1.1.1:0".parse().unwrap(),
            },
            NodeInfo {
                id: id(2),
                addr: "0.0.0.0:1".parse().unwrap(),
            },
            NodeInfo {
                id: id(3),
                addr: "224.0.0.1:1".parse().unwrap(),
            },
            NodeInfo {
                id: id(4),
                addr: "8.8.8.8:53".parse().unwrap(),
            },
            NodeInfo {
                id: id(5),
                addr: "8.8.8.8:53".parse().unwrap(),
            },
        ];
        let got = decode_nodes(&encode_nodes(&junk, false), false);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].id, id(4));
        // IPv6 entries are skipped when encoding an IPv4 list.
        let v6 = NodeInfo {
            id: id(7),
            addr: "[2001:db8::7]:1".parse().unwrap(),
        };
        assert!(encode_nodes(&[v6], false).is_empty());
        assert_eq!(decode_nodes(&encode_nodes(&[v6], true), true), vec![v6]);
    }

    #[test]
    fn values_are_capped_and_filtered() {
        let mut list = Vec::new();
        for i in 0..300u32 {
            let ip = Ipv4Addr::from(0x0A00_0000 + i);
            let mut b = Vec::new();
            encode_addr(&SocketAddr::new(IpAddr::V4(ip), 1000), &mut b);
            list.push(Value::Bytes(b));
        }
        list.push(Value::Bytes(vec![1, 2, 3])); // wrong length
        list.push(Value::Int(5)); // wrong type
        let mut r = BTreeMap::new();
        r.insert(b"id".to_vec(), Value::Bytes(vec![1; 20]));
        r.insert(b"values".to_vec(), Value::List(list));
        let mut d = BTreeMap::new();
        d.insert(b"t".to_vec(), Value::Bytes(b"aa".to_vec()));
        d.insert(b"y".to_vec(), Value::Bytes(b"r".to_vec()));
        d.insert(b"r".to_vec(), Value::Dict(r));
        let m = Message::decode(&bencode::encode(&Value::Dict(d))).unwrap();
        let Body::Response { r, .. } = m.body else {
            panic!()
        };
        assert_eq!(r.values.len(), MAX_VALUES_PER_REPLY);
    }
}
