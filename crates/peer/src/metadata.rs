//! `ut_metadata` messages (BEP 9): transfer a torrent's info dictionary
//! between peers, in 16 KiB pieces.
//!
//! ```text
//! request: {"msg_type": 0, "piece": i}
//! data:    {"msg_type": 1, "piece": i, "total_size": n} <raw piece bytes>
//! reject:  {"msg_type": 2, "piece": i}
//! ```
//!
//! The data message is the only BitTorrent message with raw bytes *after*
//! a bencoded dictionary. Whoever assembles the pieces must check that
//! SHA-1 of the result equals the info hash: that's the only thing that
//! makes metadata from strangers trustworthy.

use bencode::Value;
use std::collections::BTreeMap;
use std::ops::Range;

use crate::error::PeerError;

pub const METADATA_PIECE_LEN: u64 = 16 * 1024;
/// Largest info dictionary we accept. Huge torrents (hundreds of GB with
/// small pieces) have info dicts of a few MB; 16 MiB leaves plenty of room
/// while stopping a peer from making us allocate gigabytes.
pub const MAX_METADATA_SIZE: u64 = 16 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetadataMsg {
    Request {
        piece: u32,
    },
    Data {
        piece: u32,
        total_size: u64,
        data: Vec<u8>,
    },
    Reject {
        piece: u32,
    },
}

/// Pieces in metadata of `size` bytes.
pub fn num_pieces(size: u64) -> u32 {
    size.div_ceil(METADATA_PIECE_LEN) as u32
}

/// Byte range of piece `i` in metadata of `size` bytes.
pub fn piece_range(size: u64, i: u32) -> Option<Range<usize>> {
    let start = i as u64 * METADATA_PIECE_LEN;
    if start >= size {
        return None;
    }
    let end = (start + METADATA_PIECE_LEN).min(size);
    Some(start as usize..end as usize)
}

fn dict(msg_type: i64, piece: u32) -> BTreeMap<Vec<u8>, Value> {
    let mut d = BTreeMap::new();
    d.insert(b"msg_type".to_vec(), Value::Int(msg_type));
    d.insert(b"piece".to_vec(), Value::Int(piece as i64));
    d
}

impl MetadataMsg {
    pub fn encode(&self) -> Vec<u8> {
        match self {
            MetadataMsg::Request { piece } => bencode::encode(&Value::Dict(dict(0, *piece))),
            MetadataMsg::Reject { piece } => bencode::encode(&Value::Dict(dict(2, *piece))),
            MetadataMsg::Data {
                piece,
                total_size,
                data,
            } => {
                let mut d = dict(1, *piece);
                d.insert(b"total_size".to_vec(), Value::Int(*total_size as i64));
                let mut out = bencode::encode(&Value::Dict(d));
                out.extend_from_slice(data);
                out
            }
        }
    }

    pub fn decode(payload: &[u8]) -> Result<Self, PeerError> {
        let bad = |why: &str| PeerError::Protocol(format!("ut_metadata: {why}"));
        let (v, used) = bencode::decode_prefix(payload).map_err(|e| bad(&e.to_string()))?;
        if v.as_dict().is_none() {
            return Err(bad("not a dictionary"));
        }
        let int = |k: &str| v.get(k).and_then(Value::as_int);
        let piece = int("piece")
            .and_then(|p| u32::try_from(p).ok())
            .ok_or_else(|| bad("missing or invalid piece"))?;
        match int("msg_type") {
            Some(0) => Ok(MetadataMsg::Request { piece }),
            Some(2) => Ok(MetadataMsg::Reject { piece }),
            Some(1) => {
                let total_size = int("total_size")
                    .and_then(|n| u64::try_from(n).ok())
                    .ok_or_else(|| bad("missing or invalid total_size"))?;
                let data = &payload[used..];
                if data.len() as u64 > METADATA_PIECE_LEN {
                    return Err(bad("piece larger than 16 KiB"));
                }
                Ok(MetadataMsg::Data {
                    piece,
                    total_size,
                    data: data.to_vec(),
                })
            }
            _ => Err(bad("unknown msg_type")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips() {
        for m in [
            MetadataMsg::Request { piece: 0 },
            MetadataMsg::Reject { piece: 7 },
            MetadataMsg::Data {
                piece: 3,
                total_size: 70_000,
                data: vec![0xAB; 16384],
            },
            MetadataMsg::Data {
                piece: 0,
                total_size: 1,
                // Data that looks like bencode must not confuse the decoder.
                data: b"d1:xi1ee".to_vec(),
            },
        ] {
            assert_eq!(MetadataMsg::decode(&m.encode()).unwrap(), m);
        }
    }

    #[test]
    fn bep9_examples() {
        assert_eq!(
            MetadataMsg::decode(b"d8:msg_typei0e5:piecei0ee").unwrap(),
            MetadataMsg::Request { piece: 0 }
        );
        let m =
            MetadataMsg::decode(b"d8:msg_typei1e5:piecei0e10:total_sizei34256eexxxxxxxx").unwrap();
        assert_eq!(
            m,
            MetadataMsg::Data {
                piece: 0,
                total_size: 34256,
                data: b"xxxxxxxx".to_vec()
            }
        );
    }

    #[test]
    fn rejects_bad_messages() {
        for bad in [
            &b""[..],
            b"junk",
            b"le",
            b"d8:msg_typei0ee",            // no piece
            b"d8:msg_typei9e5:piecei0ee",  // unknown type
            b"d8:msg_typei0e5:piecei-1ee", // negative piece
            b"d8:msg_typei1e5:piecei0ee",  // data without total_size
            b"d8:msg_typei1e5:piecei0e10:total_sizei-1ee",
        ] {
            assert!(
                MetadataMsg::decode(bad).is_err(),
                "{:?}",
                String::from_utf8_lossy(bad)
            );
        }
        let mut big = b"d8:msg_typei1e5:piecei0e10:total_sizei99999ee".to_vec();
        big.extend(vec![0; 16385]);
        assert!(MetadataMsg::decode(&big).is_err());
    }

    #[test]
    fn piece_math() {
        assert_eq!(num_pieces(1), 1);
        assert_eq!(num_pieces(16384), 1);
        assert_eq!(num_pieces(16385), 2);
        assert_eq!(piece_range(16385, 0), Some(0..16384));
        assert_eq!(piece_range(16385, 1), Some(16384..16385));
        assert_eq!(piece_range(16385, 2), None);
        assert_eq!(piece_range(0, 0), None);
    }
}
