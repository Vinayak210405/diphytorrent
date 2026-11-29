//! Peer messages: `<4-byte big-endian length><1-byte id><payload>`.
//! A length of 0 (no id) is a keep-alive.

use crate::error::PeerError;

/// Block size every client accepts. Larger requests are often refused.
pub const BLOCK_SIZE: u32 = 16 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    KeepAlive,
    Choke,
    Unchoke,
    Interested,
    NotInterested,
    Have(u32),
    Bitfield(Vec<u8>),
    Request {
        index: u32,
        begin: u32,
        length: u32,
    },
    Piece {
        index: u32,
        begin: u32,
        data: Vec<u8>,
    },
    Cancel {
        index: u32,
        begin: u32,
        length: u32,
    },
    /// BEP 5: the peer's DHT port.
    Port(u16),
    /// BEP 10 extension protocol (message id 20). `id` 0 is the extension
    /// handshake; other ids are whatever the receiver assigned (ut_pex...).
    Extended {
        id: u8,
        payload: Vec<u8>,
    },
    /// Anything else (fast extension, ...). Kept rather than rejected so new
    /// message types never break a connection.
    Unknown {
        id: u8,
        payload: Vec<u8>,
    },
}

impl Message {
    pub fn id(&self) -> Option<u8> {
        Some(match self {
            Message::KeepAlive => return None,
            Message::Choke => 0,
            Message::Unchoke => 1,
            Message::Interested => 2,
            Message::NotInterested => 3,
            Message::Have(_) => 4,
            Message::Bitfield(_) => 5,
            Message::Request { .. } => 6,
            Message::Piece { .. } => 7,
            Message::Cancel { .. } => 8,
            Message::Port(_) => 9,
            Message::Extended { .. } => 20,
            Message::Unknown { id, .. } => *id,
        })
    }

    pub fn encode_into(&self, out: &mut Vec<u8>) {
        let start = out.len();
        out.extend_from_slice(&[0; 4]); // length placeholder
        if let Some(id) = self.id() {
            out.push(id);
        }
        match self {
            Message::Have(i) => out.extend_from_slice(&i.to_be_bytes()),
            Message::Bitfield(b) => out.extend_from_slice(b),
            Message::Request {
                index,
                begin,
                length,
            }
            | Message::Cancel {
                index,
                begin,
                length,
            } => {
                out.extend_from_slice(&index.to_be_bytes());
                out.extend_from_slice(&begin.to_be_bytes());
                out.extend_from_slice(&length.to_be_bytes());
            }
            Message::Piece { index, begin, data } => {
                out.extend_from_slice(&index.to_be_bytes());
                out.extend_from_slice(&begin.to_be_bytes());
                out.extend_from_slice(data);
            }
            Message::Port(p) => out.extend_from_slice(&p.to_be_bytes()),
            Message::Extended { id, payload } => {
                out.push(*id);
                out.extend_from_slice(payload);
            }
            Message::Unknown { payload, .. } => out.extend_from_slice(payload),
            _ => {}
        }
        let len = (out.len() - start - 4) as u32;
        out[start..start + 4].copy_from_slice(&len.to_be_bytes());
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut v = Vec::new();
        self.encode_into(&mut v);
        v
    }
}

fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_be_bytes(b[at..at + 4].try_into().expect("4 bytes"))
}

/// Try to decode one message from the front of `buf`.
///
/// Returns `Ok(None)` if more bytes are needed (TCP may split or merge
/// messages arbitrarily), or `Ok(Some((msg, consumed)))`.
/// Lengths above `max_len` are rejected *before* buffering, so a peer
/// claiming a 4 GiB message can't make us allocate it.
pub fn decode_frame(buf: &[u8], max_len: u32) -> Result<Option<(Message, usize)>, PeerError> {
    if buf.len() < 4 {
        return Ok(None);
    }
    let len = u32_at(buf, 0);
    if len > max_len {
        return Err(PeerError::FrameTooLarge { len, max: max_len });
    }
    let total = 4 + len as usize;
    if buf.len() < total {
        return Ok(None);
    }
    if len == 0 {
        return Ok(Some((Message::KeepAlive, 4)));
    }
    let id = buf[4];
    let p = &buf[5..total];
    let bad = |what: &str| {
        Err(PeerError::Protocol(format!(
            "{what} message with {} payload bytes",
            p.len()
        )))
    };
    let msg = match id {
        0..=3 if !p.is_empty() => {
            return bad(["choke", "unchoke", "interested", "not interested"][id as usize]);
        }
        0 => Message::Choke,
        1 => Message::Unchoke,
        2 => Message::Interested,
        3 => Message::NotInterested,
        4 if p.len() != 4 => return bad("have"),
        4 => Message::Have(u32_at(p, 0)),
        5 => Message::Bitfield(p.to_vec()),
        6 | 8 if p.len() != 12 => return bad(if id == 6 { "request" } else { "cancel" }),
        6 => Message::Request {
            index: u32_at(p, 0),
            begin: u32_at(p, 4),
            length: u32_at(p, 8),
        },
        8 => Message::Cancel {
            index: u32_at(p, 0),
            begin: u32_at(p, 4),
            length: u32_at(p, 8),
        },
        7 if p.len() < 8 => return bad("piece"),
        7 => Message::Piece {
            index: u32_at(p, 0),
            begin: u32_at(p, 4),
            data: p[8..].to_vec(),
        },
        9 if p.len() != 2 => return bad("port"),
        9 => Message::Port(u16::from_be_bytes([p[0], p[1]])),
        20 if p.is_empty() => return bad("extended"),
        20 => Message::Extended {
            id: p[0],
            payload: p[1..].to_vec(),
        },
        _ => Message::Unknown {
            id,
            payload: p.to_vec(),
        },
    };
    Ok(Some((msg, total)))
}

#[cfg(test)]
mod tests {
    use super::*;

    const MAX: u32 = 1 << 20;

    fn all_messages() -> Vec<Message> {
        vec![
            Message::KeepAlive,
            Message::Choke,
            Message::Unchoke,
            Message::Interested,
            Message::NotInterested,
            Message::Have(24728),
            Message::Bitfield(vec![0b1101_0000, 0b0100_0000]),
            Message::Request {
                index: 1,
                begin: 16384,
                length: 16384,
            },
            Message::Piece {
                index: 1,
                begin: 0,
                data: vec![9; 100],
            },
            Message::Cancel {
                index: 1,
                begin: 16384,
                length: 16384,
            },
            Message::Port(6881),
            Message::Extended {
                id: 0,
                payload: b"d1:md6:ut_pexi1eee".to_vec(),
            },
            Message::Unknown {
                id: 21,
                payload: b"d1:md11:ut_metadatai1eee".to_vec(),
            },
        ]
    }

    #[test]
    fn round_trip_every_message() {
        for m in all_messages() {
            let bytes = m.encode();
            let (back, used) = decode_frame(&bytes, MAX).unwrap().unwrap();
            assert_eq!(back, m);
            assert_eq!(used, bytes.len());
        }
    }

    #[test]
    fn exact_wire_bytes() {
        assert_eq!(Message::KeepAlive.encode(), [0, 0, 0, 0]);
        assert_eq!(Message::Interested.encode(), [0, 0, 0, 1, 2]);
        assert_eq!(Message::Have(258).encode(), [0, 0, 0, 5, 4, 0, 0, 1, 2]);
        assert_eq!(
            Message::Request {
                index: 1,
                begin: 2,
                length: 16384
            }
            .encode(),
            [0, 0, 0, 13, 6, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0x40, 0]
        );
    }

    #[test]
    fn partial_and_merged_frames() {
        let mut stream = Vec::new();
        for m in all_messages() {
            m.encode_into(&mut stream);
        }
        // Every possible truncation must ask for more bytes, never error.
        let first_len = Message::KeepAlive.encode().len();
        for cut in 0..first_len {
            assert!(decode_frame(&stream[..cut], MAX).unwrap().is_none());
        }
        // Decoding the merged stream yields every message in order.
        let mut at = 0;
        let mut got = Vec::new();
        while let Some((m, used)) = decode_frame(&stream[at..], MAX).unwrap() {
            got.push(m);
            at += used;
        }
        assert_eq!(at, stream.len());
        assert_eq!(got, all_messages());
    }

    #[test]
    fn rejects_oversized_before_buffering() {
        let header = [0xff, 0xff, 0xff, 0xff, 7];
        assert!(matches!(
            decode_frame(&header, MAX),
            Err(PeerError::FrameTooLarge { .. })
        ));
    }

    #[test]
    fn rejects_wrong_payload_sizes() {
        let cases: &[&[u8]] = &[
            &[0, 0, 0, 2, 0, 9],          // choke with payload
            &[0, 0, 0, 3, 4, 0, 0],       // have too short
            &[0, 0, 0, 5, 6, 0, 0, 0, 1], // request too short
            &[0, 0, 0, 5, 7, 0, 0, 0, 1], // piece without begin
            &[0, 0, 0, 2, 9, 1],          // port too short
            &[0, 0, 0, 1, 20],            // extended without an id
        ];
        for c in cases {
            assert!(
                matches!(decode_frame(c, MAX), Err(PeerError::Protocol(_))),
                "{c:?}"
            );
        }
    }
}
