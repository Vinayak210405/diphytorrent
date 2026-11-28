//! `.torrent` metainfo parsing (BEP 3, plus BEP 12 `announce-list`).
//!
//! All files in a torrent form one continuous byte stream, in the order they
//! are listed. Pieces are cut from that stream without regard to file
//! boundaries, so each [`FileEntry`] records its `offset` in the stream.

use bencode::Value;
use sha1::{Digest, Sha1};
use std::collections::BTreeMap;
use thiserror::Error;

use crate::hash::InfoHash;

#[derive(Debug, Error)]
pub enum MetainfoError {
    #[error(transparent)]
    Bencode(#[from] bencode::Error),
    #[error("torrent is not a dictionary")]
    NotADict,
    #[error("missing field `{0}`")]
    Missing(&'static str),
    #[error("field `{0}` has the wrong type")]
    WrongType(&'static str),
    #[error("invalid field `{field}`: {reason}")]
    Invalid { field: &'static str, reason: String },
}

type Result<T> = std::result::Result<T, MetainfoError>;

fn invalid(field: &'static str, reason: impl Into<String>) -> MetainfoError {
    MetainfoError::Invalid {
        field,
        reason: reason.into(),
    }
}

#[derive(Debug, Clone)]
pub struct Metainfo {
    /// Primary tracker URL. Optional: trackerless torrents rely on the DHT.
    pub announce: Option<String>,
    /// Tiers of tracker URLs (BEP 12). Empty if not present.
    pub announce_list: Vec<Vec<String>>,
    pub comment: Option<String>,
    pub created_by: Option<String>,
    /// Unix timestamp.
    pub creation_date: Option<i64>,
    pub info: Info,
    pub info_hash: InfoHash,
}

#[derive(Debug, Clone)]
pub struct Info {
    /// Suggested file name (single-file) or directory name (multi-file).
    pub name: String,
    /// Bytes per piece. The last piece may be shorter.
    pub piece_length: u64,
    /// SHA-1 hash of each piece, in order.
    pub pieces: Vec<[u8; 20]>,
    /// Files in stream order. A single-file torrent has one entry whose
    /// path is `[name]`.
    pub files: Vec<FileEntry>,
    /// `true` for multi-file torrents (files live under a `name` directory).
    pub multi_file: bool,
    /// BEP 27: if set, only use the trackers in the torrent (no DHT/PEX).
    pub private: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileEntry {
    /// Path components, already checked for traversal (`..`, separators).
    pub path: Vec<String>,
    pub length: u64,
    /// Byte offset of this file's first byte in the torrent's stream.
    pub offset: u64,
}

impl Info {
    pub fn total_length(&self) -> u64 {
        self.files.iter().map(|f| f.length).sum()
    }

    pub fn num_pieces(&self) -> usize {
        self.pieces.len()
    }

    /// Length of piece `index`. Every piece is `piece_length` except possibly
    /// the last one.
    pub fn piece_size(&self, index: usize) -> Option<u64> {
        if index >= self.pieces.len() {
            return None;
        }
        let start = index as u64 * self.piece_length;
        Some((self.total_length() - start).min(self.piece_length))
    }
}

impl Metainfo {
    /// Parse a `.torrent` file's bytes.
    pub fn from_bytes(data: &[u8]) -> Result<Self> {
        let root = bencode::decode(data)?;
        let dict = root.as_dict().ok_or(MetainfoError::NotADict)?;

        // Hash the info dict's ORIGINAL bytes. Re-encoding the parsed value
        // could reorder keys or drop fields and silently change the hash.
        let span =
            bencode::dict_value_span(data, b"info")?.ok_or(MetainfoError::Missing("info"))?;
        let digest: [u8; 20] = Sha1::digest(&data[span]).into();
        let info_hash = InfoHash::V1(digest);

        let info_val = dict
            .get(b"info".as_slice())
            .ok_or(MetainfoError::Missing("info"))?;
        let info = parse_info(info_val)?;

        let announce = opt_string(dict, "announce")?;
        let announce_list = match dict.get(b"announce-list".as_slice()) {
            None => Vec::new(),
            Some(v) => parse_announce_list(v)?,
        };

        Ok(Metainfo {
            announce,
            announce_list,
            comment: opt_string(dict, "comment")?,
            created_by: opt_string(dict, "created by")?,
            creation_date: dict
                .get(b"creation date".as_slice())
                .and_then(Value::as_int),
            info,
            info_hash,
        })
    }

    /// All tracker URLs, tiers flattened, duplicates removed, `announce` first.
    pub fn trackers(&self) -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        let all = self
            .announce
            .iter()
            .chain(self.announce_list.iter().flatten());
        for url in all {
            if !out.contains(url) {
                out.push(url.clone());
            }
        }
        out
    }
}

fn opt_string(dict: &BTreeMap<Vec<u8>, Value>, key: &'static str) -> Result<Option<String>> {
    match dict.get(key.as_bytes()) {
        None => Ok(None),
        Some(Value::Bytes(b)) => Ok(Some(String::from_utf8_lossy(b).into_owned())),
        Some(_) => Err(MetainfoError::WrongType(key)),
    }
}

fn parse_announce_list(v: &Value) -> Result<Vec<Vec<String>>> {
    const F: &str = "announce-list";
    let tiers = v.as_list().ok_or(MetainfoError::WrongType(F))?;
    let mut out = Vec::new();
    for tier in tiers {
        let urls = tier.as_list().ok_or(MetainfoError::WrongType(F))?;
        let tier: Vec<String> = urls
            .iter()
            .map(|u| {
                u.as_bytes()
                    .map(|b| String::from_utf8_lossy(b).into_owned())
                    .ok_or(MetainfoError::WrongType(F))
            })
            .collect::<Result<_>>()?;
        if !tier.is_empty() {
            out.push(tier);
        }
    }
    Ok(out)
}

fn get_u64(dict: &BTreeMap<Vec<u8>, Value>, key: &'static str) -> Result<u64> {
    let v = dict
        .get(key.as_bytes())
        .ok_or(MetainfoError::Missing(key))?;
    let i = v.as_int().ok_or(MetainfoError::WrongType(key))?;
    u64::try_from(i).map_err(|_| invalid(key, format!("negative value {i}")))
}

/// Prefer the `<key>.utf-8` variant some clients add; fall back to `<key>`.
fn utf8_variant<'a>(dict: &'a BTreeMap<Vec<u8>, Value>, key: &str) -> Option<&'a Value> {
    dict.get(format!("{key}.utf-8").as_bytes())
        .or_else(|| dict.get(key.as_bytes()))
}

/// Reject path components that could escape the download directory.
///
/// Platform-specific cleanup (e.g. characters Windows forbids, like `:` or
/// `?`, and reserved names like `CON`) belongs in the storage layer, which
/// knows what OS it is running on.
fn check_component(field: &'static str, c: &str) -> Result<()> {
    if c.is_empty() {
        return Err(invalid(field, "empty path component"));
    }
    if c == "." || c == ".." {
        return Err(invalid(field, format!("path component {c:?} not allowed")));
    }
    if c.contains(['/', '\\', '\0']) {
        return Err(invalid(
            field,
            format!("path component {c:?} contains a separator or NUL"),
        ));
    }
    Ok(())
}

fn parse_info(v: &Value) -> Result<Info> {
    let dict = v.as_dict().ok_or(MetainfoError::WrongType("info"))?;

    let name_bytes = utf8_variant(dict, "name")
        .ok_or(MetainfoError::Missing("name"))?
        .as_bytes()
        .ok_or(MetainfoError::WrongType("name"))?;
    let name = String::from_utf8_lossy(name_bytes).into_owned();
    check_component("name", &name)?;

    let piece_length = get_u64(dict, "piece length")?;
    if piece_length == 0 {
        return Err(invalid("piece length", "must be greater than zero"));
    }

    let pieces_raw = dict
        .get(b"pieces".as_slice())
        .ok_or(MetainfoError::Missing("pieces"))?
        .as_bytes()
        .ok_or(MetainfoError::WrongType("pieces"))?;
    if pieces_raw.len() % 20 != 0 {
        return Err(invalid(
            "pieces",
            format!("length {} is not a multiple of 20", pieces_raw.len()),
        ));
    }
    let pieces: Vec<[u8; 20]> = pieces_raw
        .chunks_exact(20)
        .map(|c| c.try_into().expect("chunk is 20 bytes"))
        .collect();

    let private = dict.get(b"private".as_slice()).and_then(Value::as_int) == Some(1);

    let (files, multi_file) = match (
        dict.get(b"length".as_slice()),
        dict.get(b"files".as_slice()),
    ) {
        (Some(_), Some(_)) => {
            return Err(invalid("info", "has both `length` and `files`"));
        }
        (None, None) => return Err(MetainfoError::Missing("length or files")),
        (Some(_), None) => {
            let length = get_u64(dict, "length")?;
            (
                vec![FileEntry {
                    path: vec![name.clone()],
                    length,
                    offset: 0,
                }],
                false,
            )
        }
        (None, Some(list)) => (parse_files(list)?, true),
    };

    let total: u64 = files.iter().map(|f| f.length).sum();
    if total == 0 {
        return Err(invalid("info", "torrent contains no data"));
    }
    let expected = total.div_ceil(piece_length);
    if pieces.len() as u64 != expected {
        return Err(invalid(
            "pieces",
            format!(
                "{} hashes for {total} bytes at piece length {piece_length} (expected {expected})",
                pieces.len()
            ),
        ));
    }

    Ok(Info {
        name,
        piece_length,
        pieces,
        files,
        multi_file,
        private,
    })
}

fn parse_files(v: &Value) -> Result<Vec<FileEntry>> {
    let list = v.as_list().ok_or(MetainfoError::WrongType("files"))?;
    if list.is_empty() {
        return Err(invalid("files", "list is empty"));
    }
    let mut files = Vec::with_capacity(list.len());
    let mut offset: u64 = 0;
    for entry in list {
        let d = entry.as_dict().ok_or(MetainfoError::WrongType("files"))?;
        let length = get_u64(d, "length")?;
        let comps = utf8_variant(d, "path")
            .ok_or(MetainfoError::Missing("path"))?
            .as_list()
            .ok_or(MetainfoError::WrongType("path"))?;
        if comps.is_empty() {
            return Err(invalid("path", "empty path"));
        }
        let mut path = Vec::with_capacity(comps.len());
        for c in comps {
            let bytes = c.as_bytes().ok_or(MetainfoError::WrongType("path"))?;
            let s = String::from_utf8_lossy(bytes).into_owned();
            check_component("path", &s)?;
            path.push(s);
        }
        files.push(FileEntry {
            path,
            length,
            offset,
        });
        offset = offset
            .checked_add(length)
            .ok_or_else(|| invalid("files", "total length overflows"))?;
    }
    Ok(files)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bencode::encode;

    fn d(pairs: Vec<(&str, Value)>) -> Value {
        Value::Dict(
            pairs
                .into_iter()
                .map(|(k, v)| (k.as_bytes().to_vec(), v))
                .collect(),
        )
    }

    fn pieces(n: usize) -> Value {
        Value::Bytes((0..n * 20).map(|i| i as u8).collect())
    }

    fn single_file_info() -> Value {
        d(vec![
            ("name", "ubuntu.iso".into()),
            ("piece length", 16384.into()),
            ("pieces", pieces(3)),
            ("length", 40000.into()),
        ])
    }

    fn torrent(info: Value) -> Vec<u8> {
        encode(&d(vec![
            ("announce", "http://tracker.example/announce".into()),
            ("info", info),
        ]))
    }

    #[test]
    fn single_file() {
        let data = torrent(single_file_info());
        let m = Metainfo::from_bytes(&data).unwrap();
        assert_eq!(
            m.announce.as_deref(),
            Some("http://tracker.example/announce")
        );
        assert_eq!(m.info.name, "ubuntu.iso");
        assert!(!m.info.multi_file);
        assert_eq!(m.info.total_length(), 40000);
        assert_eq!(m.info.num_pieces(), 3);
        assert_eq!(m.info.piece_size(0), Some(16384));
        assert_eq!(m.info.piece_size(2), Some(40000 - 2 * 16384));
        assert_eq!(m.info.piece_size(3), None);

        let expected: [u8; 20] = Sha1::digest(encode(&single_file_info())).into();
        assert_eq!(m.info_hash, InfoHash::V1(expected));
    }

    #[test]
    fn multi_file_offsets() {
        let file = |len: i64, path: &[&str]| {
            d(vec![
                ("length", len.into()),
                (
                    "path",
                    Value::List(path.iter().map(|&p| p.into()).collect()),
                ),
            ])
        };
        // 300K + 100K + 500K at 256K pieces -> 4 pieces; piece 1 spans all three files.
        let info = d(vec![
            ("name", "dataset".into()),
            ("piece length", (256 * 1024).into()),
            ("pieces", pieces(4)),
            (
                "files",
                Value::List(vec![
                    file(300 * 1024, &["a.bin"]),
                    file(100 * 1024, &["sub", "b.bin"]),
                    file(500 * 1024, &["c.bin"]),
                ]),
            ),
        ]);
        let m = Metainfo::from_bytes(&torrent(info)).unwrap();
        assert!(m.info.multi_file);
        let offsets: Vec<u64> = m.info.files.iter().map(|f| f.offset).collect();
        assert_eq!(offsets, vec![0, 300 * 1024, 400 * 1024]);
        assert_eq!(m.info.files[1].path, vec!["sub", "b.bin"]);
        assert_eq!(m.info.piece_size(3), Some(900 * 1024 - 3 * 256 * 1024));
    }

    #[test]
    fn info_hash_uses_original_bytes() {
        // Keys deliberately out of order and an unknown field present.
        // A re-encode would sort the keys and produce a different hash.
        let raw_info: &[u8] =
            b"d4:name1:a12:piece lengthi16384e6:lengthi10e6:pieces20:AAAAAAAAAAAAAAAAAAAA6:sourcei7ee";
        let mut data = b"d4:info".to_vec();
        data.extend_from_slice(raw_info);
        data.push(b'e');

        let m = Metainfo::from_bytes(&data).unwrap();
        let expected: [u8; 20] = Sha1::digest(raw_info).into();
        assert_eq!(m.info_hash, InfoHash::V1(expected));

        let reencoded: [u8; 20] = Sha1::digest(encode(&bencode::decode(raw_info).unwrap())).into();
        assert_ne!(expected, reencoded, "test input should be non-canonical");
    }

    #[test]
    fn trackers_dedup() {
        let mut root = match bencode::decode(&torrent(single_file_info())).unwrap() {
            Value::Dict(m) => m,
            _ => unreachable!(),
        };
        root.insert(
            b"announce-list".to_vec(),
            Value::List(vec![
                Value::List(vec!["http://tracker.example/announce".into()]),
                Value::List(vec!["udp://backup.example:1337".into()]),
            ]),
        );
        let m = Metainfo::from_bytes(&encode(&Value::Dict(root))).unwrap();
        assert_eq!(
            m.trackers(),
            vec![
                "http://tracker.example/announce".to_string(),
                "udp://backup.example:1337".to_string()
            ]
        );
    }

    #[test]
    fn rejects_path_traversal() {
        for bad in [
            &["..", "evil"][..],
            &["ok", "a/b"][..],
            &[""][..],
            &["x\\y"][..],
        ] {
            let info = d(vec![
                ("name", "t".into()),
                ("piece length", 16384.into()),
                ("pieces", pieces(1)),
                (
                    "files",
                    Value::List(vec![d(vec![
                        ("length", 10.into()),
                        ("path", Value::List(bad.iter().map(|&p| p.into()).collect())),
                    ])]),
                ),
            ]);
            let err = Metainfo::from_bytes(&torrent(info)).unwrap_err();
            assert!(
                matches!(err, MetainfoError::Invalid { .. }),
                "{bad:?}: {err}"
            );
        }
        let info = d(vec![
            ("name", "..".into()),
            ("piece length", 16384.into()),
            ("pieces", pieces(1)),
            ("length", 10.into()),
        ]);
        assert!(Metainfo::from_bytes(&torrent(info)).is_err());
    }

    #[test]
    fn rejects_bad_piece_counts() {
        let info = d(vec![
            ("name", "t".into()),
            ("piece length", 16384.into()),
            ("pieces", pieces(2)), // 40000 bytes needs 3
            ("length", 40000.into()),
        ]);
        assert!(Metainfo::from_bytes(&torrent(info)).is_err());

        let info = d(vec![
            ("name", "t".into()),
            ("piece length", 16384.into()),
            ("pieces", Value::Bytes(vec![0; 19])),
            ("length", 10.into()),
        ]);
        assert!(Metainfo::from_bytes(&torrent(info)).is_err());
    }

    #[test]
    fn rejects_malformed() {
        assert!(matches!(
            Metainfo::from_bytes(b"le"),
            Err(MetainfoError::NotADict)
        ));
        assert!(matches!(
            Metainfo::from_bytes(b"de"),
            Err(MetainfoError::Missing("info"))
        ));
        let both = d(vec![
            ("name", "t".into()),
            ("piece length", 16384.into()),
            ("pieces", pieces(1)),
            ("length", 10.into()),
            ("files", Value::List(vec![])),
        ]);
        assert!(Metainfo::from_bytes(&torrent(both)).is_err());
        let negative = d(vec![
            ("name", "t".into()),
            ("piece length", 16384.into()),
            ("pieces", pieces(1)),
            ("length", (-5).into()),
        ]);
        assert!(Metainfo::from_bytes(&torrent(negative)).is_err());
    }

    #[test]
    fn private_flag() {
        let info = d(vec![
            ("name", "t".into()),
            ("piece length", 16384.into()),
            ("pieces", pieces(1)),
            ("length", 10.into()),
            ("private", 1.into()),
        ]);
        assert!(Metainfo::from_bytes(&torrent(info)).unwrap().info.private);
    }
}
