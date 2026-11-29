//! The saved list of torrents (`session.dat` in the state folder), so the
//! client comes back as it was after a restart.
//!
//! Each torrent's `.torrent` file (or, for a magnet link, its metadata
//! once fetched) lives next to it as `torrents/<info hash>.torrent`.

use bencode::Value;
use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SavedTorrent {
    /// Info hash, lowercase hex.
    pub id: String,
    /// The magnet link it was added from (`None`: from a .torrent file).
    pub magnet: Option<String>,
    pub save_dir: PathBuf,
    pub paused: bool,
    /// Unix seconds.
    pub added_at: u64,
}

fn s(v: &str) -> Value {
    Value::from(v)
}

pub fn encode(list: &[SavedTorrent]) -> Vec<u8> {
    let items = list
        .iter()
        .map(|t| {
            let mut d = BTreeMap::new();
            d.insert(b"id".to_vec(), s(&t.id));
            if let Some(m) = &t.magnet {
                d.insert(b"magnet".to_vec(), s(m));
            }
            d.insert(b"save_dir".to_vec(), s(&t.save_dir.to_string_lossy()));
            d.insert(b"paused".to_vec(), Value::Int(t.paused as i64));
            d.insert(b"added_at".to_vec(), Value::Int(t.added_at as i64));
            Value::Dict(d)
        })
        .collect();
    let mut root = BTreeMap::new();
    root.insert(b"torrents".to_vec(), Value::List(items));
    bencode::encode(&Value::Dict(root))
}

/// Entries that can't be read are skipped (one bad entry mustn't lose the
/// rest).
pub fn decode(data: &[u8]) -> Vec<SavedTorrent> {
    let Ok(v) = bencode::decode(data) else {
        return Vec::new();
    };
    let Some(list) = v.get("torrents").and_then(Value::as_list) else {
        return Vec::new();
    };
    list.iter()
        .filter_map(|t| {
            let text = |k: &str| {
                t.get(k)
                    .and_then(Value::as_bytes)
                    .map(|b| String::from_utf8_lossy(b).into_owned())
            };
            let id = text("id")
                .filter(|id| id.len() == 40 && id.bytes().all(|b| b.is_ascii_hexdigit()))?;
            Some(SavedTorrent {
                id: id.to_ascii_lowercase(),
                magnet: text("magnet"),
                save_dir: PathBuf::from(text("save_dir")?),
                paused: t.get("paused").and_then(Value::as_int) == Some(1),
                added_at: t
                    .get("added_at")
                    .and_then(Value::as_int)
                    .unwrap_or(0)
                    .max(0) as u64,
            })
        })
        .collect()
}

pub fn load(path: &Path) -> Vec<SavedTorrent> {
    std::fs::read(path).map(|d| decode(&d)).unwrap_or_default()
}

/// Atomic: a crash mid-save leaves the previous file.
pub fn save(path: &Path, list: &[SavedTorrent]) -> io::Result<()> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let tmp = path.with_extension("tmp");
    {
        use std::io::Write;
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&encode(list))?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_and_garbage() {
        let list = vec![
            SavedTorrent {
                id: "ab".repeat(20),
                magnet: None,
                save_dir: PathBuf::from("D:\\Downloads\\x y"),
                paused: true,
                added_at: 1_700_000_000,
            },
            SavedTorrent {
                id: "0f".repeat(20),
                magnet: Some("magnet:?xt=urn:btih:0f0f".into()),
                save_dir: PathBuf::from("/tmp/é"),
                paused: false,
                added_at: 0,
            },
        ];
        assert_eq!(decode(&encode(&list)), list);
        assert!(decode(b"garbage").is_empty());
        assert!(decode(b"de").is_empty());
        // A bad entry is skipped, the good one kept.
        let mut d = encode(&list);
        let bad = b"d2:id3:xyz8:save_dir1:xe";
        let pos = d.windows(2).position(|w| w == b"ld").unwrap() + 1;
        d.splice(pos..pos, bad.iter().copied());
        assert_eq!(decode(&d), list);
    }
}
