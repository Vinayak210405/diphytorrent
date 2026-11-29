//! Resume data: which pieces are already on disk.
//!
//! Stored as a small bencoded file next to the download. It is written to a
//! temporary file and renamed over the old one, so a crash mid-write can
//! never leave a half-written resume file behind.
//!
//! Safety rule: the resume file must never claim a piece whose data might
//! still be only in OS buffers. The caller snapshots the bitfield, flushes
//! the files, and only then saves that snapshot.

use bencode::Value;
use diphy_peer::Bitfield;
use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

const VERSION: i64 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumeData {
    pub info_hash: [u8; 20],
    pub have: Bitfield,
    /// Expected size of each file, to detect files changed behind our back.
    pub file_sizes: Vec<u64>,
}

/// `<out_dir>/<name>.diphy-resume`
pub fn resume_path(out_dir: &Path, sanitized_name: &str) -> PathBuf {
    out_dir.join(format!("{sanitized_name}.diphy-resume"))
}

impl ResumeData {
    pub fn encode(&self) -> Vec<u8> {
        let mut d = BTreeMap::new();
        d.insert(b"version".to_vec(), Value::Int(VERSION));
        d.insert(b"info_hash".to_vec(), Value::Bytes(self.info_hash.to_vec()));
        d.insert(
            b"pieces".to_vec(),
            Value::Int(self.have.num_pieces() as i64),
        );
        d.insert(
            b"bitfield".to_vec(),
            Value::Bytes(self.have.as_bytes().to_vec()),
        );
        d.insert(
            b"file_sizes".to_vec(),
            Value::List(
                self.file_sizes
                    .iter()
                    .map(|&s| Value::Int(s as i64))
                    .collect(),
            ),
        );
        bencode::encode(&Value::Dict(d))
    }

    /// Parse and validate against the torrent we're about to download.
    /// Any mismatch returns `None`, which means "recheck from disk".
    pub fn decode(
        bytes: &[u8],
        info_hash: &[u8; 20],
        num_pieces: u32,
        file_sizes: &[u64],
    ) -> Option<Self> {
        let v = bencode::decode(bytes).ok()?;
        if v.get("version")?.as_int()? != VERSION {
            return None;
        }
        if v.get("info_hash")?.as_bytes()? != info_hash {
            return None;
        }
        if v.get("pieces")?.as_int()? != num_pieces as i64 {
            return None;
        }
        let sizes: Vec<u64> = v
            .get("file_sizes")?
            .as_list()?
            .iter()
            .map(|s| s.as_int().and_then(|n| u64::try_from(n).ok()))
            .collect::<Option<_>>()?;
        if sizes != file_sizes {
            return None;
        }
        let have = Bitfield::from_bytes(v.get("bitfield")?.as_bytes()?, num_pieces).ok()?;
        Some(ResumeData {
            info_hash: *info_hash,
            have,
            file_sizes: sizes,
        })
    }

    pub fn save(&self, path: &Path) -> io::Result<()> {
        let tmp = path.with_extension("diphy-resume.tmp");
        // Write and sync through one handle opened for writing: on Windows,
        // syncing a read-only handle fails with "Access is denied".
        {
            let mut f = fs::File::create(&tmp)?;
            f.write_all(&self.encode())?;
            // Make the new contents durable before they replace the old file.
            f.sync_all()?;
        }
        // `rename` replaces an existing file on Windows too (std uses
        // MOVEFILE_REPLACE_EXISTING).
        fs::rename(&tmp, path)
    }

    pub fn load(
        path: &Path,
        info_hash: &[u8; 20],
        num_pieces: u32,
        file_sizes: &[u64],
    ) -> Option<Self> {
        let bytes = fs::read(path).ok()?;
        Self::decode(&bytes, info_hash, num_pieces, file_sizes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::temp_dir;

    fn sample() -> ResumeData {
        let mut have = Bitfield::empty(10);
        have.set(0);
        have.set(9);
        ResumeData {
            info_hash: [3; 20],
            have,
            file_sizes: vec![300, 100, 0, 500],
        }
    }

    #[test]
    fn round_trip() {
        let r = sample();
        let back = ResumeData::decode(&r.encode(), &[3; 20], 10, &[300, 100, 0, 500]).unwrap();
        assert_eq!(back, r);
    }

    #[test]
    fn rejects_mismatches() {
        let bytes = sample().encode();
        assert!(ResumeData::decode(&bytes, &[4; 20], 10, &[300, 100, 0, 500]).is_none());
        assert!(ResumeData::decode(&bytes, &[3; 20], 11, &[300, 100, 0, 500]).is_none());
        assert!(ResumeData::decode(&bytes, &[3; 20], 10, &[300, 100, 500]).is_none());
        assert!(ResumeData::decode(b"garbage", &[3; 20], 10, &[300, 100, 0, 500]).is_none());
        assert!(
            ResumeData::decode(&bytes[..bytes.len() - 1], &[3; 20], 10, &[300, 100, 0, 500])
                .is_none()
        );
    }

    #[test]
    fn save_replaces_atomically() {
        let dir = temp_dir("resume");
        let path = resume_path(&dir, "x.iso");
        let mut r = sample();
        r.save(&path).unwrap();
        r.have.set(5);
        r.save(&path).unwrap(); // overwrite (must work on Windows too)
        let back = ResumeData::load(&path, &[3; 20], 10, &[300, 100, 0, 500]).unwrap();
        assert!(back.have.has(5));
        assert!(!path.with_extension("diphy-resume.tmp").exists());
        fs::remove_dir_all(&dir).unwrap();
    }
}
