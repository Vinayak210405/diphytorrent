//! Mapping pieces onto files on disk.
//!
//! All files of a torrent form one byte stream; a piece is a range of that
//! stream and may span several files. Writes and reads are split at file
//! boundaries.

use diphy_core::Info;
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

/// Keep at most this many files open; multi-file torrents can have thousands.
const MAX_OPEN_FILES: usize = 64;

#[derive(Debug, Clone)]
pub struct StorageFile {
    pub path: PathBuf,
    pub length: u64,
    pub offset: u64,
}

/// One contiguous run of bytes inside one file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Segment {
    pub file: usize,
    /// Offset inside that file.
    pub file_offset: u64,
    /// Offset inside the piece buffer.
    pub buf_offset: usize,
    pub len: usize,
}

pub struct Storage {
    files: Vec<StorageFile>,
    piece_length: u64,
    total_length: u64,
    open: Mutex<HashMap<usize, File>>,
}

/// Make one path component safe on every OS, Windows included.
///
/// Windows forbids `< > : " / \ | ? *` and control characters, names ending
/// in a dot or space, and device names like `CON` or `com1.txt`. We apply the
/// same rules everywhere so a download looks the same on every platform.
pub fn sanitize_component(name: &str) -> String {
    let mut s: String = name
        .chars()
        .map(|c| match c {
            '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*' => '_',
            c if c.is_control() => '_',
            c => c,
        })
        .collect();
    while s.ends_with('.') || s.ends_with(' ') {
        s.pop();
    }
    if s.is_empty() || s == "." || s == ".." {
        s = "_".to_string();
    }
    let stem = s
        .split('.')
        .next()
        .unwrap_or("")
        .trim_end()
        .to_ascii_uppercase();
    const RESERVED: [&str; 4] = ["CON", "PRN", "AUX", "NUL"];
    let is_com_lpt = (stem.starts_with("COM") || stem.starts_with("LPT"))
        && stem.len() == 4
        && stem.as_bytes()[3].is_ascii_digit()
        && stem.as_bytes()[3] != b'0';
    if RESERVED.contains(&stem.as_str()) || is_com_lpt {
        s.insert(0, '_');
    }
    // Keep each component comfortably under the 255-byte limit.
    if s.len() > 200 {
        let mut cut = 200;
        while !s.is_char_boundary(cut) {
            cut -= 1;
        }
        s.truncate(cut);
    }
    s
}

/// Where each file of the torrent goes under `out_dir`.
pub fn file_paths(info: &Info, out_dir: &Path) -> Vec<StorageFile> {
    let root = out_dir.join(sanitize_component(&info.name));
    info.files
        .iter()
        .map(|f| {
            let path = if info.multi_file {
                let mut p = root.clone();
                for c in &f.path {
                    p.push(sanitize_component(c));
                }
                p
            } else {
                root.clone()
            };
            StorageFile {
                path,
                length: f.length,
                offset: f.offset,
            }
        })
        .collect()
}

impl Storage {
    pub fn new(files: Vec<StorageFile>, piece_length: u64) -> Self {
        let total_length = files.iter().map(|f| f.length).sum();
        Storage {
            files,
            piece_length,
            total_length,
            open: Mutex::new(HashMap::new()),
        }
    }

    pub fn files(&self) -> &[StorageFile] {
        &self.files
    }

    pub fn piece_size(&self, index: u32) -> u64 {
        let start = index as u64 * self.piece_length;
        self.total_length
            .saturating_sub(start)
            .min(self.piece_length)
    }

    /// The file ranges covered by piece `index`.
    pub fn segments(&self, index: u32) -> Vec<Segment> {
        let start = index as u64 * self.piece_length;
        let end = start + self.piece_size(index);
        let mut out = Vec::new();
        // Files are sorted by offset: binary-search the first one that ends
        // after `start`.
        let first = self.files.partition_point(|f| f.offset + f.length <= start);
        for (i, f) in self.files.iter().enumerate().skip(first) {
            if f.offset >= end {
                break;
            }
            if f.length == 0 {
                continue;
            }
            let lo = start.max(f.offset);
            let hi = end.min(f.offset + f.length);
            if lo < hi {
                out.push(Segment {
                    file: i,
                    file_offset: lo - f.offset,
                    buf_offset: (lo - start) as usize,
                    len: (hi - lo) as usize,
                });
            }
        }
        out
    }

    /// Do all files already exist with exactly the right size?
    pub fn files_complete_size(&self) -> bool {
        self.files.iter().all(|f| {
            fs::metadata(&f.path)
                .map(|m| m.is_file() && m.len() == f.length)
                .unwrap_or(false)
        })
    }

    /// Does any file of the torrent already exist?
    pub fn any_file_exists(&self) -> bool {
        self.files.iter().any(|f| f.path.exists())
    }

    /// Create directories and size every file. Existing data is kept, so a
    /// recheck can reuse it.
    pub fn allocate(&self) -> io::Result<()> {
        for f in &self.files {
            if let Some(parent) = f.path.parent() {
                fs::create_dir_all(parent)?;
            }
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&f.path)
                .map_err(|e| with_path(e, &f.path))?;
            if file.metadata()?.len() != f.length {
                file.set_len(f.length).map_err(|e| with_path(e, &f.path))?;
            }
        }
        Ok(())
    }

    fn with_file<T>(
        &self,
        idx: usize,
        op: impl FnOnce(&mut File) -> io::Result<T>,
    ) -> io::Result<T> {
        let mut open = self.open.lock().expect("storage lock");
        if !open.contains_key(&idx) {
            if open.len() >= MAX_OPEN_FILES {
                open.clear();
            }
            let path = &self.files[idx].path;
            let f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(path)
                .map_err(|e| with_path(e, path))?;
            open.insert(idx, f);
        }
        op(open.get_mut(&idx).expect("just inserted"))
    }

    pub fn write_piece(&self, index: u32, data: &[u8]) -> io::Result<()> {
        if data.len() as u64 != self.piece_size(index) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "piece {index}: {} bytes, expected {}",
                    data.len(),
                    self.piece_size(index)
                ),
            ));
        }
        for seg in self.segments(index) {
            self.with_file(seg.file, |f| {
                f.seek(SeekFrom::Start(seg.file_offset))?;
                f.write_all(&data[seg.buf_offset..seg.buf_offset + seg.len])
            })?;
        }
        Ok(())
    }

    pub fn read_piece(&self, index: u32) -> io::Result<Vec<u8>> {
        let mut buf = vec![0u8; self.piece_size(index) as usize];
        for seg in self.segments(index) {
            self.with_file(seg.file, |f| {
                f.seek(SeekFrom::Start(seg.file_offset))?;
                f.read_exact(&mut buf[seg.buf_offset..seg.buf_offset + seg.len])
            })?;
        }
        Ok(buf)
    }

    /// Read `len` bytes starting at `begin` inside piece `index` (one block,
    /// for uploading). The range must lie inside the piece.
    pub fn read_block(&self, index: u32, begin: u32, len: u32) -> io::Result<Vec<u8>> {
        let size = self.piece_size(index);
        if begin as u64 + len as u64 > size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "block outside piece",
            ));
        }
        let start = index as u64 * self.piece_length + begin as u64;
        let end = start + len as u64;
        let mut buf = vec![0u8; len as usize];
        let first = self.files.partition_point(|f| f.offset + f.length <= start);
        for (i, f) in self.files.iter().enumerate().skip(first) {
            if f.offset >= end {
                break;
            }
            let lo = start.max(f.offset);
            let hi = end.min(f.offset + f.length);
            if lo >= hi {
                continue;
            }
            let at = (lo - start) as usize;
            self.with_file(i, |fh| {
                fh.seek(SeekFrom::Start(lo - f.offset))?;
                fh.read_exact(&mut buf[at..at + (hi - lo) as usize])
            })?;
        }
        Ok(buf)
    }

    /// Push written data to disk. Called before saving resume data, so the
    /// resume file never claims pieces that only exist in OS buffers.
    pub fn flush(&self) -> io::Result<()> {
        let open = self.open.lock().expect("storage lock");
        for f in open.values() {
            f.sync_data()?;
        }
        Ok(())
    }

    /// Close all handles (lets the user move/open files after we finish).
    pub fn close(&self) -> io::Result<()> {
        self.flush()?;
        self.open.lock().expect("storage lock").clear();
        Ok(())
    }
}

fn with_path(e: io::Error, path: &Path) -> io::Error {
    io::Error::new(e.kind(), format!("{}: {e}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::temp_dir;

    fn storage(lengths: &[u64], piece: u64, dir: &Path) -> Storage {
        let mut offset = 0;
        let files = lengths
            .iter()
            .enumerate()
            .map(|(i, &length)| {
                let f = StorageFile {
                    path: dir.join(format!("f{i}")),
                    length,
                    offset,
                };
                offset += length;
                f
            })
            .collect();
        Storage::new(files, piece)
    }

    #[test]
    fn segments_span_files() {
        // 300 + 100 + 0 + 500 bytes, 256-byte pieces.
        let s = storage(&[300, 100, 0, 500], 256, Path::new("x"));
        assert_eq!(
            s.segments(0),
            vec![Segment {
                file: 0,
                file_offset: 0,
                buf_offset: 0,
                len: 256
            }]
        );
        // Piece 1 = bytes 256..512: end of f0, all of f1, start of f3.
        assert_eq!(
            s.segments(1),
            vec![
                Segment {
                    file: 0,
                    file_offset: 256,
                    buf_offset: 0,
                    len: 44
                },
                Segment {
                    file: 1,
                    file_offset: 0,
                    buf_offset: 44,
                    len: 100
                },
                Segment {
                    file: 3,
                    file_offset: 0,
                    buf_offset: 144,
                    len: 112
                },
            ]
        );
        // Last piece: bytes 768..900, 132 bytes.
        assert_eq!(s.piece_size(3), 132);
        assert_eq!(
            s.segments(3),
            vec![Segment {
                file: 3,
                file_offset: 368,
                buf_offset: 0,
                len: 132
            }]
        );
        for i in 0..4 {
            let total: usize = s.segments(i).iter().map(|g| g.len).sum();
            assert_eq!(total as u64, s.piece_size(i));
        }
    }

    #[test]
    fn write_read_round_trip_across_files() {
        let dir = temp_dir("storage");
        let s = storage(&[300, 100, 0, 500], 256, &dir);
        s.allocate().unwrap();
        assert!(s.files_complete_size());
        let all: Vec<u8> = (0..900u32).map(|i| (i * 7 % 251) as u8).collect();
        for i in (0..4).rev() {
            let start = i as usize * 256;
            let end = start + s.piece_size(i) as usize;
            s.write_piece(i, &all[start..end]).unwrap();
        }
        s.flush().unwrap();
        for i in 0..4 {
            let start = i as usize * 256;
            assert_eq!(
                s.read_piece(i).unwrap(),
                &all[start..start + s.piece_size(i) as usize]
            );
        }
        // The files on disk hold the right slices.
        s.close().unwrap();
        assert_eq!(fs::read(dir.join("f0")).unwrap(), &all[..300]);
        assert_eq!(fs::read(dir.join("f1")).unwrap(), &all[300..400]);
        assert_eq!(fs::read(dir.join("f2")).unwrap(), b"");
        assert_eq!(fs::read(dir.join("f3")).unwrap(), &all[400..]);
        assert!(s.write_piece(0, &[1, 2, 3]).is_err());
        // Blocks, including one crossing three files (bytes 290..410).
        assert_eq!(s.read_block(1, 34, 120).unwrap(), &all[290..410]);
        assert_eq!(s.read_block(3, 100, 32).unwrap(), &all[868..900]);
        assert!(s.read_block(3, 100, 33).is_err());
        // Windows can't delete files that are still open.
        s.close().unwrap();
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn allocate_keeps_existing_data() {
        let dir = temp_dir("alloc");
        fs::write(dir.join("f0"), b"hello").unwrap();
        let s = storage(&[10], 16, &dir);
        s.allocate().unwrap();
        let d = fs::read(dir.join("f0")).unwrap();
        assert_eq!(d.len(), 10);
        assert_eq!(&d[..5], b"hello");
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn sanitize_windows_names() {
        assert_eq!(sanitize_component("ok name.iso"), "ok name.iso");
        assert_eq!(sanitize_component("Movie: Part 1?"), "Movie_ Part 1_");
        assert_eq!(sanitize_component("a<b>c|d*e\"f"), "a_b_c_d_e_f");
        assert_eq!(sanitize_component("trailing. . "), "trailing");
        assert_eq!(sanitize_component("CON"), "_CON");
        assert_eq!(sanitize_component("con.txt"), "_con.txt");
        assert_eq!(sanitize_component("COM1.log"), "_COM1.log");
        assert_eq!(sanitize_component("COM0"), "COM0");
        assert_eq!(sanitize_component("CONSOLE"), "CONSOLE");
        assert_eq!(sanitize_component("tab\there"), "tab_here");
        assert_eq!(sanitize_component(".."), "_");
        assert_eq!(sanitize_component(""), "_");
        assert_eq!(sanitize_component(&"é".repeat(150)).len(), 200);
    }
}
