//! Crash-safe local staging spool on fast storage so network ingestion and CAR
//! decoding keep running with zero archive-disk I/O while the archive drive is busy.
use std::{
    fs::{self, File, OpenOptions},
    io::{Error, Read, Result, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    time::Duration,
};

use sha2::{Digest, Sha256};

pub use crate::mirror::MirrorState;

const MAGIC: [u8; 4] = *b"LUXS";
const HEADER_LEN: usize = 4 + 4 + 32;
const MAX_FRAME_BYTES: usize = 32 << 20;

#[derive(Debug, PartialEq, Eq)]
pub struct SpoolFrame {
    pub start: u64,
    pub end: u64,
    pub blocks: u64,
    pub bytes: u64,
    pub scanned: u64,
    pub tip: Option<String>,
    pub jsonl: Vec<u8>,
}

impl SpoolFrame {
    fn encode(&self, level: i32) -> Result<Vec<u8>> {
        let tip_bytes = self.tip.as_deref().unwrap_or("").as_bytes();
        let mut raw = Vec::with_capacity(44 + tip_bytes.len() + self.jsonl.len());
        raw.extend(self.start.to_le_bytes());
        raw.extend(self.end.to_le_bytes());
        raw.extend(self.blocks.to_le_bytes());
        raw.extend(self.bytes.to_le_bytes());
        raw.extend(self.scanned.to_le_bytes());
        raw.extend((tip_bytes.len() as u32).to_le_bytes());
        raw.extend(tip_bytes);
        raw.extend(&self.jsonl);
        zstd::bulk::compress(&raw, level.clamp(1, 9))
            .map_err(|_| Error::other("spool compress failed"))
    }

    fn decode(compressed: &[u8]) -> Result<Self> {
        let raw = zstd::bulk::decompress(compressed, MAX_FRAME_BYTES)
            .map_err(|_| Error::other("spool decompress failed"))?;
        if raw.len() < 44 {
            return Err(Error::other("corrupt spool payload"));
        }
        let u = |o: usize| u64::from_le_bytes(raw[o..o + 8].try_into().unwrap());
        let tip_len = u32::from_le_bytes(raw[40..44].try_into().unwrap()) as usize;
        if 44 + tip_len > raw.len() {
            return Err(Error::other("corrupt spool tip"));
        }
        let tip = if tip_len == 0 {
            None
        } else {
            Some(
                std::str::from_utf8(&raw[44..44 + tip_len])
                    .map_err(|_| Error::other("invalid spool tip utf8"))?
                    .to_string(),
            )
        };
        Ok(Self {
            start: u(0),
            end: u(8),
            blocks: u(16),
            bytes: u(24),
            scanned: u(32),
            tip,
            jsonl: raw[44 + tip_len..].to_vec(),
        })
    }
}

pub struct Spool {
    dir: PathBuf,
    max_bytes: u64,
}

impl Spool {
    pub fn open(dir: PathBuf, max_bytes: u64) -> Result<Self> {
        fs::create_dir_all(&dir)?;
        let spool = Self { dir, max_bytes };
        spool.repair_tail()?;
        Ok(spool)
    }

    fn log_path(&self) -> PathBuf {
        self.dir.join("spool.bin")
    }

    fn meta_path(&self) -> PathBuf {
        self.dir.join("meta.json")
    }

    pub fn load_meta(&self) -> Result<Option<MirrorState>> {
        let path = self.meta_path();
        if !path.exists() {
            return Ok(None);
        }
        let bytes = fs::read(path)?;
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|_| Error::other("corrupt spool metadata"))
    }

    pub fn save_meta(&self, meta: &MirrorState) -> Result<()> {
        let tmp = self.dir.join("meta.json.tmp");
        let bytes = serde_json::to_vec(meta).map_err(Error::other)?;
        {
            let mut f = File::create(&tmp)?;
            f.write_all(&bytes)?;
            f.sync_data()?;
        }
        fs::rename(tmp, self.meta_path())?;
        Ok(())
    }

    pub fn size_bytes(&self) -> u64 {
        fs::metadata(self.log_path()).map_or(0, |m| m.len())
    }

    pub fn has_space(&self) -> bool {
        self.size_bytes() < self.max_bytes
    }

    /// Truncate any incomplete trailing frame caused by an interrupted append.
    pub fn repair_tail(&self) -> Result<(u64, u64)> {
        let path = self.log_path();
        if !path.exists() {
            return Ok((0, 0));
        }
        let mut f = OpenOptions::new().read(true).write(true).open(&path)?;
        let total = f.metadata()?.len();
        let mut pos = 0u64;
        let mut count = 0u64;
        let mut hdr = [0u8; HEADER_LEN];
        while pos < total {
            if total - pos < HEADER_LEN as u64 {
                break;
            }
            f.seek(SeekFrom::Start(pos))?;
            f.read_exact(&mut hdr)?;
            if hdr[..4] != MAGIC {
                break;
            }
            let len = u32::from_le_bytes(hdr[4..8].try_into().unwrap()) as usize;
            if len > MAX_FRAME_BYTES || pos + HEADER_LEN as u64 + len as u64 > total {
                break;
            }
            let mut payload = vec![0u8; len];
            f.read_exact(&mut payload)?;
            if Sha256::digest(&payload)[..] != hdr[8..40] {
                break;
            }
            pos += HEADER_LEN as u64 + len as u64;
            count += 1;
        }
        if pos < total {
            f.set_len(pos)?;
            f.sync_data()?;
        }
        Ok((pos, count))
    }

    pub fn append(&self, frame: &SpoolFrame, sync: bool) -> Result<u64> {
        let mut f = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.log_path())?;
        write_frame(&mut f, frame, 1)?;
        if sync {
            f.sync_data()?;
        }
        Ok(f.metadata()?.len())
    }

    /// Replay valid spool frames beyond `meta.active_next()` after an unclean exit
    /// between periodic metadata snapshots.
    pub fn catch_up_meta(&self, meta: &mut MirrorState) -> Result<u64> {
        let mut offset = 0u64;
        let mut count = 0u64;
        while let Some((next_off, frame)) = self.read_next(offset)? {
            count += 1;
            if frame.end > meta.active_next() {
                let txs = frame.jsonl.iter().filter(|&&b| b == b'\n').count() as u64;
                meta.advance(frame.end, frame.blocks, frame.bytes, txs, frame.tip);
            }
            offset = next_off;
        }
        Ok(count)
    }

    /// Read the next valid frame starting at `offset`, returning `(offset_after, frame)`.
    pub fn read_next(&self, offset: u64) -> Result<Option<(u64, SpoolFrame)>> {
        let path = self.log_path();
        if !path.exists() {
            return Ok(None);
        }
        let mut f = File::open(&path)?;
        let total = f.metadata()?.len();
        read_frame_at(&mut f, offset, total)
    }

    pub fn clear(&self) -> Result<()> {
        let path = self.log_path();
        if path.exists() {
            fs::remove_file(path)?;
        }
        Ok(())
    }

    /// Rewrite remaining unread tail starting at `offset` to compact partially flushed spools.
    pub fn compact_from(&self, offset: u64) -> Result<()> {
        let path = self.log_path();
        if !path.exists() {
            return Ok(());
        }
        let total = fs::metadata(&path)?.len();
        if offset >= total {
            return self.clear();
        }
        if offset == 0 {
            return Ok(());
        }
        let tmp = self.dir.join("spool.bin.tmp");
        {
            let mut src = File::open(&path)?;
            src.seek(SeekFrom::Start(offset))?;
            let mut dst = File::create(&tmp)?;
            std::io::copy(&mut src, &mut dst)?;
            dst.sync_data()?;
        }
        fs::rename(tmp, path)?;
        Ok(())
    }
}

pub fn write_frame(w: &mut impl Write, frame: &SpoolFrame, level: i32) -> Result<usize> {
    let compressed = frame.encode(level)?;
    if compressed.len() > MAX_FRAME_BYTES {
        return Err(Error::other("spool frame exceeds limit"));
    }
    let digest = Sha256::digest(&compressed);
    w.write_all(&MAGIC)?;
    w.write_all(&(compressed.len() as u32).to_le_bytes())?;
    w.write_all(&digest)?;
    w.write_all(&compressed)?;
    Ok(HEADER_LEN + compressed.len())
}

pub fn read_frame_at(f: &mut File, offset: u64, total: u64) -> Result<Option<(u64, SpoolFrame)>> {
    if offset >= total {
        return Ok(None);
    }
    f.seek(SeekFrom::Start(offset))?;
    let mut hdr = [0u8; HEADER_LEN];
    f.read_exact(&mut hdr)?;
    if hdr[..4] != MAGIC {
        return Err(Error::other("corrupt spool magic"));
    }
    let len = u32::from_le_bytes(hdr[4..8].try_into().unwrap()) as usize;
    if len > MAX_FRAME_BYTES {
        return Err(Error::other("oversized spool frame"));
    }
    let mut payload = vec![0u8; len];
    f.read_exact(&mut payload)?;
    if Sha256::digest(&payload)[..] != hdr[8..40] {
        return Err(Error::other("spool frame checksum mismatch"));
    }
    let frame = SpoolFrame::decode(&payload)?;
    Ok(Some((offset + HEADER_LEN as u64 + len as u64, frame)))
}

pub fn permit_fresh(path: Option<&Path>) -> bool {
    match path {
        None => true,
        Some(p) => p
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|m| m.elapsed().ok())
            .is_some_and(|t| t < Duration::from_secs(15)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spool_roundtrips_recovers_truncated_tail_and_compacts() {
        let dir = std::env::temp_dir().join(format!(
            "lux-spool-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let spool = Spool::open(dir.clone(), 4 << 20).unwrap();
        let f1 = SpoolFrame {
            start: 10,
            end: 20,
            blocks: 5,
            bytes: 1000,
            scanned: 50,
            tip: None,
            jsonl: b"{\"slot\":11}\n".to_vec(),
        };
        let f2 = SpoolFrame {
            start: 20,
            end: 30,
            blocks: 4,
            bytes: 800,
            scanned: 40,
            tip: Some("11111111111111111111111111111111".into()),
            jsonl: b"{\"slot\":22}\n".to_vec(),
        };
        spool.append(&f1, true).unwrap();
        let after_two = spool.append(&f2, false).unwrap();
        {
            let mut f = OpenOptions::new()
                .append(true)
                .open(dir.join("spool.bin"))
                .unwrap();
            f.write_all(b"LUXS\x10\x00\x00\x00deadbeef").unwrap();
        }
        let (repaired_bytes, count) = spool.repair_tail().unwrap();
        assert_eq!(repaired_bytes, after_two);
        assert_eq!(count, 2);

        let mut meta = MirrorState {
            from: 10,
            next: 10,
            floor: 100,
            blocks: 0,
            bytes: 0,
            transactions: 0,
            events: 0,
            staged: 0,
            seed_blocks: 0,
            seed_bytes: 0,
            prefix_verified_trees: None,
            selecting: false,
            selected_next: None,
            selected_blocks: 0,
            selected_bytes: 0,
            selected_transactions: 0,
            selected_events: 0,
            tip: None,
            bulk_pending: true,
            catalog: serde_json::Value::Null,
        };
        assert_eq!(spool.catch_up_meta(&mut meta).unwrap(), 2);
        assert_eq!(meta.next, 30);
        assert_eq!(meta.blocks, 9);
        assert_eq!(meta.bytes, 1800);
        assert_eq!(meta.transactions, 2);

        let (off1, got1) = spool.read_next(0).unwrap().unwrap();
        assert_eq!(got1, f1);
        spool.compact_from(off1).unwrap();
        let (off2, got2) = spool.read_next(0).unwrap().unwrap();
        assert_eq!(got2, f2);
        assert!(spool.read_next(off2).unwrap().is_none());
        spool.clear().unwrap();
        assert_eq!(spool.size_bytes(), 0);
        fs::remove_dir_all(dir).unwrap();
    }
}
