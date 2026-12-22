//! Stateless per-epoch CAR shard exporter (`--export-epoch`) producing verified
//! zstd+SHA-256 `epoch-NNNN.spool` + `epoch-NNNN.done.json` files without RPC/SQLite.
use std::{
    fs::{self, File},
    io::{BufWriter, Error, Read, Result, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::{
    pipeline::{self, Batch},
    spool::{self, SpoolFrame},
    transport::Reader,
};

pub const EPOCH_SLOTS: u64 = 432_000;
const EXPORT_COALESCE_JSONL: usize = 1 << 20;
const EXPORT_COALESCE_BATCHES: usize = 64;
const PROGRESS_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ShardDone {
    pub epoch: u64,
    pub start_slot: u64,
    pub end_slot: u64,
    pub blocks: u64,
    pub bytes: u64,
    pub events: u64,
    pub scanned: u64,
    pub spool_bytes: u64,
    pub sha256: String,
    pub elapsed_ms: u64,
}

pub fn spool_path(dir: &Path, epoch: u64) -> PathBuf {
    dir.join(format!("epoch-{epoch:04}.spool"))
}

pub fn done_path(dir: &Path, epoch: u64) -> PathBuf {
    dir.join(format!("epoch-{epoch:04}.done.json"))
}

pub fn sha256_file(path: &Path) -> Result<String> {
    let mut f = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    Ok(hex)
}

pub fn load_done(path: &Path) -> Result<ShardDone> {
    let bytes = fs::read(path)?;
    serde_json::from_slice(&bytes).map_err(|_| Error::other("invalid shard done metadata"))
}

pub fn write_done_atomic(path: &Path, done: &ShardDone) -> Result<()> {
    let tmp = path.with_extension("json.tmp");
    let bytes = serde_json::to_vec(done).map_err(Error::other)?;
    {
        let mut f = File::create(&tmp)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
    }
    fs::rename(tmp, path)?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub async fn export_epoch(
    reader: &Reader,
    epoch: u64,
    from: Option<u64>,
    until: Option<u64>,
    out_dir: &Path,
    concurrency: u8,
    workers: u8,
    range_mib: u64,
    zstd_level: i32,
) -> Result<()> {
    let started = Instant::now();
    let epoch_start = epoch
        .checked_mul(EPOCH_SLOTS)
        .ok_or_else(|| Error::other("epoch overflow"))?;
    let epoch_end = epoch_start + EPOCH_SLOTS;
    let start_slot = from.map_or(epoch_start, |f| f.max(epoch_start));
    let end_slot = until.map_or(epoch_end, |u| u.min(epoch_end));
    if start_slot >= end_slot {
        return Err(Error::other("empty epoch export slot range"));
    }
    fs::create_dir_all(out_dir)?;
    let final_spool = spool_path(out_dir, epoch);
    let final_done = done_path(out_dir, epoch);
    if final_done.exists()
        && final_spool.exists()
        && let Ok(done) = load_done(&final_done)
        && done.epoch == epoch
        && done.start_slot == start_slot
        && done.end_slot == end_slot
        && sha256_file(&final_spool).is_ok_and(|h| h == done.sha256)
    {
        writeln!(
            std::io::stdout().lock(),
            "{}",
            json!({"skipped": true, "done": done})
        )?;
        return Ok(());
    }

    let idx_offset = (start_slot - epoch_start) * 12;
    let idx_len = ((end_slot - start_slot) * 12) as usize;
    let records = reader.read(epoch, true, idx_offset, idx_len).await?;
    let batches = Batch::plan_all_with_limit(start_slot, start_slot, &records, range_mib << 20)?;

    let part_path = out_dir.join(format!("epoch-{epoch:04}.spool.part"));
    let mut writer = BufWriter::with_capacity(256 * 1024, File::create(&part_path)?);
    let mut pending: Option<SpoolFrame> = None;
    let mut pending_batches = 0usize;
    let mut total_blocks = 0u64;
    let mut total_bytes = 0u64;
    let mut total_events = 0u64;
    let mut total_scanned = 0u64;
    let mut spool_bytes = 0u64;
    let mut last_report = Instant::now();

    let flush_pending = |w: &mut BufWriter<File>,
                         pending: &mut Option<SpoolFrame>,
                         spool_bytes: &mut u64|
     -> Result<()> {
        if let Some(frame) = pending.take() {
            let written = spool::write_frame(w, &frame, zstd_level)?;
            *spool_bytes += written as u64;
        }
        Ok(())
    };

    pipeline::run_async(
        reader,
        epoch,
        batches,
        usize::from(concurrency),
        usize::from(workers),
        async |d| {
            reader.check()?;
            let ev = d.jsonl.iter().filter(|&&b| b == b'\n').count() as u64;
            total_blocks += d.blocks;
            total_bytes += d.bytes;
            total_events += ev;
            total_scanned += d.scanned;
            match &mut pending {
                Some(p)
                    if p.end == d.start
                        && p.jsonl.len().saturating_add(d.jsonl.len()) <= 16 << 20 =>
                {
                    p.end = d.end;
                    p.blocks += d.blocks;
                    p.bytes += d.bytes;
                    p.scanned += d.scanned;
                    p.jsonl.extend_from_slice(&d.jsonl);
                    pending_batches += 1;
                }
                Some(_) => {
                    flush_pending(&mut writer, &mut pending, &mut spool_bytes)?;
                    pending = Some(SpoolFrame {
                        start: d.start,
                        end: d.end,
                        blocks: d.blocks,
                        bytes: d.bytes,
                        scanned: d.scanned,
                        tip: None,
                        jsonl: d.jsonl,
                    });
                    pending_batches = 1;
                }
                None => {
                    pending = Some(SpoolFrame {
                        start: d.start,
                        end: d.end,
                        blocks: d.blocks,
                        bytes: d.bytes,
                        scanned: d.scanned,
                        tip: None,
                        jsonl: d.jsonl,
                    });
                    pending_batches = 1;
                }
            }
            if pending
                .as_ref()
                .is_some_and(|p| p.jsonl.len() >= EXPORT_COALESCE_JSONL)
                || pending_batches >= EXPORT_COALESCE_BATCHES
            {
                flush_pending(&mut writer, &mut pending, &mut spool_bytes)?;
                pending_batches = 0;
            }
            if last_report.elapsed() >= PROGRESS_INTERVAL {
                last_report = Instant::now();
                writeln!(
                    std::io::stdout().lock(),
                    "{}",
                    json!({
                        "epoch": epoch,
                        "next": d.end,
                        "startSlot": start_slot,
                        "endSlot": end_slot,
                        "blocks": total_blocks,
                        "bytes": total_bytes,
                        "events": total_events,
                        "scanned": total_scanned,
                        "spoolBytes": spool_bytes,
                        "elapsedMs": started.elapsed().as_millis() as u64,
                    })
                )?;
            }
            Ok(true)
        },
    )
    .await?;

    flush_pending(&mut writer, &mut pending, &mut spool_bytes)?;
    writer.flush()?;
    writer.into_inner().map_err(Error::other)?.sync_all()?;

    let sha256 = sha256_file(&part_path)?;
    fs::rename(&part_path, &final_spool)?;
    let done = ShardDone {
        epoch,
        start_slot,
        end_slot,
        blocks: total_blocks,
        bytes: total_bytes,
        events: total_events,
        scanned: total_scanned,
        spool_bytes,
        sha256,
        elapsed_ms: started.elapsed().as_millis() as u64,
    };
    write_done_atomic(&final_done, &done)?;
    writeln!(
        std::io::stdout().lock(),
        "{}",
        json!({"done": done, "skipped": false})
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hashes_and_persists_shard_done_atomically() {
        let dir = std::env::temp_dir().join(format!("lux-shard-meta-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let sp = spool_path(&dir, 423);
        let mut f = File::create(&sp).unwrap();
        spool::write_frame(
            &mut f,
            &SpoolFrame {
                start: 100,
                end: 111,
                blocks: 3,
                bytes: 500,
                scanned: 12,
                tip: None,
                jsonl: b"{\"slot\":100}\n".to_vec(),
            },
            6,
        )
        .unwrap();
        let h = sha256_file(&sp).unwrap();
        assert_eq!(h.len(), 64);
        let done = ShardDone {
            epoch: 423,
            start_slot: 100,
            end_slot: 111,
            blocks: 3,
            bytes: 500,
            events: 1,
            scanned: 12,
            spool_bytes: fs::metadata(&sp).unwrap().len(),
            sha256: h,
            elapsed_ms: 5,
        };
        let dp = done_path(&dir, 423);
        write_done_atomic(&dp, &done).unwrap();
        assert_eq!(load_done(&dp).unwrap(), done);
        let _ = fs::remove_dir_all(&dir);
    }
}
