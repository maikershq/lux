//! Verified sequential importer (`--import-spools`) that validates per-epoch SHA-256
//! manifests and frame checksums, enforces strict slot continuity, and merges coalesced
//! multi-frame batches into SQLite under permit and flush-permit guards.
use std::{
    fs::{self, File},
    io::{Error, Result},
    path::Path,
};

use serde_json::Value;

use crate::{
    shard::{EPOCH_SLOTS, done_path, load_done, sha256_file, spool_path},
    sink::Sink,
    spool,
    transport::Reader,
};

const IMPORT_COALESCE_JSONL: usize = 4 << 20;
const IMPORT_COALESCE_FRAMES: usize = 64;

fn filter_jsonl(jsonl: &[u8], keep: impl Fn(u64) -> bool) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(jsonl.len());
    for line in jsonl.split(|&b| b == b'\n') {
        if line.is_empty() {
            continue;
        }
        let val: Value =
            serde_json::from_slice(line).map_err(|_| Error::other("corrupt jsonl in shard"))?;
        let slot = val["slot"]
            .as_u64()
            .ok_or_else(|| Error::other("missing slot field in shard jsonl"))?;
        if keep(slot) {
            out.extend_from_slice(line);
            out.push(b'\n');
        }
    }
    Ok(out)
}

pub async fn import_spools(
    sink: &mut Sink,
    reader: &Reader,
    import_dir: &Path,
    until: u64,
    delete_imported: bool,
    expired: &dyn Fn() -> bool,
) -> Result<u64> {
    let mut total_scanned = 0u64;
    while sink.next_slot() < until && !expired() {
        reader.check()?;
        if !sink.can_flush() {
            break;
        }
        if !sink.flush_spool(&|| reader.check()).await? {
            break;
        }
        let cursor = sink.next_slot();
        let epoch = cursor / EPOCH_SLOTS;
        let dpath = done_path(import_dir, epoch);
        let spath = spool_path(import_dir, epoch);
        if !dpath.exists() || !spath.exists() {
            break;
        }
        let done = load_done(&dpath)?;
        if done.epoch != epoch {
            return Err(Error::other("shard done epoch mismatch"));
        }
        if done.end_slot <= cursor {
            if delete_imported {
                let _ = fs::remove_file(&spath);
                let _ = fs::rename(
                    &dpath,
                    import_dir.join(format!("epoch-{epoch:04}.imported.json")),
                );
            }
            continue;
        }
        if done.start_slot > cursor {
            return Err(Error::other(format!(
                "shard gap: epoch {epoch} starts at {}, archive at {cursor}",
                done.start_slot
            )));
        }
        if sha256_file(&spath)? != done.sha256 {
            return Err(Error::other(format!("shard epoch {epoch} sha256 mismatch")));
        }

        let mut f = File::open(&spath)?;
        let total_len = f.metadata()?.len();
        let mut offset = 0u64;
        let mut grp_start = 0u64;
        let mut grp_end = 0u64;
        let mut grp_blocks = 0u64;
        let mut grp_bytes = 0u64;
        let mut grp_jsonl = Vec::new();
        let mut grp_frames = 0usize;

        let mut db_next = sink.ensure_archive().await?.next_slot();

        while let Some((next_off, frame)) = spool::read_frame_at(&mut f, offset, total_len)? {
            reader.check()?;
            if expired() || !sink.can_flush() {
                break;
            }
            offset = next_off;
            if frame.end <= db_next {
                continue;
            }
            let target_end = frame.end.min(until);
            let sliced = frame.start < db_next || target_end < frame.end;
            let (f_start, f_jsonl) = if frame.start < db_next {
                (db_next, filter_jsonl(&frame.jsonl, |s| s >= db_next)?)
            } else if frame.start == db_next {
                (frame.start, frame.jsonl)
            } else {
                return Err(Error::other(format!(
                    "non-contiguous shard frame {} != {}",
                    frame.start, db_next
                )));
            };
            let f_jsonl = if target_end < frame.end {
                filter_jsonl(&f_jsonl, |s| s < target_end)?
            } else {
                f_jsonl
            };
            let span = target_end - f_start;
            let mut f_blocks = if sliced {
                frame.blocks.min(span)
            } else {
                frame.blocks
            };
            if !f_jsonl.is_empty() && f_blocks == 0 {
                f_blocks = 1;
            }
            total_scanned += frame.scanned;
            if grp_frames == 0 {
                grp_start = f_start;
                grp_end = target_end;
                grp_blocks = f_blocks;
                grp_bytes = frame.bytes;
                grp_jsonl = f_jsonl;
                grp_frames = 1;
            } else if f_start == grp_end
                && grp_jsonl.len() + f_jsonl.len() <= IMPORT_COALESCE_JSONL
                && grp_frames < IMPORT_COALESCE_FRAMES
            {
                grp_end = target_end;
                grp_blocks = (grp_blocks + f_blocks).min(grp_end - grp_start);
                grp_bytes += frame.bytes;
                grp_jsonl.extend_from_slice(&f_jsonl);
                grp_frames += 1;
            } else {
                sink.ensure_archive()
                    .await?
                    .commit_linked(grp_start, grp_end, grp_blocks, grp_bytes, &grp_jsonl, None)
                    .map_err(Error::other)?;
                grp_start = f_start;
                grp_end = target_end;
                grp_blocks = f_blocks;
                grp_bytes = frame.bytes;
                grp_jsonl = f_jsonl;
                grp_frames = 1;
            }
            db_next = target_end;
            if grp_frames >= IMPORT_COALESCE_FRAMES || grp_jsonl.len() >= IMPORT_COALESCE_JSONL {
                sink.ensure_archive()
                    .await?
                    .commit_linked(grp_start, grp_end, grp_blocks, grp_bytes, &grp_jsonl, None)
                    .map_err(Error::other)?;
                grp_jsonl.clear();
                grp_frames = 0;
            }
            if db_next >= until {
                break;
            }
        }
        if grp_frames > 0 && sink.can_flush() {
            sink.ensure_archive()
                .await?
                .commit_linked(grp_start, grp_end, grp_blocks, grp_bytes, &grp_jsonl, None)
                .map_err(Error::other)?;
        }
        sink.sync_meta()?;
        if delete_imported && sink.next_slot() >= done.end_slot {
            let _ = fs::remove_file(&spath);
            let _ = fs::rename(
                &dpath,
                import_dir.join(format!("epoch-{epoch:04}.imported.json")),
            );
        }
    }
    Ok(total_scanned)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slices_jsonl_at_start_and_end_slot_boundaries() {
        let input = b"{\"slot\":100,\"a\":1}\n{\"slot\":105,\"a\":2}\n{\"slot\":110,\"a\":3}\n";
        let from_105 = filter_jsonl(input, |s| s >= 105).unwrap();
        assert_eq!(
            from_105,
            b"{\"slot\":105,\"a\":2}\n{\"slot\":110,\"a\":3}\n"
        );
        let below_110 = filter_jsonl(&from_105, |s| s < 110).unwrap();
        assert_eq!(below_110, b"{\"slot\":105,\"a\":2}\n");
        // Verify overlapping frame block-count clamping keeps blocks <= end - start.
        let frame_start = 182_780_100u64;
        let frame_end = 182_780_200u64;
        let frame_blocks = 95u64;
        let db_next = 182_780_169u64;
        let span = frame_end - db_next;
        assert!(frame_start < db_next);
        assert_eq!(frame_blocks.min(span), 31);
    }
}
