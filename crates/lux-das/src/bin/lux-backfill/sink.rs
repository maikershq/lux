//! Two-tier archive sink: spools decoded batches onto fast local storage when the
//! archive drive is busy (`--flush-permit` absent/stale) and drains coalesced
//! multi-frame commits to SQLite when the archive drive has spare capacity.
use std::{
    io::{Error, Result},
    path::PathBuf,
    time::{Duration, Instant},
};

use lux_das::{archive::Archive, source::Source};
use serde_json::Value;

use crate::spool::{MirrorState, Spool, SpoolFrame, permit_fresh};

const META_SYNC_INTERVAL: Duration = Duration::from_secs(4);
const FLUSH_INTERVAL: Duration = Duration::from_secs(10);
const COALESCE_MAX_JSONL: usize = 4 << 20;
const COALESCE_MAX_FRAMES: usize = 64;

pub struct SinkConfig {
    pub index_db: String,
    pub max_bytes: u64,
    pub from: u64,
    pub census_ttl_secs: u64,
    pub until: Option<u64>,
    pub selecting: bool,
    pub bulk_staging: bool,
    pub cache_mib: u64,
    pub stage_dir: Option<PathBuf>,
    pub stage_max_bytes: u64,
    pub flush_permit: Option<PathBuf>,
}

pub struct Sink {
    cfg: SinkConfig,
    rpc: Source,
    db: Option<Archive>,
    spool: Option<Spool>,
    meta: MirrorState,
    spool_batches: u64,
    last_meta_save: Instant,
    last_flush: Instant,
    meta_dirty: bool,
}

impl Sink {
    pub async fn open(cfg: SinkConfig, rpc: Source) -> Result<Self> {
        let spool = match &cfg.stage_dir {
            Some(dir) => Some(Spool::open(dir.clone(), cfg.stage_max_bytes)?),
            None => None,
        };
        let can_flush = permit_fresh(cfg.flush_permit.as_deref());
        let existing_meta = match &spool {
            Some(s) => s.load_meta()?,
            None => None,
        };

        // Fast path: archive disk is busy and we already have a mirrored cursor+census on SSD.
        // Do NOT open index_db at all so the shared archive disk sees 0.00 IOPS!
        if !can_flush {
            if let (Some(sp), Some(mut meta)) = (spool, existing_meta) {
                if meta.from != cfg.from {
                    return Err(Error::other("archive start differs from staged origin"));
                }
                if meta.selecting != cfg.selecting {
                    return Err(Error::other(
                        "flush permit required when switching selection mode",
                    ));
                }
                sp.repair_tail()?;
                let count = sp.catch_up_meta(&mut meta)?;
                sp.save_meta(&meta)?;
                return Ok(Self {
                    cfg,
                    rpc,
                    db: None,
                    spool: Some(sp),
                    meta,
                    spool_batches: count,
                    last_meta_save: Instant::now(),
                    last_flush: Instant::now(),
                    meta_dirty: false,
                });
            }
            return Err(Error::other(
                "flush permit required to initialize archive or stage mirror",
            ));
        }

        let db = Self::open_archive(&cfg, &rpc).await?;
        let status = db.status().map_err(Error::other)?;
        let tip = if cfg.selecting {
            db.selection_tip().map_err(Error::other)?
        } else {
            None
        };
        let meta = MirrorState::from_status(&status, cfg.selecting, tip)?;
        let spool_batches = match &spool {
            Some(s) => s.repair_tail()?.1,
            None => 0,
        };
        let mut sink = Self {
            cfg,
            rpc,
            db: Some(db),
            spool,
            meta,
            spool_batches,
            last_meta_save: Instant::now(),
            last_flush: Instant::now(),
            meta_dirty: false,
        };
        sink.flush_spool(&|| Ok(())).await?;
        sink.sync_meta()?;
        Ok(sink)
    }

    async fn open_archive(cfg: &SinkConfig, rpc: &Source) -> Result<Archive> {
        let mut db = Archive::open_cached(
            rpc,
            &cfg.index_db,
            cfg.max_bytes,
            cfg.from,
            cfg.census_ttl_secs,
            cfg.until,
        )
        .await
        .map_err(Error::other)?;
        if cfg.bulk_staging {
            db.enable_bulk(cfg.cache_mib).map_err(Error::other)?;
        } else {
            db.configure_cache(cfg.cache_mib).map_err(Error::other)?;
        }
        if cfg.selecting {
            db.select().map_err(Error::other)?;
        }
        Ok(db)
    }

    pub fn next_slot(&self) -> u64 {
        self.meta.active_next()
    }

    pub fn floor(&self) -> u64 {
        self.meta.floor
    }

    pub fn selection_tip(&self) -> Option<String> {
        self.meta.tip.clone()
    }

    pub fn status(&self) -> Result<Value> {
        let spool_bytes = self.spool.as_ref().map_or(0, Spool::size_bytes);
        if let Some(db) = &self.db
            && self.spool_batches == 0
        {
            let mut s = db.status().map_err(Error::other)?;
            if self.spool.is_some() {
                s["spoolBytes"] = spool_bytes.into();
                s["spoolBatches"] = 0u64.into();
            }
            return Ok(s);
        }
        Ok(self.meta.to_status(spool_bytes, self.spool_batches))
    }

    pub fn archive_mut(&mut self) -> Result<&mut Archive> {
        self.db
            .as_mut()
            .ok_or_else(|| Error::other("archive database not open (flush permit inactive)"))
    }

    pub fn sync_meta(&mut self) -> Result<()> {
        if let Some(db) = &self.db {
            let status = db.status().map_err(Error::other)?;
            let tip = if self.cfg.selecting {
                db.selection_tip().map_err(Error::other)?
            } else {
                None
            };
            self.meta = MirrorState::from_status(&status, self.cfg.selecting, tip)?;
        }
        if let Some(sp) = &self.spool {
            sp.save_meta(&self.meta)?;
        }
        self.last_meta_save = Instant::now();
        self.meta_dirty = false;
        Ok(())
    }

    pub fn flush_meta_if_dirty(&mut self) -> Result<()> {
        if self.meta_dirty
            && let Some(sp) = &self.spool
        {
            sp.save_meta(&self.meta)?;
            self.last_meta_save = Instant::now();
            self.meta_dirty = false;
        }
        Ok(())
    }

    pub fn can_flush(&self) -> bool {
        permit_fresh(self.cfg.flush_permit.as_deref())
    }

    pub fn has_spool_space(&self) -> bool {
        self.spool.as_ref().is_none_or(Spool::has_space)
    }

    /// Drain spooled frames into SQLite in coalesced multi-frame transactions
    /// while `flush_permit` stays fresh.
    pub async fn flush_spool(&mut self, check_permit: &dyn Fn() -> Result<()>) -> Result<bool> {
        let Some(sp) = self.spool.as_ref() else {
            return Ok(true);
        };
        if sp.size_bytes() == 0 {
            self.spool_batches = 0;
            return Ok(true);
        }
        if !self.can_flush() {
            self.db = None;
            return Ok(false);
        }
        if self.db.is_none() {
            self.db = Some(Self::open_archive(&self.cfg, &self.rpc).await?);
        }
        let mut offset = 0u64;
        let mut committed_offset = 0u64;
        let mut flushed_all = true;

        // Accumulate contiguous spool frames into one SQLite commit to cut HDD fsyncs.
        let mut grp_start = 0u64;
        let mut grp_end = 0u64;
        let mut grp_blocks = 0u64;
        let mut grp_bytes = 0u64;
        let mut grp_tip: Option<String> = None;
        let mut grp_jsonl: Vec<u8> = Vec::new();
        let mut grp_frames = 0usize;

        let commit_group = |db: &mut Archive,
                            grp_start: u64,
                            grp_end: u64,
                            grp_blocks: u64,
                            grp_bytes: u64,
                            grp_jsonl: &mut Vec<u8>,
                            grp_tip: &mut Option<String>|
         -> Result<()> {
            db.commit_linked(
                grp_start,
                grp_end,
                grp_blocks,
                grp_bytes,
                grp_jsonl,
                grp_tip.as_deref(),
            )
            .map_err(Error::other)?;
            grp_jsonl.clear();
            *grp_tip = None;
            Ok(())
        };

        while let Some((next_off, frame)) = self.spool.as_ref().unwrap().read_next(offset)? {
            check_permit()?;
            if !self.can_flush() {
                flushed_all = false;
                break;
            }
            let db = self.db.as_mut().unwrap();
            let db_next = db.next_slot();
            if frame.end <= db_next {
                offset = next_off;
                committed_offset = next_off;
                self.spool_batches = self.spool_batches.saturating_sub(1);
                continue;
            }
            if grp_frames == 0 {
                grp_start = frame.start;
                grp_end = frame.end;
                grp_blocks = frame.blocks;
                grp_bytes = frame.bytes;
                grp_tip = frame.tip;
                grp_jsonl.extend_from_slice(&frame.jsonl);
                grp_frames = 1;
            } else if frame.start == grp_end
                && grp_jsonl.len() + frame.jsonl.len() <= COALESCE_MAX_JSONL
                && grp_frames < COALESCE_MAX_FRAMES
            {
                grp_end = frame.end;
                grp_blocks += frame.blocks;
                grp_bytes += frame.bytes;
                grp_tip = frame.tip;
                grp_jsonl.extend_from_slice(&frame.jsonl);
                grp_frames += 1;
            } else {
                commit_group(
                    db,
                    grp_start,
                    grp_end,
                    grp_blocks,
                    grp_bytes,
                    &mut grp_jsonl,
                    &mut grp_tip,
                )?;
                committed_offset = offset;
                grp_start = frame.start;
                grp_end = frame.end;
                grp_blocks = frame.blocks;
                grp_bytes = frame.bytes;
                grp_tip = frame.tip;
                grp_jsonl.extend_from_slice(&frame.jsonl);
                grp_frames = 1;
            }
            offset = next_off;
            self.spool_batches = self.spool_batches.saturating_sub(1);
            if grp_frames >= COALESCE_MAX_FRAMES || grp_jsonl.len() >= COALESCE_MAX_JSONL {
                commit_group(
                    db,
                    grp_start,
                    grp_end,
                    grp_blocks,
                    grp_bytes,
                    &mut grp_jsonl,
                    &mut grp_tip,
                )?;
                committed_offset = offset;
                grp_frames = 0;
            }
        }
        if grp_frames > 0 && self.can_flush() {
            let db = self.db.as_mut().unwrap();
            commit_group(
                db,
                grp_start,
                grp_end,
                grp_blocks,
                grp_bytes,
                &mut grp_jsonl,
                &mut grp_tip,
            )?;
            committed_offset = offset;
        } else if grp_frames > 0 {
            flushed_all = false;
        }
        let sp = self.spool.as_ref().unwrap();
        if flushed_all {
            sp.clear()?;
            self.spool_batches = 0;
        } else {
            sp.compact_from(committed_offset)?;
            self.db = None;
        }
        self.sync_meta()?;
        self.last_flush = Instant::now();
        Ok(flushed_all)
    }

    /// Stage one ordered decoded batch. When a local spool is configured, always
    /// buffer on fast local storage first and drain coalesced multi-frame commits to
    /// SQLite only periodically while `flush_permit` is active — cutting archive-disk
    /// fsyncs by up to 64x and keeping the hot decode pipeline free of HDD stalls.
    pub async fn commit_batch(
        &mut self,
        frame: SpoolFrame,
        check_permit: &dyn Fn() -> Result<()>,
    ) -> Result<bool> {
        if self.spool.is_none() {
            let db = self.archive_mut()?;
            db.commit_linked(
                frame.start,
                frame.end,
                frame.blocks,
                frame.bytes,
                &frame.jsonl,
                frame.tip.as_deref(),
            )
            .map_err(Error::other)?;
            self.sync_meta()?;
            return Ok(true);
        }

        if !self.can_flush() {
            // Release archive handle immediately so zero archive-disk I/O occurs while busy.
            self.db = None;
        }
        let has_space_before = self.spool.as_ref().unwrap().has_space();
        if !has_space_before {
            if self.can_flush() {
                self.flush_spool(check_permit).await?;
            }
            if !self.spool.as_ref().unwrap().has_space() {
                return Ok(false);
            }
        }

        let sp = self.spool.as_ref().unwrap();
        let line_count = frame.jsonl.iter().filter(|&&b| b == b'\n').count() as u64;
        let should_sync = self.last_meta_save.elapsed() >= META_SYNC_INTERVAL;
        sp.append(&frame, should_sync)?;
        self.spool_batches += 1;
        self.meta
            .advance(frame.end, frame.blocks, frame.bytes, line_count, frame.tip);
        if should_sync {
            sp.save_meta(&self.meta)?;
            self.last_meta_save = Instant::now();
            self.meta_dirty = false;
        } else {
            self.meta_dirty = true;
        }

        let sp_full = !sp.has_space();
        let due_flush = self.spool_batches >= COALESCE_MAX_FRAMES as u64
            || self.last_flush.elapsed() >= FLUSH_INTERVAL
            || sp_full;
        if due_flush && self.can_flush() {
            self.flush_spool(check_permit).await?;
        }
        Ok(self.spool.as_ref().unwrap().has_space())
    }
}
