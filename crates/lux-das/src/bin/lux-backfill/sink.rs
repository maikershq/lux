//! Two-tier archive sink: spools decoded batches onto fast local storage when the
//! archive drive is busy (`--flush-permit` absent/stale) and drains coalesced
//! sorted commits to SQLite when the archive drive has spare capacity.
use std::{
    io::{Error, Result},
    path::PathBuf,
};

use lux_das::{archive::Archive, source::Source};
use serde_json::Value;

use crate::spool::{MirrorState, Spool, SpoolFrame, permit_fresh};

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
            if let (Some(sp), Some(meta)) = (spool, existing_meta) {
                if meta.from != cfg.from {
                    return Err(Error::other("archive start differs from staged origin"));
                }
                if meta.selecting != cfg.selecting {
                    return Err(Error::other(
                        "flush permit required when switching selection mode",
                    ));
                }
                let (_, count) = sp.repair_tail()?;
                return Ok(Self {
                    cfg,
                    rpc,
                    db: None,
                    spool: Some(sp),
                    meta,
                    spool_batches: count,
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
        Ok(())
    }

    pub fn can_flush(&self) -> bool {
        permit_fresh(self.cfg.flush_permit.as_deref())
    }

    pub fn has_spool_space(&self) -> bool {
        self.spool.as_ref().is_none_or(Spool::has_space)
    }

    /// Drain spooled frames into SQLite while `flush_permit` stays fresh.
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
        let mut flushed_all = true;
        while let Some((next_off, frame)) = self.spool.as_ref().unwrap().read_next(offset)? {
            check_permit()?;
            if !self.can_flush() {
                flushed_all = false;
                break;
            }
            let db = self.db.as_mut().unwrap();
            if frame.end > db.next_slot() {
                db.commit_linked(
                    frame.start,
                    frame.end,
                    frame.blocks,
                    frame.bytes,
                    &frame.jsonl,
                    frame.tip.as_deref(),
                )
                .map_err(Error::other)?;
            }
            offset = next_off;
            self.spool_batches = self.spool_batches.saturating_sub(1);
        }
        let sp = self.spool.as_ref().unwrap();
        if flushed_all {
            sp.clear()?;
            self.spool_batches = 0;
        } else {
            sp.compact_from(offset)?;
            self.db = None;
        }
        self.sync_meta()?;
        Ok(flushed_all)
    }

    /// Stage one ordered decoded batch. Writes directly to SQLite when allowed, or
    /// appends to the fast local spool when the archive disk is busy.
    /// Returns `Ok(false)` when the spool hits `--stage-max-mib` so the worker yields cleanly.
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

        if self.can_flush() {
            if self.flush_spool(check_permit).await? {
                if self.db.is_none() {
                    self.db = Some(Self::open_archive(&self.cfg, &self.rpc).await?);
                }
                let db = self.db.as_mut().unwrap();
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
        } else {
            // Release W: handle immediately so zero archive-disk I/O occurs while busy.
            self.db = None;
        }

        let sp = self.spool.as_ref().unwrap();
        if !sp.has_space() {
            return Ok(false);
        }
        let line_count = frame.jsonl.iter().filter(|&&b| b == b'\n').count() as u64;
        sp.append(&frame)?;
        self.spool_batches += 1;
        if self.meta.selecting {
            self.meta.selected_next = Some(frame.end);
            self.meta.selected_blocks += frame.blocks;
            self.meta.selected_bytes += frame.bytes;
            self.meta.selected_transactions += line_count;
            self.meta.tip = frame.tip;
        } else {
            self.meta.next = frame.end;
            self.meta.blocks += frame.blocks;
            self.meta.bytes += frame.bytes;
            self.meta.transactions += line_count;
        }
        sp.save_meta(&self.meta)?;
        Ok(sp.has_space())
    }
}
