//! Exclusive, forward-only staging for complete archive ranges. Never publishes.
pub(crate) mod bulk;
mod census_cache;
mod prefix;
pub mod signatures;
use crate::{Error, Source, catalog::Census, import, store::Store};
use rusqlite::{OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Value, json};

const STORAGE: &str = "archive checkpoint storage error";
const INVALID: &str = "invalid archive range or transaction slot";

fn message(e: Error) -> &'static str {
    e.details().1
}

/// One writer owns the database and one finalized inventory for its lifetime.
pub struct Archive {
    db: Store,
    snap: Census,
    next: u64,
    selecting: bool,
    bulk: bool,
}

impl Archive {
    pub async fn open(
        rpc: &str,
        path: &str,
        max_bytes: u64,
        from: u64,
    ) -> Result<Self, &'static str> {
        let source = Source::new(rpc)?.with_retries(6);
        Self::open_cached(&source, path, max_bytes, from, 0, None).await
    }

    /// Open archive DB, reusing a cached SQLite census within `census_ttl_secs`
    /// to avoid repeating heavy `getProgramAccounts` scans on worker restarts.
    pub async fn open_cached(
        source: &Source,
        path: &str,
        max_bytes: u64,
        from: u64,
        census_ttl_secs: u64,
        min_floor: Option<u64>,
    ) -> Result<Self, &'static str> {
        let mut db = Store::full(path, Some(max_bytes)).map_err(message)?;
        // Keep dirty pages in the cache while writing each bounded batch. Limit
        // rollback-journal growth to this transaction, independent of file size.
        db.db
            .execute_batch("PRAGMA cache_spill=OFF; PRAGMA journal_size_limit=0;")
            .map_err(|_| STORAGE)?;
        census_cache::init_tables(&db.db)?;
        let now = census_cache::now_unix();
        let snap = if let Some(cached) =
            census_cache::load_fresh(&db.db, census_ttl_secs, min_floor, now)?
        {
            cached
        } else {
            let fresh = Census::read(source, [0, 0]).await.map_err(message)?;
            census_cache::save(&mut db.db, &fresh, now)?;
            fresh
        };
        Self::resume_store(db, from, snap)
    }

    #[cfg(test)]
    fn resume(path: &str, max_bytes: u64, from: u64, snap: Census) -> Result<Self, &'static str> {
        let db = Store::full(path, Some(max_bytes)).map_err(message)?;
        db.db
            .execute_batch("PRAGMA cache_spill=OFF; PRAGMA journal_size_limit=0;")
            .map_err(|_| STORAGE)?;
        Self::resume_store(db, from, snap)
    }

    fn resume_store(mut db: Store, from: u64, snap: Census) -> Result<Self, &'static str> {
        let tx = db.db.transaction().map_err(|_| STORAGE)?;
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS archive_seed(slot INTEGER PRIMARY KEY,bytes INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS archive_prefix(id INTEGER PRIMARY KEY CHECK(id=1), trees INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS archive_selection(
                id INTEGER PRIMARY KEY CHECK(id=1),
                next_slot INTEGER NOT NULL,
                tip TEXT,
                blocks INTEGER NOT NULL DEFAULT 0,
                bytes INTEGER NOT NULL DEFAULT 0,
                transactions INTEGER NOT NULL DEFAULT 0,
                events INTEGER NOT NULL DEFAULT 0
             ) STRICT;
             CREATE TABLE IF NOT EXISTS archive_cursor(
                id INTEGER PRIMARY KEY CHECK(id=1),
                origin INTEGER NOT NULL CHECK(origin>=0),
                next_slot INTEGER NOT NULL CHECK(next_slot>=origin),
                blocks INTEGER NOT NULL DEFAULT 0,
                bytes INTEGER NOT NULL DEFAULT 0,
                transactions INTEGER NOT NULL DEFAULT 0,
                events INTEGER NOT NULL DEFAULT 0,
                staged INTEGER NOT NULL DEFAULT 0,
                uncounted INTEGER NOT NULL DEFAULT 0
             ) STRICT;",
        )
        .map_err(|_| STORAGE)?;
        let prior = tx
            .query_row(
                "SELECT origin,next_slot FROM archive_cursor WHERE id=1",
                [],
                |r| Ok((r.get::<_, u64>(0)?, r.get::<_, u64>(1)?)),
            )
            .optional()
            .map_err(|_| STORAGE)?;
        let next = match prior {
            Some((origin, next)) if origin == from => next,
            Some(_) => return Err("archive start differs from saved origin"),
            None => {
                tx.execute(
                    "INSERT INTO archive_cursor(id,origin,next_slot) VALUES(1,?1,?1)",
                    [from],
                )
                .map_err(|_| STORAGE)?;
                from
            }
        };
        // Store::import commits in bounded batches. Preserve actual inserts in that
        // same transaction even if a later batch or the final checkpoint fails.
        // The trigger exists only while this archive connection is open.
        tx.execute_batch(
            "CREATE TEMP TRIGGER archive_inserts AFTER UPDATE OF seen ON main.tree
             WHEN NEW.seen > OLD.seen BEGIN
                UPDATE archive_cursor SET uncounted=uncounted+(NEW.seen-OLD.seen) WHERE id=1;
             END;",
        )
        .map_err(|_| STORAGE)?;
        tx.commit().map_err(|_| STORAGE)?;
        db.reconcile(&snap).map_err(message)?;
        let bulk = bulk::is_bulk_pending(&db.db).map_err(message)?;
        Ok(Self {
            db,
            snap,
            next,
            selecting: false,
            bulk,
        })
    }

    pub fn configure_cache(&self, cache_mib: u64) -> Result<(), &'static str> {
        bulk::configure_cache(&self.db.db, cache_mib)
    }

    pub fn enable_bulk(&mut self, cache_mib: u64) -> Result<(), &'static str> {
        bulk::enable_bulk(&mut self.db.db, cache_mib)?;
        self.bulk = true;
        Ok(())
    }

    pub fn is_bulk(&self) -> bool {
        self.bulk
    }

    pub fn finalize(&mut self) -> Result<Value, &'static str> {
        let report = bulk::finalize(&mut self.db, &self.snap.entries)?;
        self.bulk = false;
        Ok(report)
    }

    pub fn next_slot(&self) -> u64 {
        self.next
    }

    /// Reuse confirmed raw work but never let candidate discovery advance
    /// the complete CAR scan. No selection cursor authorizes serving.
    pub fn select(&mut self) -> Result<(), &'static str> {
        self.next = self
            .db
            .db
            .query_row(
                "INSERT INTO archive_selection(id,next_slot)
             VALUES(1,(SELECT next_slot FROM archive_cursor WHERE id=1))
             ON CONFLICT(id) DO UPDATE SET tip=CASE WHEN next_slot>=excluded.next_slot THEN tip END,next_slot=max(next_slot,excluded.next_slot)
             RETURNING next_slot",
                [],
                |r| r.get(0),
            )
            .map_err(|_| STORAGE)?;
        self.selecting = true;
        Ok(())
    }

    /// Checkpoint either a complete CAR interval or a filtered candidate
    /// interval. Selection and raw counts stay distinct across restarts.
    pub fn commit(
        &mut self,
        start: u64,
        end: u64,
        blocks: u64,
        bytes: u64,
        jsonl: &[u8],
    ) -> Result<Value, &'static str> {
        self.commit_linked(start, end, blocks, bytes, jsonl, None)
    }

    pub fn selection_tip(&self) -> Result<Option<String>, &'static str> {
        self.db
            .db
            .query_row("SELECT tip FROM archive_selection WHERE id=1", [], |row| {
                row.get(0)
            })
            .map_err(|_| STORAGE)
    }

    pub fn commit_linked(
        &mut self,
        start: u64,
        end: u64,
        blocks: u64,
        bytes: u64,
        jsonl: &[u8],
        tip: Option<&str>,
    ) -> Result<Value, &'static str> {
        if tip.is_some_and(|s| {
            !self.selecting
                || blocks == 0
                || s.len() > 44
                || s.parse::<lux_wire::types::Hash>().is_err()
        }) || start != self.next
            || end <= start
            || blocks > end - start
            || (blocks == 0 && !jsonl.is_empty())
        {
            return Err(INVALID);
        }
        if self.snap.slots.iter().any(|&slot| slot < end - 1) {
            return Err(message(Error::Behind));
        }
        // Check both raw and RPC-wrapped rows before staging any batch.
        #[derive(Deserialize)]
        struct Slot {
            slot: u64,
        }
        #[derive(Deserialize)]
        struct Row {
            slot: Option<u64>,
            result: Option<Slot>,
        }
        for line in jsonl.split_inclusive(|&b| b == b'\n') {
            let row: Row = serde_json::from_slice(line).map_err(|_| INVALID)?;
            let slot = row.result.map(|s| s.slot).or(row.slot).ok_or(INVALID)?;
            if !(start..end).contains(&slot) {
                return Err(INVALID);
            }
        }
        let report = import::load_with_mode(jsonl, &self.snap.entries, &mut self.db, self.bulk)
            .map_err(message)?;
        let transactions = report["transactions"].as_u64().ok_or(STORAGE)?;
        let events = report["events"].as_u64().ok_or(STORAGE)?;
        let tx = self.db.db.transaction().map_err(|_| STORAGE)?;
        let advance = if self.selecting {
            "UPDATE archive_selection SET next_slot=?,blocks=blocks+?,bytes=bytes+?,
                transactions=transactions+?,events=events+? WHERE id=1 AND next_slot=?"
        } else {
            "UPDATE archive_cursor SET next_slot=?,blocks=blocks+?,bytes=bytes+?,
                transactions=transactions+?,events=events+? WHERE id=1 AND next_slot=?"
        };
        if tx
            .execute(
                advance,
                params![end, blocks, bytes, transactions, events, start],
            )
            .map_err(|_| STORAGE)?
            != 1
        {
            return Err(STORAGE);
        }
        if self.selecting {
            tx.execute("UPDATE archive_selection SET tip=? WHERE id=1", [tip])
                .map_err(|_| STORAGE)?;
        }
        tx.execute(
            "UPDATE archive_cursor SET staged=staged+uncounted,uncounted=0 WHERE id=1",
            [],
        )
        .map_err(|_| STORAGE)?;
        tx.commit().map_err(|_| STORAGE)?;
        self.next = end;
        Ok(report)
    }

    pub fn status(&self) -> Result<Value, &'static str> {
        let catalog = self.db.chain_stats().map_err(message)?;
        let selected=self.db.db.query_row(
            "SELECT next_slot,blocks,bytes,transactions,events FROM archive_selection WHERE id=1",
            [],|r|Ok(json!({"next":r.get::<_,u64>(0)?,"blocks":r.get::<_,u64>(1)?,
                "bytes":r.get::<_,u64>(2)?,"transactions":r.get::<_,u64>(3)?,
                "events":r.get::<_,u64>(4)?}))).optional().map_err(|_|STORAGE)?;
        self.db
            .db
            .query_row(
                "SELECT origin,next_slot,blocks,bytes,transactions,events,staged+uncounted,
                (SELECT count(*) FROM archive_seed),(SELECT coalesce(sum(bytes),0) FROM archive_seed),
                (SELECT trees FROM archive_prefix WHERE id=1)
             FROM archive_cursor WHERE id=1",
                [],
                |r| {
                    Ok(json!({
                        "selected":selected,
                        "from": r.get::<_, u64>(0)?,
                        "next": r.get::<_, u64>(1)?,
                        "blocks": r.get::<_, u64>(2)?,
                        "bytes": r.get::<_, u64>(3)?,
                        "transactions": r.get::<_, u64>(4)?,
                        "events": r.get::<_, u64>(5)?,
                        "staged": r.get::<_, u64>(6)?,
                        "seedBlocks": r.get::<_,u64>(7)?,
                        "seedBytes":r.get::<_,u64>(8)?,
                        "prefixVerifiedTrees":r.get::<_,Option<u64>>(9)?,
                        "bulkPending": self.bulk,
                        "catalog": catalog,
                    }))
                },
            )
            .map_err(|_| STORAGE)
    }
}

#[cfg(test)]
mod tests;
