//! Exclusive, forward-only staging for complete archive ranges. Never publishes.
mod prefix;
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
}

impl Archive {
    pub async fn open(
        rpc: &str,
        path: &str,
        max_bytes: u64,
        from: u64,
    ) -> Result<Self, &'static str> {
        let source = Source::new(rpc)?;
        let snap = Census::read(&source, [0, 0]).await.map_err(message)?;
        Self::resume(path, max_bytes, from, snap)
    }

    fn resume(path: &str, max_bytes: u64, from: u64, snap: Census) -> Result<Self, &'static str> {
        let mut db = Store::full(path, Some(max_bytes)).map_err(message)?;
        // Keep dirty pages in the cache while writing each bounded batch. Limit
        // rollback-journal growth to this transaction, independent of file size.
        db.db
            .execute_batch("PRAGMA cache_spill=OFF; PRAGMA journal_size_limit=0;")
            .map_err(|_| STORAGE)?;
        let tx = db.db.transaction().map_err(|_| STORAGE)?;
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS archive_seed(slot INTEGER PRIMARY KEY,bytes INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS archive_prefix(id INTEGER PRIMARY KEY CHECK(id=1), trees INTEGER NOT NULL);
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
        Ok(Self { db, snap, next })
    }

    pub fn next_slot(&self) -> u64 {
        self.next
    }

    /// The caller attests every slot in [start, end) was decoded or explicitly
    /// skipped. Bytes count archive input, independent of selected JSONL size.
    pub fn commit(
        &mut self,
        start: u64,
        end: u64,
        blocks: u64,
        bytes: u64,
        jsonl: &[u8],
    ) -> Result<Value, &'static str> {
        if start != self.next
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
        let report = import::load(jsonl, &self.snap.entries, &mut self.db).map_err(message)?;
        let transactions = report["transactions"].as_u64().ok_or(STORAGE)?;
        let events = report["events"].as_u64().ok_or(STORAGE)?;
        let changed = self
            .db
            .db
            .execute(
                "UPDATE archive_cursor SET next_slot=?,blocks=blocks+?,bytes=bytes+?,
                transactions=transactions+?,events=events+?,staged=staged+uncounted,uncounted=0
             WHERE id=1 AND next_slot=?",
                params![end, blocks, bytes, transactions, events, start],
            )
            .map_err(|_| STORAGE)?;
        if changed != 1 {
            return Err(STORAGE);
        }
        self.next = end;
        Ok(report)
    }

    pub fn status(&self) -> Result<Value, &'static str> {
        let catalog = self.db.chain_stats().map_err(message)?;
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
                        "catalog": catalog,
                    }))
                },
            )
            .map_err(|_| STORAGE)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{key, proof::Commitment};
    use base64::{Engine, engine::general_purpose::STANDARD};
    use lux_wire::types::Pubkey;

    const FROM: u64 = 456_560_202;
    const END: u64 = 456_616_105;

    fn fixture() -> (Census, Vec<Value>) {
        let mut f: Value =
            serde_json::from_str(include_str!("../tests/fixtures/replay-v1.json")).unwrap();
        let root = STANDARD.decode(f["root"].as_str().unwrap()).unwrap();
        let c = Commitment {
            tree: key(&f["tree"]).unwrap(),
            root: Pubkey::from_slice(&root).unwrap(),
            version: 1,
            depth: 12,
        };
        let mut snap = Census {
            slots: [END; 2],
            ..Default::default()
        };
        snap.entries.insert(c.tree, (c, 4));
        (
            snap,
            std::mem::take(f["transactions"].as_array_mut().unwrap()),
        )
    }

    fn open(path: &str, from: u64) -> Result<Archive, &'static str> {
        Archive::resume(path, 1 << 20, from, fixture().0)
    }

    #[test]
    fn rejects_gaps_overlaps_wrong_slots_and_incomplete_catalog() {
        let mut a = open(":memory:", 0).unwrap();
        let row = fixture().1[0].to_string();
        assert!(a.commit(1, 2, 0, 0, &[]).is_err());
        assert!(a.commit(0, 0, 0, 0, &[]).is_err());
        assert!(a.commit(0, 1, 2, 0, &[]).is_err());
        assert!(a.commit(0, END, 0, 0, row.as_bytes()).is_err());
        assert!(a.commit(0, END - 1, 1, 1, row.as_bytes()).is_err());
        assert!(a.commit(0, END + 2, 1, 1, &[]).is_err());
        assert_eq!(a.next_slot(), 0);
        a.commit(0, END, 0, 19, &[]).unwrap();
        assert!(a.commit(0, END, 0, 19, &[]).is_err());
        assert!(a.commit(END, END + 1, 1, 1, row.as_bytes()).is_err());
        let status = a.status().unwrap();
        assert_eq!(status["next"], END);
        assert_eq!(status["bytes"], 19);
        assert_eq!(status["blocks"], 0);
        assert_eq!(status["catalog"]["storedPending"], 0);
    }

    #[test]
    fn checkpoint_failure_replays_after_restart_without_double_counting() {
        let path = std::env::temp_dir().join(format!(
            "lux-archive-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let name = path.to_str().unwrap();
        let mut a = open(name, FROM).unwrap();
        let (_, txs) = fixture();
        let input = txs
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        a.db.db
            .execute_batch(
                "CREATE TEMP TRIGGER fail BEFORE UPDATE OF next_slot ON archive_cursor
             BEGIN SELECT RAISE(ABORT,'checkpoint failure'); END;",
            )
            .unwrap();
        assert!(a.commit(FROM, END, 5, 800, input.as_bytes()).is_err());
        assert_eq!(a.next_slot(), FROM);
        let s = a.status().unwrap();
        assert_eq!(s["catalog"]["storedPending"], 4);
        assert_eq!(s["transactions"], 0);
        drop(a);

        assert!(open(name, FROM + 1).is_err());
        let mut a = open(name, FROM).unwrap();
        assert_eq!(a.next_slot(), FROM);
        let summary = a.commit(FROM, END, 5, 800, input.as_bytes()).unwrap();
        assert_eq!(summary["staged"], 0);
        drop(a);
        let mut a = open(name, FROM).unwrap();
        assert_eq!(a.next_slot(), END);
        a.commit(END, END + 1, 1, 12, &[]).unwrap();
        let s = a.status().unwrap();
        assert_eq!(s["from"], FROM);
        assert_eq!(s["next"], END + 1);
        assert_eq!(s["blocks"], 6);
        assert_eq!(s["bytes"], 812);
        assert_eq!(s["transactions"], 5);
        assert_eq!(s["events"], 4);
        assert_eq!(s["staged"], 4);
        assert_eq!(s["catalog"]["ready"], 0);
        drop(a);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn partial_import_deduplicates_before_checkpoint() {
        let mut a = open(":memory:", FROM).unwrap();
        let (_, mut txs) = fixture();
        let mut input = String::new();
        for tx in &mut txs[..3] {
            tx["meta"]["logMessages"] = json!(["x".repeat(180 * 1024)]);
            input.push_str(&format!("{tx}\n"));
        }
        let bad = format!("{input}{}", json!({"slot":FROM}));
        assert!(a.commit(FROM, END, 5, 800, bad.as_bytes()).is_err());
        assert_eq!(a.next_slot(), FROM);
        assert_eq!(a.status().unwrap()["catalog"]["storedPending"], 2);
        let summary = a.commit(FROM, END, 5, 800, input.as_bytes()).unwrap();
        assert_eq!(summary["staged"], 1);
        assert_eq!(a.status().unwrap()["staged"], 3);
    }

    #[test]
    fn page_ceiling_failure_preserves_cursor_and_previous_data() {
        let mut a = open(":memory:", FROM).unwrap();
        let db = &a.db.db;
        let size = a.status().unwrap()["catalog"]["databaseBytes"]
            .as_u64()
            .unwrap();
        let page: u64 = db.query_row("PRAGMA page_size", [], |r| r.get(0)).unwrap();
        db.execute_batch(&format!("PRAGMA max_page_count={}; CREATE TEMP TRIGGER exhaust BEFORE UPDATE OF next_slot ON archive_cursor BEGIN INSERT INTO node(t,k,v) VALUES(1,1,zeroblob(131072)); END;",size/page)).unwrap();
        assert!(a.commit(FROM, FROM + 1, 1, 512, &[]).is_err());
        assert_eq!(a.next_slot(), FROM);
        assert_eq!(a.status().unwrap()["catalog"]["databaseBytes"], size);
        assert_eq!(a.status().unwrap()["next"], FROM);
        a.db.db.execute_batch("DROP TRIGGER exhaust").unwrap();
        a.commit(FROM, FROM + 1, 1, 512, &[]).unwrap();
    }
}
