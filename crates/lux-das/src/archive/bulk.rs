//! Bulk deferred staging: drop secondary indexes and skip per-batch Merkle node
//! rewrites during offline backfill, sort/coalesce writes by (t, pos, seq), and
//! finalize sequentially once before serving.
use std::collections::BTreeMap;

use lux_wire::types::Pubkey;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

use crate::{Error, events::Change, packed, proof::Commitment, record, store::Store, tiles};

const STORAGE: &str = "archive bulk staging storage error";

pub fn init_meta(db: &Connection) -> Result<(), &'static str> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS archive_meta(
            id INTEGER PRIMARY KEY CHECK(id=1),
            bulk_pending INTEGER NOT NULL DEFAULT 0
         ) STRICT;",
    )
    .map_err(|_| STORAGE)
}

pub fn is_bulk_pending(db: &Connection) -> Result<bool, Error> {
    let exists: u32 = db.query_row(
        "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='archive_meta'",
        [],
        |r| r.get(0),
    )?;
    if exists == 0 {
        return Ok(false);
    }
    let flag: Option<i64> = db
        .query_row(
            "SELECT bulk_pending FROM archive_meta WHERE id=1",
            [],
            |r| r.get(0),
        )
        .optional()?;
    Ok(flag.unwrap_or(0) != 0)
}

pub fn configure_cache(db: &Connection, cache_mib: u64) -> Result<(), &'static str> {
    let kib = cache_mib.clamp(4, 512) * 1024;
    // Never change temp_store after Store::open created TEMP tables/triggers.
    db.execute_batch(&format!("PRAGMA cache_size=-{kib};"))
        .map_err(|_| STORAGE)
}

pub fn enable_bulk(db: &mut Connection, cache_mib: u64) -> Result<(), &'static str> {
    configure_cache(db, cache_mib)?;
    db.execute_batch("PRAGMA synchronous=NORMAL;")
        .map_err(|_| STORAGE)?;
    let tx = db.transaction().map_err(|_| STORAGE)?;
    init_meta(&tx)?;
    tx.execute(
        "INSERT INTO archive_meta(id,bulk_pending) VALUES(1,1)
         ON CONFLICT(id) DO UPDATE SET bulk_pending=1",
        [],
    )
    .map_err(|_| STORAGE)?;
    tx.execute_batch(
        "DROP INDEX IF EXISTS asset_id;
         DROP INDEX IF EXISTS holder;
         DROP INDEX IF EXISTS collection;",
    )
    .map_err(|_| STORAGE)?;
    tx.commit().map_err(|_| STORAGE)
}

// Claim a contiguous interval [lo, hi] in pending, coalescing neighbors in one pass.
fn claim_interval(db: &Connection, t: i64, lo: u64, hi: u64) -> Result<u64, Error> {
    let mut new_count = 0u64;
    let mut cur = lo;
    while cur <= hi {
        let upper = db
            .prepare_cached(
                "SELECT coalesce(lo,seq),seq FROM pending WHERE t=? AND seq>=? ORDER BY seq LIMIT 1",
            )?
            .query_row(params![t, cur], |r| {
                Ok((r.get::<_, u64>(0)?, r.get::<_, u64>(1)?))
            })
            .optional()?;
        let seg_end = match upper {
            Some((u_lo, u_hi)) if u_lo <= cur => {
                cur = u_hi.saturating_add(1);
                continue;
            }
            Some((u_lo, _)) => hi.min(u_lo - 1),
            None => hi,
        };
        let left = db
            .prepare_cached("DELETE FROM pending WHERE t=? AND seq=? RETURNING coalesce(lo,seq)")?
            .query_row(params![t, cur - 1], |r| r.get::<_, u64>(0))
            .optional()?
            .unwrap_or(cur);
        if let Some((_, u_hi)) = upper.filter(|(u_lo, _)| *u_lo == seg_end + 1) {
            db.prepare_cached("UPDATE pending SET lo=? WHERE t=? AND seq=?")?
                .execute(params![left, t, u_hi])?;
        } else {
            db.prepare_cached("INSERT INTO pending(t,seq,lo) VALUES(?,?,?)")?
                .execute(params![t, seg_end, left])?;
        }
        new_count += seg_end - cur + 1;
        cur = seg_end.saturating_add(1);
    }
    Ok(new_count)
}

/// Apply a tree's changes in sorted (pos, seq) order, coalescing sequences and
/// multi-change positions in memory, and skipping Merkle `node` updates.
pub fn stage_tree_bulk(
    tx: &Connection,
    t: i64,
    c: Commitment,
    base: u64,
    mut changes: Vec<Change>,
) -> Result<u64, Error> {
    changes.retain(|ch| ch.seq > base);
    if changes.is_empty() {
        return Ok(0);
    }
    // Deduplicate and merge contiguous sequence numbers in memory.
    let mut seqs: Vec<u64> = changes.iter().map(|ch| ch.seq).collect();
    seqs.sort_unstable();
    seqs.dedup();

    // Check which sequences are actually new against pending intervals.
    let mut claimed = 0u64;
    let mut idx = 0;
    while idx < seqs.len() {
        let lo = seqs[idx];
        let mut hi = lo;
        while idx + 1 < seqs.len() && seqs[idx + 1] == hi + 1 {
            idx += 1;
            hi = seqs[idx];
        }
        claimed += claim_interval(tx, t, lo, hi)?;
        idx += 1;
    }
    if claimed == 0 {
        return Ok(0);
    }

    // Group by leaf position in ascending PK order so WITHOUT ROWID writes cluster sequentially.
    let mut by_pos: BTreeMap<u32, Vec<Change>> = BTreeMap::new();
    for ch in changes {
        by_pos.entry(ch.index).or_default().push(ch);
    }

    let mut delta = 0i64;
    for (pos, mut list) in by_pos {
        list.sort_unstable_by_key(|ch| ch.seq);
        let (mut old_seq, mut current) = {
            let mut stmt =
                tx.prepare_cached("SELECT asset,id,owner,grp,seq FROM leaf WHERE t=? AND pos=?")?;
            let mut q = stmt.query(params![t, pos])?;
            if let Some(r) = q.next()? {
                (r.get::<_, u64>(4)?, record::asset(r, c.tree, pos)?)
            } else {
                (0, None)
            }
        };
        let was_live = current.is_some();
        let mut newest_hash = None;
        for ch in list {
            let newer = ch.seq > old_seq;
            let (mut next, hint) = if newer {
                (ch.asset, current)
            } else {
                (current, ch.asset)
            };
            if let (Some(a), Some(h)) = (&mut next, hint) {
                record::carry_metadata(a, &h);
            }
            if newer {
                old_seq = ch.seq;
                newest_hash = Some(ch.hash);
            }
            current = next;
        }
        let blob = current.as_ref().map(packed::encode).transpose()?;
        if let Some(expected) = newest_hash
            && blob
                .as_ref()
                .map_or_else(|| expected.0 != [0; 32], |b| b[..32] != expected.0)
        {
            return Err(Error::Proof);
        }
        let r = current.as_ref().unwrap_or(&Value::Null);
        tx.prepare_cached(
            "INSERT OR REPLACE INTO leaf(t,pos,seq,id,owner,grp,asset) VALUES(?,?,?,?,?,?,?)",
        )?
        .execute(params![
            t,
            pos,
            old_seq,
            r["id"].as_str(),
            r["ownership"]["owner"].as_str(),
            r["grouping"][0]["group_value"].as_str(),
            blob
        ])?;
        delta += i64::from(current.is_some()) - i64::from(was_live);
    }

    tx.prepare_cached("UPDATE tree SET seen=seen+?,assets=assets+? WHERE t=?")?
        .execute(params![claimed, delta, t])?;
    Ok(claimed)
}

/// Rebuild Merkle `node` tiles for every populated tree, recreate secondary indexes
/// sequentially, and mark the database finalized for serving.
pub fn finalize(
    store: &mut Store,
    catalog: &BTreeMap<Pubkey, (Commitment, u64)>,
) -> Result<Value, &'static str> {
    let tx = store.db.transaction().map_err(|_| STORAGE)?;
    init_meta(&tx)?;
    let mut trees_rebuilt = 0u64;
    let mut nodes_written = 0u64;
    for (&tree, &(c, _)) in catalog {
        let Some(&t) = store.ids.get(&tree) else {
            continue;
        };
        let has_leaves: u32 = tx
            .prepare_cached("SELECT exists(SELECT 1 FROM leaf WHERE t=?)")
            .map_err(|_| STORAGE)?
            .query_row([t], |r| r.get(0))
            .map_err(|_| STORAGE)?;
        if has_leaves != 0 {
            nodes_written += tiles::rebuild_tree(&tx, t, c.depth).map_err(|_| STORAGE)?;
            trees_rebuilt += 1;
        }
    }
    tx.execute_batch(
        "CREATE UNIQUE INDEX IF NOT EXISTS asset_id ON leaf(id) WHERE id IS NOT NULL;
         CREATE INDEX IF NOT EXISTS holder ON leaf(owner,id) WHERE owner IS NOT NULL;
         CREATE INDEX IF NOT EXISTS collection ON leaf(grp,id) WHERE grp IS NOT NULL;
         INSERT INTO archive_meta(id,bulk_pending) VALUES(1,0)
           ON CONFLICT(id) DO UPDATE SET bulk_pending=0;",
    )
    .map_err(|_| STORAGE)?;
    tx.commit().map_err(|_| STORAGE)?;
    store
        .db
        .execute_batch("PRAGMA synchronous=FULL;")
        .map_err(|_| STORAGE)?;
    Ok(json!({
        "finalized": true,
        "treesRebuilt": trees_rebuilt,
        "nodesWritten": nodes_written
    }))
}
