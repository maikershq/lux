//! Skip a sparse prefix only when every older active tree can be reconstructed.
use super::{Archive, INVALID, STORAGE, message};
use crate::{Source, import, proof};
use lux_wire::types::Pubkey;
use rusqlite::params;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Deserialize)]
struct Row {
    slot: u64,
    err: Option<Value>,
}

impl Archive {
    fn older(&self) -> Result<BTreeMap<Pubkey, u64>, &'static str> {
        let origin: u64 = self
            .db
            .db
            .query_row("SELECT origin FROM archive_cursor WHERE id=1", [], |r| {
                r.get(0)
            })
            .map_err(|_| STORAGE)?;
        if self.snap.created.len() != self.snap.entries.len() {
            return Err(INVALID);
        }
        let older = self
            .snap
            .created
            .iter()
            .filter(|(_, slot)| **slot < origin)
            .map(|(k, _)| (*k, self.snap.entries[k].1))
            .collect::<BTreeMap<_, _>>();
        if older.len() > proof::MAX_TREES {
            return Err("too many prior trees, choose an earlier starting slot");
        }
        Ok(older)
    }

    /// Candidate slots are an optimization. They never establish coverage.
    pub async fn seed_slots(&self, rpc: &str) -> Result<BTreeSet<u64>, &'static str> {
        let source = Source::new(rpc)?.with_retries(6).with_pacing_ms(150);
        let floor = self.snap.slots[0].max(self.snap.slots[1]);
        let mut slots = BTreeSet::new();
        for (tree, n) in self.older()? {
            let p = self.db.progress(tree).map_err(message)?;
            if p.base + p.seen == n {
                continue;
            }
            let rows: Vec<Row> = source
                .call(
                    "getSignaturesForAddress",
                    json!([tree,{"commitment":"finalized","limit":1000,"minContextSlot":floor}]),
                    512 * 1024,
                )
                .await
                .map_err(message)?;
            if rows.len() >= 1000 {
                return Err("prefix too active for bounded signature lookup");
            }
            for row in rows {
                if row.err.is_none() && row.slot <= floor {
                    slots.insert(row.slot);
                }
            }
        }
        let mut st = self
            .db
            .db
            .prepare("SELECT slot FROM archive_seed")
            .map_err(|_| STORAGE)?;
        for row in st
            .query_map([], |r| r.get::<_, u64>(0))
            .map_err(|_| STORAGE)?
        {
            slots.remove(&row.map_err(|_| STORAGE)?);
        }
        Ok(slots)
    }

    pub fn seed(&mut self, slot: u64, bytes: u64, lines: &[u8]) -> Result<(), &'static str> {
        if bytes == 0 || slot > self.snap.slots[0].max(self.snap.slots[1]) {
            return Err(INVALID);
        }
        for line in lines.split_inclusive(|&b| b == b'\n') {
            let tx: Value = serde_json::from_slice(line).map_err(|_| INVALID)?;
            if tx["slot"] != slot || tx.get("result").is_some() {
                return Err(INVALID);
            }
        }
        import::load(lines, &self.snap.entries, &mut self.db).map_err(message)?;
        self.db
            .db
            .execute(
                "INSERT OR IGNORE INTO archive_seed VALUES(?,?)",
                params![slot, bytes],
            )
            .map_err(|_| STORAGE)?;
        Ok(())
    }

    pub async fn verify_prefix(&self, rpc: &str) -> Result<(), &'static str> {
        let mut roots = vec![];
        let older = self.older()?;
        for (&tree, &seq) in &older {
            let p = self.db.progress(tree).map_err(message)?;
            if p.base + p.seen != seq || p.newest != seq {
                return Err("incomplete earlier tree, cannot skip prefix");
            }
            let mut c = self.snap.entries[&tree].0;
            c.root = self.db.root(c).map_err(message)?;
            roots.push(c);
        }
        if !roots.is_empty() {
            proof::check_at(
                &Source::new(rpc)?.with_retries(6).with_pacing_ms(150),
                &roots,
                self.snap.slots[0].max(self.snap.slots[1]),
                Some(&older),
            )
            .await
            .map_err(message)?;
        }
        self.db
            .db
            .execute(
                "INSERT OR IGNORE INTO archive_prefix VALUES(1,?)",
                [older.len()],
            )
            .map_err(|_| STORAGE)?;
        Ok(())
    }
}
