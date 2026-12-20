//! Fetch a finalized inventory, bounded independently from history replay.
use std::collections::{BTreeMap, VecDeque};

use lux_wire::types::Pubkey;
use rusqlite::params;
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::{Duration, Instant};

use crate::{
    Error,
    core::Account,
    pda,
    proof::{self, Commitment},
    source::{Answer, Source},
    store::Store,
};

#[derive(Deserialize)]
struct Row {
    pubkey: String,
    account: Account,
}

#[derive(Default)]
pub struct Census {
    pub entries: BTreeMap<Pubkey, (Commitment, u64)>,
    #[cfg(feature = "archive")]
    pub created: BTreeMap<Pubkey, u64>,
    pub slots: [u64; 2],
    pub empty: usize,
    pub unrelated: usize,
}

impl Census {
    pub async fn read(source: &Source, floors: [u64; 2]) -> Result<Self, Error> {
        let mut result = Self::default();
        for (i, program) in [proof::SPL, proof::MPL].into_iter().enumerate() {
            // Base58 "5R" is the two-byte initialized concurrent tree discriminator [1, 0].
            let opts = json!({
                "commitment":"finalized","encoding":"base64","withContext":true,"minContextSlot":floors[i],
                "filters":[{"memcmp":{"offset":0,"bytes":"5R"}}],"dataSlice":{"offset":0,"length":proof::HEADER}
            });
            let rows: Answer<Row> = source
                .read(
                    "getProgramAccounts",
                    json!([program, opts]),
                    8 * 1024 * 1024,
                )
                .await?;
            if rows.context.slot < floors[i] {
                return Err(Error::Behind);
            }
            result.slots[i] = rows.context.slot;
            result.add(program, rows.value)?;
        }
        Ok(result)
    }
    fn add(&mut self, program: &str, rows: Vec<Row>) -> Result<(), Error> {
        for row in rows {
            let account = row.account;
            if row.pubkey.len() > 44 {
                return Err(Error::Malformed);
            }
            let tree: Pubkey = row.pubkey.parse().map_err(|_| Error::Malformed)?;
            let b = account.bytes(proof::HEADER)?;
            if account.owner != program || b.len() != proof::HEADER || b[..2] != [1, 0] {
                return Err(Error::Malformed);
            }
            if b[10..42] != pda(proof::BUBBLEGUM, &[&tree.0])?.0 {
                self.unrelated += 1;
                continue;
            }
            let (c, target) = Commitment::from_header(tree, &account)?;
            if target == 0 {
                self.empty += 1;
                continue;
            }
            #[cfg(feature = "archive")]
            self.created
                .insert(tree, u64::from_le_bytes(b[42..50].try_into().unwrap()));
            if self.entries.insert(tree, (c, target)).is_some() {
                return Err(Error::Malformed);
            }
        }
        Ok(())
    }
}

#[derive(Default)]
pub struct Status {
    pub slots: [u64; 2],
    pub failed: bool,
    pub targets: u64,
    pub empty: usize,
    pub unrelated: usize,
    pub queue: VecDeque<Pubkey>,
    pub restore: VecDeque<(Commitment, u64)>,
    pub hints: BTreeMap<Pubkey, (Commitment, u64)>,
    pub disk_limit: Option<u64>,
    pub stalled: bool,
    pub retries: BTreeMap<Pubkey, (u8, Instant)>,
    turn: u64,
}

impl Status {
    pub fn defer(&mut self, tree: Pubkey) {
        let now = Instant::now();
        let retry = self.retries.entry(tree).or_insert((0, now));
        retry.1 = now + Duration::from_secs(1 << retry.0);
        retry.0 = (retry.0 + 1).min(8);
    }

    // One retry per four turns when healthy trees have work. A damaged tree cannot starve the rest.
    pub fn next_job(&mut self) -> Result<Pubkey, Option<Duration>> {
        let now = Instant::now();
        self.turn = self.turn.wrapping_add(1);
        if (self.queue.is_empty() || self.turn.is_multiple_of(4))
            && let Some((&tree, &(_, when))) = self.retries.iter().min_by_key(|(_, (_, at))| *at)
        {
            if when <= now {
                return Ok(tree);
            }
            if self.queue.is_empty() {
                return Err(Some(when - now));
            }
        }
        self.queue.pop_front().ok_or(None)
    }
}

impl Store {
    pub fn full(path: &str, limit: Option<u64>) -> Result<Self, Error> {
        if path.is_empty() {
            return Err(Error::Params);
        }
        let mut db = Self::open(path, &[])?;
        db.db.execute_batch(
            "PRAGMA busy_timeout=100; PRAGMA locking_mode=EXCLUSIVE; BEGIN EXCLUSIVE; COMMIT;",
        )?;
        if let Some(bytes) = limit {
            let size: u64 = db.db.query_row("PRAGMA page_size", [], |r| r.get(0))?;
            let pages = bytes / size;
            if pages == 0 {
                return Err(Error::Params);
            }
            let actual: u64 =
                db.db
                    .query_row(&format!("PRAGMA max_page_count={pages}"), [], |r| r.get(0))?;
            if actual != pages {
                return Err(Error::Storage);
            }
        }
        db.chain = Some(Status {
            disk_limit: limit,
            ..Default::default()
        });
        Ok(db)
    }

    // Rebuild the serving set atomically. Saved cursors and nodes survive catalog changes.
    pub fn reconcile(&mut self, snap: &Census) -> Result<(), Error> {
        let s = self.chain.as_mut().ok_or(Error::Params)?;
        if snap.slots.iter().zip(s.slots).any(|(new, old)| *new < old) {
            return Err(Error::Behind);
        }
        let mut ids = BTreeMap::new();
        let mut ready = BTreeMap::new();
        let mut priority = Vec::new();
        let mut restore = VecDeque::new();
        let mut waiting = BTreeMap::new();
        let mut target_sum = 0u64;
        let tx = self.db.transaction()?;
        tx.execute("DELETE FROM watched", [])?;
        for (&tree, &(c, target)) in &snap.entries {
            let name = tree.to_string();
            tx.prepare_cached("INSERT OR IGNORE INTO tree(address) VALUES(?)")?
                .execute([&name])?;
            let (t, base, seen): (i64, u64, u64) = tx
                .prepare_cached("SELECT t,base,seen FROM tree WHERE address=?")?
                .query_row([&name], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
            if target < base {
                return Err(Error::Behind);
            }
            target_sum = target_sum.checked_add(target).ok_or(Error::Malformed)?;
            ids.insert(tree, t);
            if let Some(prev) = self
                .ready
                .get(&tree)
                .filter(|p| base == target && p.depth == c.depth && p.version == c.version)
            {
                tx.prepare_cached("INSERT INTO watched VALUES(?)")?
                    .execute([t])?;
                ready.insert(tree, *prev);
            } else if s.retries.contains_key(&tree) {
                continue;
            } else if base + seen == target {
                restore.push_back((c, target));
            } else if self.ready.contains_key(&tree) {
                priority.push(tree)
            } else {
                waiting.insert(tree, target.saturating_sub(base + seen));
            }
        }
        tx.commit()?;
        // Keep the existing rotation across scans. Small new trees give quick first results.
        let mut queue = VecDeque::from(priority);
        queue.extend(s.queue.drain(..).filter(|t| waiting.remove(t).is_some()));
        let mut tail = waiting.into_iter().collect::<Vec<_>>();
        tail.sort_unstable_by_key(|(k, n)| (*n, *k));
        queue.extend(tail.into_iter().map(|(k, _)| k));
        self.ids = ids;
        self.ready = ready;
        self.errors.retain(|t| self.ids.contains_key(t));
        s.retries.retain(|t, _| self.ids.contains_key(t));
        // Similar depths and sequences often share an active root offset.
        restore
            .make_contiguous()
            .sort_unstable_by_key(|(c, seq)| (c.depth, *seq));
        s.restore = restore;
        s.hints = queue.iter().map(|t| (*t, snap.entries[t])).collect();
        s.queue = queue;
        s.targets = target_sum;
        s.slots = snap.slots;
        s.failed = false;
        s.empty = snap.empty;
        s.unrelated = snap.unrelated;
        Ok(())
    }
    pub fn chain_stats(&self) -> Result<Value, Error> {
        let s = self.chain.as_ref().ok_or(Error::Params)?;
        let (assets,verified):(u64,u64)=self.db.query_row(
            "SELECT coalesce(sum(assets),0),coalesce(sum(base),0) FROM watched CROSS JOIN tree USING(t)",
            [],|r|Ok((r.get(0)?,r.get(1)?)))?;
        // Includes unfinished work retained for trees no longer in the live catalog.
        let pending: u64 =
            self.db
                .query_row("SELECT coalesce(sum(seen),0) FROM tree", [], |row| {
                    row.get(0)
                })?;
        let size: u64 = self.db.query_row(
            "SELECT page_count*page_size FROM pragma_page_count,pragma_page_size",
            [],
            |r| r.get(0),
        )?;
        Ok(json!({
            "mode":"full-chain","partial":s.slots.contains(&0)||s.failed||self.ready.len()!=self.ids.len(),
            "slots":s.slots,"scanFailed":s.failed,"trees":self.ids.len(),
            "zeroSequence":s.empty,"unrelated":s.unrelated,"queued":s.queue.len()+s.restore.len(),
            "targetChanges":s.targets,"storedPending":pending,"verifiedChanges":verified,"ready":self.ready.len(),
            "errors":self.errors.len(),"assets":assets,"databaseBytes":size,
            "maxBytes":s.disk_limit,"storagePaused":s.stalled
        }))
    }
    pub fn unpublish(&mut self, tree: Pubkey) -> Result<(), Error> {
        if self.chain.is_some() {
            self.db
                .execute("DELETE FROM watched WHERE t=?", params![self.ids[&tree]])?;
        }
        self.ready.remove(&tree);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn sample(n: u32) -> Census {
        let mut c = Census {
            slots: [40, 41],
            ..Default::default()
        };
        for i in 1..=n {
            let mut k = Pubkey([0; 32]);
            k.0[..4].copy_from_slice(&i.to_be_bytes());
            c.entries.insert(
                k,
                (
                    Commitment {
                        tree: k,
                        root: Pubkey([0; 32]),
                        version: 1,
                        depth: 20,
                    },
                    u64::from(i),
                ),
            );
        }
        c
    }
    #[test]
    fn many_trees_rotation_retirement_and_stale_scan() {
        let mut db = Store::full(":memory:", Some(1 << 20)).unwrap();
        let mut c = sample(40);
        db.reconcile(&c).unwrap();
        let head = *c.entries.keys().next().unwrap();
        assert_eq!(db.chain.as_ref().unwrap().hints[&head], c.entries[&head]);
        let q = &mut db.chain.as_mut().unwrap().queue;
        assert_eq!(q.pop_front(), Some(head));
        q.push_back(head);
        db.reconcile(&c).unwrap();
        assert_eq!(db.chain.as_ref().unwrap().queue.back(), Some(&head));
        assert_eq!(db.stats().unwrap()["trees"], 40);
        c.entries.remove(&head);
        c.slots[0] -= 1;
        assert!(matches!(db.reconcile(&c), Err(Error::Behind)));
        assert_eq!(db.stats().unwrap()["trees"], 40);
        c.slots[0] += 2;
        db.reconcile(&c).unwrap();
        assert_eq!(db.stats().unwrap()["trees"], 39);
        assert!(!db.ids.contains_key(&head));
        assert!(!db.chain.as_ref().unwrap().queue.contains(&head));
    }
    #[test]
    fn disk_budget_rolls_back_catalog_without_publishing() {
        let mut db = Store::full(":memory:", Some(128 << 10)).unwrap();
        db.reconcile(&sample(20)).unwrap();
        assert!(matches!(db.reconcile(&sample(3000)), Err(Error::Storage)));
        assert_eq!(db.stats().unwrap()["trees"], 20);
        assert!(db.stats().unwrap()["databaseBytes"].as_u64().unwrap() <= 128 << 10);
        assert!(db.ready.is_empty());
    }
    #[test]
    #[ignore = "opt-in 16K-tree inventory benchmark"]
    fn inventory_scale() {
        let mut db = Store::full(":memory:", None).unwrap();
        let mut c = sample(16384);
        let t = std::time::Instant::now();
        db.reconcile(&c).unwrap();
        let build = t.elapsed();
        let t = std::time::Instant::now();
        for _ in 0..5 {
            c.slots[0] += 1;
            db.reconcile(&c).unwrap();
        }
        let refresh = t.elapsed() / 5;
        let t = std::time::Instant::now();
        for _ in 0..100 {
            assert_eq!(db.stats().unwrap()["trees"], 16384);
        }
        println!(
            "build={build:?}, refresh={refresh:?}, health={:?}, stats={}",
            t.elapsed() / 100,
            db.stats().unwrap()
        );
    }
}
