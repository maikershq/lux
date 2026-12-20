//! Latest leaf per position and one copy of each non-default Merkle node.
//! Backfill proceeds newest first. Sequence tombstones prevent old mints resurrecting burns.
use std::collections::{BTreeMap, BTreeSet};

use lux_wire::types::Pubkey;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

use crate::{
    Error, Filter,
    events::Change,
    proof::{Commitment, Path},
    record, tiles,
};

impl From<rusqlite::Error> for Error {
    fn from(_: rusqlite::Error) -> Self {
        Self::Storage
    }
}

pub struct Store {
    pub(crate) db: Connection,
    pub(crate) chain: Option<crate::catalog::Status>,
    pub(crate) ids: BTreeMap<Pubkey, i64>,
    pub ready: BTreeMap<Pubkey, Commitment>,
    pub errors: BTreeSet<Pubkey>,
}

// A row represents [lo,seq]. A NULL lower endpoint is an old singleton.
// The primary key locates the next range even when history arrives out of order.
fn claim(db: &Connection, t: i64, n: u64) -> Result<bool, Error> {
    let upper = db
        .prepare_cached(
            "SELECT coalesce(lo,seq),seq FROM pending WHERE t=? AND seq>=? ORDER BY seq LIMIT 1",
        )?
        .query_row(params![t, n], |r| {
            Ok((r.get::<_, u64>(0)?, r.get::<_, u64>(1)?))
        })
        .optional()?;
    if upper.is_some_and(|(lo, _)| lo <= n) {
        return Ok(false);
    }
    let left = db
        .prepare_cached("DELETE FROM pending WHERE t=? AND seq=? RETURNING coalesce(lo,seq)")?
        .query_row(params![t, n - 1], |r| r.get::<_, u64>(0))
        .optional()?
        .unwrap_or(n);
    if let Some((_, end)) = upper.filter(|(lo, _)| *lo == n + 1) {
        db.prepare_cached("UPDATE pending SET lo=? WHERE t=? AND seq=?")?
            .execute(params![left, t, end])?;
    } else {
        db.prepare_cached("INSERT INTO pending(t,seq,lo) VALUES(?,?,?)")?
            .execute(params![t, n, left])?;
    }
    Ok(true)
}
fn stage(
    db: &Connection,
    t: i64,
    c: Commitment,
    base: u64,
    signature: Option<&str>,
    changes: Vec<Change>,
) -> Result<u64, Error> {
    let mut count = 0;
    let mut delta = 0;
    let mut dirty = BTreeSet::new();
    for change in changes {
        if change.seq <= base || !claim(db, t, change.seq)? {
            continue;
        }
        let pos = change.index;
        let (diff, changed) = record::apply(db, t, c.tree, change)?;
        if changed {
            dirty.insert(pos);
        }
        delta += diff;
        count += 1;
    }
    tiles::update(db, t, c.depth, dirty)?;
    db.prepare_cached(
        "UPDATE tree SET cursor=coalesce(?,cursor),seen=seen+?,assets=assets+? WHERE t=?",
    )?
    .execute(params![signature, count, delta, t])?;
    Ok(count)
}
pub struct Progress {
    pub base: u64,
    pub before: Option<String>,
    pub seen: u64,
    pub assets: u64,
    pub newest: u64,
}
impl Store {
    pub fn open(path: &str, trees: &[Pubkey]) -> Result<Self, Error> {
        let db = Connection::open(path)?;
        if trees.is_empty() {
            db.busy_timeout(std::time::Duration::from_millis(100))?;
        }
        db.execute_batch("PRAGMA cache_size=-1024; PRAGMA temp_store=FILE; PRAGMA trusted_schema=OFF;
        CREATE TABLE IF NOT EXISTS tree(t INTEGER PRIMARY KEY, address TEXT UNIQUE, base INTEGER DEFAULT 0, cursor TEXT, seen INTEGER DEFAULT 0, assets INTEGER DEFAULT 0);
        CREATE TABLE IF NOT EXISTS leaf(t INTEGER,pos INTEGER,seq INTEGER,id TEXT,owner TEXT,grp TEXT,asset BLOB,PRIMARY KEY(t,pos)) WITHOUT ROWID;
        CREATE UNIQUE INDEX IF NOT EXISTS asset_id ON leaf(id) WHERE id IS NOT NULL;
        CREATE INDEX IF NOT EXISTS holder ON leaf(owner,id) WHERE owner IS NOT NULL;
        CREATE INDEX IF NOT EXISTS collection ON leaf(grp,id) WHERE grp IS NOT NULL;
        CREATE TABLE IF NOT EXISTS node(t INTEGER,k INTEGER,v BLOB,PRIMARY KEY(t,k)) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS pending(t INTEGER,seq INTEGER,lo INTEGER,PRIMARY KEY(t,seq)) WITHOUT ROWID;
        CREATE TEMP TABLE watched(t INTEGER PRIMARY KEY);")?;
        if db.query_row(
            "SELECT count(*) FROM pragma_table_info('pending') WHERE name='lo'",
            [],
            |r| r.get::<_, u32>(0),
        )? == 0
        {
            db.execute("ALTER TABLE pending ADD COLUMN lo INTEGER", [])?;
        }
        let mut ids = BTreeMap::new();
        for tree in trees {
            let address = tree.to_string();
            db.execute("INSERT OR IGNORE INTO tree(address) VALUES(?)", [&address])?;
            let t: i64 = db.query_row("SELECT t FROM tree WHERE address=?", [&address], |r| {
                r.get(0)
            })?;
            db.execute("INSERT INTO watched VALUES(?)", [t])?;
            ids.insert(*tree, t);
        }
        Ok(Self {
            db,
            chain: None,
            ids,
            ready: BTreeMap::new(),
            errors: BTreeSet::new(),
        })
    }
    pub fn stats(&self) -> Result<Value, Error> {
        if self.chain.is_some() {
            return self.chain_stats();
        }
        let mut assets = 0;
        let mut info = vec![];
        for tree in self.ids.keys() {
            let p = self.progress(*tree)?;
            if self.ready.contains_key(tree) {
                assets += p.assets;
            }
            info.push(json!({"tree":tree,"sequence":p.base,"pending":p.seen,"ready":self.ready.contains_key(tree)}))
        }
        Ok(
            json!({"trees":info,"ready":self.ready.len(),"errors":self.errors.len(),"assets":assets}),
        )
    }
    pub fn progress(&self, tree: Pubkey) -> Result<Progress, Error> {
        Ok(self.db.query_row(
            "SELECT base,cursor,seen,assets,coalesce((SELECT max(seq) FROM pending WHERE pending.t=tree.t),base) FROM tree WHERE t=?",
            [self.ids[&tree]],
            |r| {
                Ok(Progress {
                    base: r.get(0)?,
                    before: r.get(1)?,
                    seen: r.get(2)?, assets:r.get(3)?,newest:r.get(4)?,
                })
            },
        )?)
    }
    pub fn ingest(
        &mut self,
        c: Commitment,
        base: u64,
        signature: &str,
        changes: Vec<Change>,
    ) -> Result<(), Error> {
        let t = self.ids[&c.tree];
        let tx = self.db.transaction()?;
        stage(&tx, t, c, base, Some(signature), changes)?;
        tx.commit()?;
        Ok(())
    }
    #[cfg(test)]
    pub fn import(&mut self, batch: Vec<(Commitment, Vec<Change>)>) -> Result<u64, Error> {
        self.import_with_mode(batch, false)
    }

    pub(crate) fn import_with_mode(
        &mut self,
        batch: Vec<(Commitment, Vec<Change>)>,
        bulk: bool,
    ) -> Result<u64, Error> {
        let tx = self.db.transaction()?;
        let mut inserted = 0;
        let mut groups = BTreeMap::new();
        for (c, changes) in batch {
            let (stored, v) = groups.entry(c.tree).or_insert((c, Vec::new()));
            if *stored != c {
                return Err(Error::Changed);
            }
            v.extend(changes);
        }
        for (c, changes) in groups.into_values() {
            let t = *self.ids.get(&c.tree).ok_or(Error::Params)?;
            let base = tx
                .prepare_cached("SELECT base FROM tree WHERE t=?")?
                .query_row([t], |r| r.get(0))?;
            #[cfg(feature = "archive")]
            if bulk {
                inserted += crate::archive::bulk::stage_tree_bulk(&tx, t, c, base, changes)?;
                continue;
            }
            let _ = bulk;
            inserted += stage(&tx, t, c, base, None, changes)?;
        }
        tx.commit()?;
        Ok(inserted)
    }

    pub(crate) fn ensure_finalized(&self) -> Result<(), Error> {
        let has_meta: u32 = self.db.query_row(
            "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='archive_meta'",
            [],
            |r| r.get(0),
        )?;
        if has_meta != 0 {
            let pending: i64 = self
                .db
                .query_row(
                    "SELECT coalesce((SELECT bulk_pending FROM archive_meta WHERE id=1),0)",
                    [],
                    |r| r.get(0),
                )
                .unwrap_or(0);
            if pending != 0 {
                return Err(Error::Incomplete);
            }
        }
        Ok(())
    }
    // A corrupt rebuilt root cannot be repaired by fetching the same cursor.
    // Invalidate only this tree's derived data. No archive or other tree is touched.
    pub fn invalidate(&mut self, tree: Pubkey) -> Result<(), Error> {
        let t = self.ids[&tree];
        self.unpublish(tree)?;
        let tx = self.db.transaction()?;
        tx.execute("DELETE FROM pending WHERE t=?", [t])?;
        tx.execute("DELETE FROM node WHERE t=?", [t])?;
        tx.execute("DELETE FROM leaf WHERE t=?", [t])?;
        tx.execute(
            "UPDATE tree SET base=0,cursor=NULL,seen=0,assets=0 WHERE t=?",
            [t],
        )?;
        tx.commit()?;
        Ok(())
    }
    pub fn rewind(&self, tree: Pubkey) -> Result<(), Error> {
        self.db
            .execute("UPDATE tree SET cursor=NULL WHERE t=?", [self.ids[&tree]])?;
        Ok(())
    }
    pub fn root(&self, c: Commitment) -> Result<Pubkey, Error> {
        tiles::node(&self.db, self.ids[&c.tree], 1, c.depth)
    }
    pub fn publish(&mut self, c: Commitment, seq: u64) -> Result<(), Error> {
        let t = self.ids[&c.tree];
        let tx = self.db.transaction()?;
        tx.execute("DELETE FROM pending WHERE t=?", [t])?;
        tx.execute(
            "UPDATE tree SET base=?,cursor=NULL,seen=0 WHERE t=?",
            params![seq, t],
        )?;
        if self.chain.is_some() {
            tx.execute("INSERT OR IGNORE INTO watched VALUES(?)", [t])?;
        }
        tx.commit()?;
        self.ready.insert(c.tree, c);
        Ok(())
    }
    pub fn path(&self, id: Pubkey) -> Result<Option<Path>, Error> {
        let mut st=self.db.prepare_cached("SELECT asset,id,owner,grp,t,pos,address FROM leaf JOIN watched USING(t) JOIN tree USING(t) WHERE id=?")?;
        let mut rows = st.query([id.to_string()])?;
        let Some(row) = rows.next()? else {
            if let Some(s) = &self.chain {
                if s.failed || s.slots.contains(&0) || self.ids.len() != self.ready.len() {
                    return Err(Error::Incomplete);
                }
            } else {
                self.coverage()?;
            }
            return Ok(None);
        };
        let t = row.get::<_, i64>(4)?;
        let index = row.get::<_, u32>(5)?;
        let tree = row
            .get::<_, String>(6)?
            .parse()
            .map_err(|_| Error::Storage)?;
        let a = record::asset(row, tree, index)?.ok_or(Error::Storage)?;
        let c = self.ready.get(&tree).ok_or(Error::Incomplete)?;
        let k = (1u32 << c.depth) + index;
        let siblings = tiles::path(&self.db, t, c.depth, index)?;
        let proof = json!({"leaf":a["compression"]["asset_hash"],"tree_id":tree,"node_index":k,
            "root":c.root,"proof":siblings});
        Path::parse(id, &a, &proof).map(Some)
    }
    pub fn coverage(&self) -> Result<Vec<Commitment>, Error> {
        if self.ready.len() != self.ids.len() {
            return Err(Error::Incomplete);
        }
        Ok(self.ready.values().copied().collect())
    }
    pub fn page(&self, filter: Filter, page: u32, limit: u32) -> Result<(Vec<Path>, u64), Error> {
        let (cond, v) = match (filter.owner, filter.collection) {
            (Some(o), Some(g)) => ("owner=? AND grp=?", vec![o.to_string(), g.to_string()]),
            (Some(o), None) => ("owner=?", vec![o.to_string()]),
            (None, Some(g)) => ("grp=?", vec![g.to_string()]),
            _ => return Err(Error::Params),
        };
        let clause = format!("FROM leaf JOIN watched USING(t) WHERE {cond}");
        let total = self.db.query_row(
            &format!("SELECT count(*) {clause}"),
            rusqlite::params_from_iter(&v),
            |r| r.get(0),
        )?;
        let start = u64::from(page - 1) * u64::from(limit);
        let mut stmt = self.db.prepare(&format!(
            "SELECT id {clause} ORDER BY id LIMIT {limit} OFFSET {start}"
        ))?;
        let rows = stmt.query_map(rusqlite::params_from_iter(&v), |r| r.get::<_, String>(0))?;
        let mut paths = Vec::new();
        for id in rows {
            let path = self
                .path(id?.parse().map_err(|_| Error::Storage)?)?
                .ok_or(Error::Storage)?;
            if filter
                .owner
                .is_some_and(|o| crate::key(&path.asset["ownership"]["owner"]).ok() != Some(o))
                || filter.collection.is_some_and(|g| {
                    crate::key(&path.asset["grouping"][0]["group_value"]).ok() != Some(g)
                })
            {
                return Err(Error::Proof);
            }
            paths.push(path)
        }
        Ok((paths, total))
    }
}
