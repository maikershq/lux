//! Latest leaf per position and one copy of each non-default Merkle node.
//! Backfill proceeds newest first. Sequence tombstones prevent old mints resurrecting burns.
use std::collections::{BTreeMap, BTreeSet};

use lux_wire::types::Pubkey;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

use crate::{
    Error, Filter,
    events::Change,
    proof::{Commitment, Path, hash},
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

fn empty(level: usize) -> Pubkey {
    static ZERO: std::sync::OnceLock<[Pubkey; 31]> = std::sync::OnceLock::new();
    ZERO.get_or_init(|| {
        let mut a = [Pubkey([0; 32]); 31];
        for i in 1..a.len() {
            let p = a[i - 1];
            a[i] = hash(&[&p.0, &p.0]);
        }
        a
    })[level]
}

fn node(db: &Connection, t: i64, k: u32, level: usize) -> Result<Pubkey, Error> {
    let value = db
        .prepare_cached("SELECT v FROM node WHERE t=? AND k=?")?
        .query_row(params![t, k], |r| r.get::<_, [u8; 32]>(0))
        .optional()?;
    Ok(value.map(Pubkey).unwrap_or_else(|| empty(level)))
}

fn update(db: &Connection, t: i64, depth: usize, index: u32, mut v: Pubkey) -> Result<(), Error> {
    let mut k = (1u32 << depth) + index;
    for level in 0..=depth {
        if v == empty(level) {
            db.prepare_cached("DELETE FROM node WHERE t=? AND k=?")?
                .execute(params![t, k])?;
        } else {
            db.prepare_cached("INSERT OR REPLACE INTO node VALUES(?,?,?)")?
                .execute(params![t, k, v.0])?;
        }
        if k == 1 {
            break;
        }
        let sibling = node(db, t, k ^ 1, level)?;
        v = if k & 1 == 0 {
            hash(&[&v.0, &sibling.0])
        } else {
            hash(&[&sibling.0, &v.0])
        };
        k >>= 1;
    }
    Ok(())
}

fn carry_metadata(dst: &mut Value, src: &Value) {
    if dst["compression"]["data_hash"] != src["compression"]["data_hash"] {
        return;
    }
    if dst["content"]["json_uri"].is_null() && !src["content"]["json_uri"].is_null() {
        for name in ["content", "creators", "royalty", "mutable", "supply"] {
            if let Some(value) = src.get(name) {
                dst[name] = value.clone()
            }
        }
    }
    if dst["grouping"][0].is_null()
        && !src["grouping"][0].is_null()
        && dst["compression"]["collection_hash"] == src["compression"]["collection_hash"]
    {
        dst["grouping"] = src["grouping"].clone();
    }
}

fn apply(db: &Connection, t: i64, depth: usize, change: Change) -> Result<i64, Error> {
    let Change {
        seq,
        index,
        hash,
        asset,
    } = change;
    let prev = db
        .query_row(
            "SELECT seq,asset FROM leaf WHERE t=? AND pos=?",
            params![t, index],
            |r| Ok((r.get::<_, u64>(0)?, r.get::<_, Option<String>>(1)?)),
        )
        .optional()?;
    let (old_seq, old) = prev.unwrap_or_default();
    let old = old
        .map(|s| serde_json::from_str::<Value>(&s))
        .transpose()
        .map_err(|_| Error::Storage)?;
    let was_live = old.is_some();
    let (mut current, hint) = if seq > old_seq {
        update(db, t, depth, index, hash)?;
        (asset, old)
    } else {
        (old, asset)
    };
    if let (Some(a), Some(h)) = (&mut current, hint) {
        carry_metadata(a, &h)
    }
    let row = current.as_ref().unwrap_or(&Value::Null);
    db.execute(
        "INSERT OR REPLACE INTO leaf(t,pos,seq,id,owner,grp,asset) VALUES(?,?,?,?,?,?,?)",
        params![
            t,
            index,
            seq.max(old_seq),
            row["id"].as_str(),
            row["ownership"]["owner"].as_str(),
            row["grouping"][0]["group_value"].as_str(),
            current.as_ref().map(Value::to_string)
        ],
    )?;
    Ok(i64::from(current.is_some()) - i64::from(was_live))
}

fn stage(
    db: &Connection,
    t: i64,
    depth: usize,
    base: u64,
    signature: Option<&str>,
    changes: Vec<Change>,
) -> Result<u64, Error> {
    let mut count = 0;
    let mut delta = 0;
    for change in changes {
        if change.seq <= base
            || db
                .prepare_cached("INSERT OR IGNORE INTO pending VALUES(?,?)")?
                .execute(params![t, change.seq])?
                == 0
        {
            continue;
        }
        delta += apply(db, t, depth, change)?;
        count += 1;
    }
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
        CREATE TABLE IF NOT EXISTS leaf(t INTEGER,pos INTEGER,seq INTEGER,id TEXT,owner TEXT,grp TEXT,asset TEXT,PRIMARY KEY(t,pos));
        CREATE UNIQUE INDEX IF NOT EXISTS asset_id ON leaf(id);
        CREATE INDEX IF NOT EXISTS holder ON leaf(owner,id);
        CREATE INDEX IF NOT EXISTS collection ON leaf(grp,id);
        CREATE TABLE IF NOT EXISTS node(t INTEGER,k INTEGER,v BLOB,PRIMARY KEY(t,k)) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS pending(t INTEGER,seq INTEGER,PRIMARY KEY(t,seq)) WITHOUT ROWID;
        CREATE TEMP TABLE watched(t INTEGER PRIMARY KEY);")?;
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
        stage(&tx, t, c.depth, base, Some(signature), changes)?;
        tx.commit()?;
        Ok(())
    }
    pub fn import(&mut self, batch: Vec<(Commitment, Vec<Change>)>) -> Result<u64, Error> {
        let tx = self.db.transaction()?;
        let mut inserted = 0;
        for (c, changes) in batch {
            let t = *self.ids.get(&c.tree).ok_or(Error::Params)?;
            let base = tx
                .prepare_cached("SELECT base FROM tree WHERE t=?")?
                .query_row([t], |r| r.get(0))?;
            inserted += stage(&tx, t, c.depth, base, None, changes)?;
        }
        tx.commit()?;
        Ok(inserted)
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
        node(&self.db, self.ids[&c.tree], 1, c.depth)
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
        let row = self
            .db
            .query_row(
                "SELECT t,pos,asset FROM leaf JOIN watched USING(t) WHERE id=?",
                [id.to_string()],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, u32>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                },
            )
            .optional()?;
        let Some((t, index, s)) = row else {
            if let Some(s) = &self.chain {
                if s.failed || s.slots.contains(&0) || self.ids.len() != self.ready.len() {
                    return Err(Error::Incomplete);
                }
            } else {
                self.coverage()?;
            }
            return Ok(None);
        };
        let a: Value = serde_json::from_str(&s).map_err(|_| Error::Storage)?;
        let tree = crate::key(&a["compression"]["tree"])?;
        let c = self.ready.get(&tree).ok_or(Error::Incomplete)?;
        let k = (1u32 << c.depth) + index;
        let mut siblings = Vec::new();
        for level in 0..c.depth {
            siblings.push(node(&self.db, t, (k >> level) ^ 1, level)?)
        }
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
