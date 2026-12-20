//! Keep one root per 16-leaf block and its ancestors. Recover the four low levels
//! directly from the leaf rows, sharing each dirty ancestor within a write batch.
use std::collections::BTreeSet;

use lux_wire::types::Pubkey;
use rusqlite::{Connection, OptionalExtension, params, types::ValueRef};
use serde_json::Value;

use crate::{Error, proof::hash};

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

pub fn node(db: &Connection, t: i64, k: u32, level: usize) -> Result<Pubkey, Error> {
    let v = db
        .prepare_cached("SELECT v FROM node WHERE t=? AND k=?")?
        .query_row(params![t, k], |r| r.get::<_, [u8; 32]>(0))
        .optional()?;
    Ok(v.map(Pubkey).unwrap_or_else(|| empty(level)))
}

fn tile(
    db: &Connection,
    t: i64,
    levels: usize,
    index: u32,
    mut path: Option<&mut Vec<Pubkey>>,
) -> Result<Pubkey, Error> {
    let width = 1u32 << levels;
    let start = index & !(width - 1);
    let mut layer = [Pubkey([0; 32]); 16];
    let mut lookup = db.prepare_cached(
        "SELECT pos, CASE WHEN typeof(asset)='blob' THEN substr(asset,1,32) ELSE asset END
        FROM leaf WHERE t=? AND pos>=? AND pos<? AND asset IS NOT NULL",
    )?;
    let mut rows = lookup.query(params![t, start, start + width])?;
    while let Some(row) = rows.next()? {
        let i = row.get::<_, u32>(0)? - start;
        layer[i as usize] = match row.get_ref(1)? {
            ValueRef::Blob(b) => Pubkey::from_slice(b).map_err(|_| Error::Storage)?,
            ValueRef::Text(s) => {
                let a: Value = serde_json::from_slice(s).map_err(|_| Error::Storage)?;
                crate::key(&a["compression"]["asset_hash"]).map_err(|_| Error::Storage)?
            }
            _ => return Err(Error::Storage),
        };
    }
    for level in 0..levels {
        if let Some(siblings) = &mut path {
            siblings.push(layer[(((index - start) >> level) ^ 1) as usize])
        }
        for j in 0..(width as usize >> (level + 1)) {
            layer[j] = hash(&[&layer[2 * j].0, &layer[2 * j + 1].0]);
        }
    }
    Ok(layer[0])
}

pub fn path(db: &Connection, t: i64, depth: usize, index: u32) -> Result<Vec<Pubkey>, Error> {
    let mut out = Vec::with_capacity(depth);
    let low = 4.min(depth);
    tile(db, t, low, index, Some(&mut out))?;
    let k = (1u32 << depth) + index;
    for level in low..depth {
        out.push(node(db, t, (k >> level) ^ 1, level)?)
    }
    Ok(out)
}

pub fn update(db: &Connection, t: i64, depth: usize, dirty: BTreeSet<u32>) -> Result<(), Error> {
    let low = 4.min(depth);
    let base = 1u32 << depth;
    let mut current = Vec::new();
    for index in dirty {
        let key = (base + index) >> low;
        if current.last().is_some_and(|&(k, _)| k == key) {
            continue;
        }
        current.push((key, tile(db, t, low, index, None)?));
    }
    if current.is_empty() {
        return Ok(());
    }
    let mut remove = db.prepare_cached("DELETE FROM node WHERE t=? AND k=?")?;
    let mut write = db.prepare_cached(
        "INSERT INTO node VALUES(?,?,?) ON CONFLICT(t,k) DO UPDATE SET v=excluded.v",
    )?;
    for level in low..=depth {
        for &(k, v) in &current {
            if v == empty(level) {
                remove.execute(params![t, k])?;
            } else {
                write.execute(params![t, k, v.0])?;
            }
        }
        if level == depth {
            break;
        }
        let mut next = Vec::with_capacity(current.len());
        let mut it = current.into_iter().peekable();
        while let Some((k, v)) = it.next() {
            let (left, right) = if k & 1 != 0 {
                (node(db, t, k - 1, level)?, v)
            } else if let Some((_, right)) = it.next_if(|(idx, _)| *idx == k + 1) {
                (v, right)
            } else {
                (v, node(db, t, k + 1, level)?)
            };
            next.push((k >> 1, hash(&[&left.0, &right.0])));
        }
        current = next;
    }
    Ok(())
}

/// Rebuild all non-empty Merkle nodes for tree `t` in a single sequential pass over `leaf`.
#[cfg(feature = "archive")]
pub fn rebuild_tree(db: &Connection, t: i64, depth: usize) -> Result<u64, Error> {
    let low = 4.min(depth);
    let width = 1u32 << low;
    let base = 1u32 << depth;
    db.prepare_cached("DELETE FROM node WHERE t=?")?
        .execute([t])?;

    let mut current: Vec<(u32, Pubkey)> = Vec::new();
    let mut tile_idx: Option<u32> = None;
    let mut layer = [Pubkey([0; 32]); 16];

    let flush_tile = |tile_id: u32, layer: &mut [Pubkey; 16], out: &mut Vec<(u32, Pubkey)>| {
        for level in 0..low {
            for j in 0..(width as usize >> (level + 1)) {
                layer[j] = hash(&[&layer[2 * j].0, &layer[2 * j + 1].0]);
            }
        }
        if layer[0] != empty(low) {
            out.push(((base + (tile_id << low)) >> low, layer[0]));
        }
        layer.fill(Pubkey([0; 32]));
    };

    {
        let mut stmt = db.prepare_cached(
            "SELECT pos, CASE WHEN typeof(asset)='blob' THEN substr(asset,1,32) ELSE asset END
             FROM leaf WHERE t=? AND asset IS NOT NULL ORDER BY pos",
        )?;
        let mut rows = stmt.query([t])?;
        while let Some(row) = rows.next()? {
            let pos = row.get::<_, u32>(0)?;
            let tid = pos >> low;
            if let Some(prev) = tile_idx
                && prev != tid
            {
                flush_tile(prev, &mut layer, &mut current);
            }
            tile_idx = Some(tid);
            let leaf_hash = match row.get_ref(1)? {
                ValueRef::Blob(b) => Pubkey::from_slice(b).map_err(|_| Error::Storage)?,
                ValueRef::Text(s) => {
                    let a: Value = serde_json::from_slice(s).map_err(|_| Error::Storage)?;
                    crate::key(&a["compression"]["asset_hash"]).map_err(|_| Error::Storage)?
                }
                _ => return Err(Error::Storage),
            };
            layer[(pos & (width - 1)) as usize] = leaf_hash;
        }
    }
    if let Some(prev) = tile_idx {
        flush_tile(prev, &mut layer, &mut current);
    }
    if current.is_empty() {
        return Ok(0);
    }

    let mut write = db.prepare_cached(
        "INSERT INTO node VALUES(?,?,?) ON CONFLICT(t,k) DO UPDATE SET v=excluded.v",
    )?;
    let mut written = 0u64;
    for level in low..=depth {
        for &(k, v) in &current {
            if v != empty(level) {
                write.execute(params![t, k, v.0])?;
                written += 1;
            }
        }
        if level == depth {
            break;
        }
        let mut next = Vec::with_capacity(current.len().div_ceil(2));
        let mut it = current.into_iter().peekable();
        while let Some((k, v)) = it.next() {
            let (left, right) = if k & 1 != 0 {
                (empty(level), v)
            } else if let Some((_, right)) = it.next_if(|(idx, _)| *idx == k + 1) {
                (v, right)
            } else {
                (v, empty(level))
            };
            let parent = hash(&[&left.0, &right.0]);
            if parent != empty(level + 1) {
                next.push((k >> 1, parent));
            }
        }
        current = next;
    }
    Ok(written)
}
