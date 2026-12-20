//! Persist the finalized Bubblegum tree census inside SQLite with a TTL so
//! short supervisor runs avoid repeating multi-megabyte getProgramAccounts scans.
use std::{
    collections::BTreeMap,
    time::{SystemTime, UNIX_EPOCH},
};

use lux_wire::types::Pubkey;
use rusqlite::{Connection, OptionalExtension, params};

use crate::{catalog::Census, proof::Commitment};

const STORAGE: &str = "archive census cache storage error";

pub fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

pub fn init_tables(tx: &Connection) -> Result<(), &'static str> {
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS archive_census_meta(
            id INTEGER PRIMARY KEY CHECK(id=1),
            updated_at INTEGER NOT NULL,
            slot0 INTEGER NOT NULL,
            slot1 INTEGER NOT NULL,
            empty_trees INTEGER NOT NULL,
            unrelated INTEGER NOT NULL
         ) STRICT;
         CREATE TABLE IF NOT EXISTS archive_census_tree(
            address TEXT PRIMARY KEY,
            version INTEGER NOT NULL,
            depth INTEGER NOT NULL,
            target INTEGER NOT NULL,
            created INTEGER NOT NULL
         ) STRICT;",
    )
    .map_err(|_| STORAGE)
}

pub fn load_fresh(
    db: &Connection,
    ttl_secs: u64,
    min_floor: Option<u64>,
    now: u64,
) -> Result<Option<Census>, &'static str> {
    if ttl_secs == 0 {
        return Ok(None);
    }
    let meta = db
        .query_row(
            "SELECT updated_at,slot0,slot1,empty_trees,unrelated FROM archive_census_meta WHERE id=1",
            [],
            |r| {
                Ok((
                    r.get::<_, u64>(0)?,
                    r.get::<_, u64>(1)?,
                    r.get::<_, u64>(2)?,
                    r.get::<_, usize>(3)?,
                    r.get::<_, usize>(4)?,
                ))
            },
        )
        .optional()
        .map_err(|_| STORAGE)?;
    let Some((updated_at, slot0, slot1, empty, unrelated)) = meta else {
        return Ok(None);
    };
    if now < updated_at || now.saturating_sub(updated_at) >= ttl_secs {
        return Ok(None);
    }
    let floor = slot0.min(slot1);
    if min_floor.is_some_and(|need| floor + 1 < need) {
        return Ok(None);
    }
    let mut entries = BTreeMap::new();
    let mut created = BTreeMap::new();
    let mut stmt = db
        .prepare("SELECT address,version,depth,target,created FROM archive_census_tree")
        .map_err(|_| STORAGE)?;
    let rows = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, u8>(1)?,
                r.get::<_, usize>(2)?,
                r.get::<_, u64>(3)?,
                r.get::<_, u64>(4)?,
            ))
        })
        .map_err(|_| STORAGE)?;
    for row in rows {
        let (addr, version, depth, target, born) = row.map_err(|_| STORAGE)?;
        let tree: Pubkey = addr.parse().map_err(|_| STORAGE)?;
        if !(1..=2).contains(&version) || !(1..=30).contains(&depth) || target == 0 {
            return Err(STORAGE);
        }
        entries.insert(
            tree,
            (
                Commitment {
                    tree,
                    root: Pubkey([0; 32]),
                    version,
                    depth,
                },
                target,
            ),
        );
        created.insert(tree, born);
    }
    if entries.is_empty() {
        return Ok(None);
    }
    Ok(Some(Census {
        entries,
        created,
        slots: [slot0, slot1],
        empty,
        unrelated,
    }))
}

pub fn save(db: &mut Connection, snap: &Census, now: u64) -> Result<(), &'static str> {
    let tx = db.transaction().map_err(|_| STORAGE)?;
    init_tables(&tx)?;
    tx.execute("DELETE FROM archive_census_tree", [])
        .map_err(|_| STORAGE)?;
    {
        let mut ins = tx
            .prepare(
                "INSERT INTO archive_census_tree(address,version,depth,target,created) VALUES(?,?,?,?,?)",
            )
            .map_err(|_| STORAGE)?;
        for (&tree, &(c, target)) in &snap.entries {
            let born = snap.created.get(&tree).copied().unwrap_or(0);
            ins.execute(params![tree.to_string(), c.version, c.depth, target, born])
                .map_err(|_| STORAGE)?;
        }
    }
    tx.execute(
        "INSERT OR REPLACE INTO archive_census_meta(id,updated_at,slot0,slot1,empty_trees,unrelated)
         VALUES(1,?,?,?,?,?)",
        params![
            now,
            snap.slots[0],
            snap.slots[1],
            snap.empty as u64,
            snap.unrelated as u64
        ],
    )
    .map_err(|_| STORAGE)?;
    tx.commit().map_err(|_| STORAGE)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Census {
        let tree = Pubkey([9; 32]);
        let mut c = Census {
            slots: [1000, 1002],
            empty: 3,
            unrelated: 7,
            ..Default::default()
        };
        c.entries.insert(
            tree,
            (
                Commitment {
                    tree,
                    root: Pubkey([0; 32]),
                    version: 2,
                    depth: 14,
                },
                42,
            ),
        );
        c.created.insert(tree, 500);
        c
    }

    #[test]
    fn caches_and_invalidates_by_ttl_and_floor() {
        let mut db = Connection::open_in_memory().unwrap();
        init_tables(&db).unwrap();
        assert!(load_fresh(&db, 3600, None, 10_000).unwrap().is_none());
        let snap = sample();
        save(&mut db, &snap, 10_000).unwrap();

        let hit = load_fresh(&db, 3600, Some(1001), 13_599).unwrap().unwrap();
        assert_eq!(hit.slots, snap.slots);
        assert_eq!(hit.entries, snap.entries);
        assert_eq!(hit.created, snap.created);
        assert_eq!(hit.empty, 3);
        assert_eq!(hit.unrelated, 7);

        // Expired by TTL
        assert!(load_fresh(&db, 3600, None, 13_600).unwrap().is_none());
        // Disabled by zero TTL
        assert!(load_fresh(&db, 0, None, 10_001).unwrap().is_none());
        // Caller asks for range beyond cached finalized floor
        assert!(load_fresh(&db, 3600, Some(1002), 10_001).unwrap().is_none());
    }
}
