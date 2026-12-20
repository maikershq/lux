use crate::{
    events::Change,
    pda,
    proof::{BUBBLEGUM, Commitment, hash},
    store::Store,
};
use lux_wire::types::Pubkey;
use rusqlite::params;
use serde_json::json;

fn tree(depth: usize) -> Commitment {
    Commitment {
        tree: Pubkey([53; 32]),
        version: 1,
        depth,
        root: Pubkey([0; 32]),
    }
}
fn change(c: Commitment, index: u32, seq: u64, live: bool) -> Change {
    let nonce = u64::from(index).to_le_bytes();
    let owner = Pubkey([seq as u8; 32]);
    let id = pda(BUBBLEGUM, &[b"asset", &c.tree.0, &nonce]).unwrap();
    let data = hash(&[&nonce]);
    let creators = Pubkey([0; 32]);
    let h = hash(&[
        &[1],
        &id.0,
        &owner.0,
        &owner.0,
        &nonce,
        &data.0,
        &creators.0,
    ]);
    let a = json!({"id":id,"interface":"V1_NFT","burnt":false,"ownership":{"owner":owner,"delegate":null},
  "content":{"metadata":{}},"grouping":[],"compression":{"tree":c.tree,"leaf_id":index,"compressed":true,
  "asset_hash":h,"data_hash":data,"creator_hash":creators}});
    Change {
        seq,
        index,
        hash: if live { h } else { Pubkey([0; 32]) },
        asset: live.then_some(a),
    }
}
fn expected(mut level: Vec<Pubkey>, mut i: usize) -> (Pubkey, Vec<Pubkey>) {
    let mut siblings = Vec::new();
    while level.len() > 1 {
        siblings.push(level[i ^ 1]);
        level = level
            .as_chunks::<2>()
            .0
            .iter()
            .map(|p| hash(&[&p[0].0, &p[1].0]))
            .collect();
        i >>= 1;
    }
    (level[0], siblings)
}
#[test]
fn compact_sparse_replacements_tombstones_and_boundaries() {
    for depth in [3, 4, 5, 8] {
        let mut c = tree(depth);
        let mut store = Store::open(":memory:", &[c.tree]).unwrap();
        let n = 1u32 << depth;
        let mut full = vec![Pubkey([0; 32]); n as usize];
        let mut batch = vec![];
        for i in 0..n {
            let e = change(c, i, u64::from(i) + 1, true);
            full[i as usize] = e.hash;
            batch.push((c, vec![e]));
        }
        batch.reverse();
        let burn = change(c, 1, u64::from(n) + 1, false);
        full[1] = burn.hash;
        batch.insert(0, (c, vec![burn]));
        let replace = change(c, n - 1, u64::from(n) + 2, true);
        full[(n - 1) as usize] = replace.hash;
        batch.push((c, vec![replace]));
        assert_eq!(store.import(batch).unwrap(), u64::from(n) + 2);
        assert_eq!(
            store
                .db
                .query_row("SELECT count(*) FROM pending", [], |r| r.get::<_, usize>(0))
                .unwrap(),
            1
        );
        let rows = store
            .db
            .query_row("SELECT count(*) FROM node", [], |r| r.get::<_, u32>(0))
            .unwrap();
        assert!(rows < (n / 16).max(1) * 2, "{rows}");
        c.root = store.root(c).unwrap();
        assert_eq!(c.root, expected(full.clone(), 0).0);
        store.publish(c, u64::from(n) + 2).unwrap();
        for i in [0, 1, 7, 15, 16, 30, 31, n - 1]
            .into_iter()
            .filter(|i| *i < n)
        {
            let id = pda(
                BUBBLEGUM,
                &[b"asset", &c.tree.0, &u64::from(i).to_le_bytes()],
            )
            .unwrap();
            let path = store.path(id).unwrap();
            if i == 1 {
                assert!(path.is_none())
            } else {
                let (root, siblings) = expected(full.clone(), i as usize);
                let path = path.unwrap();
                assert_eq!(path.root, root);
                assert_eq!(path.proof["proof"], json!(siblings));
            }
        }
        let changes = (0..n)
            .filter(|i| *i != 1)
            .enumerate()
            .map(|(i, j)| change(c, j, u64::from(n) + 3 + i as u64, false))
            .collect();
        store.ingest(c, u64::from(n) + 2, "clear", changes).unwrap();
        assert_eq!(
            store.root(c).unwrap(),
            expected(vec![Pubkey([0; 32]); n as usize], 0).0
        );
    }
}

#[test]
fn mixed_legacy_json_and_packed_rows_survive_gap_closure() {
    let mut c = tree(5);
    let mut db = Store::open(":memory:", &[c.tree]).unwrap();
    let e = change(c, 0, 1, true);
    let a = e.asset.unwrap();
    let id = a["id"].as_str().unwrap();
    let t = db.ids[&c.tree];
    db.db
        .execute(
            "INSERT INTO leaf VALUES(?,0,1,?,?,NULL,?)",
            params![t, id, a["ownership"]["owner"].as_str(), a.to_string()],
        )
        .unwrap();
    db.db
        .execute("INSERT INTO pending(t,seq) VALUES(?,1)", [t])
        .unwrap();
    db.db
        .execute("UPDATE tree SET seen=1,assets=1 WHERE t=?", [t])
        .unwrap();
    db.ingest(
        c,
        0,
        "a",
        vec![change(c, 2, 3, true), change(c, 2, 3, true)],
    )
    .unwrap();
    assert_eq!(db.progress(c.tree).unwrap().seen, 2);
    db.ingest(
        c,
        0,
        "b",
        vec![change(c, 1, 2, true), change(c, 0, 1, true)],
    )
    .unwrap();
    assert_eq!(db.progress(c.tree).unwrap().seen, 3);
    assert_eq!(db.progress(c.tree).unwrap().newest, 3);
    assert_eq!(
        db.db
            .query_row("SELECT count(*) FROM pending", [], |r| r.get::<_, usize>(0))
            .unwrap(),
        1
    );
    c.root = db.root(c).unwrap();
    db.publish(c, 3).unwrap();
    db.path(id.parse().unwrap()).unwrap().unwrap();
    let id2 = pda(BUBBLEGUM, &[b"asset", &c.tree.0, &1u64.to_le_bytes()]).unwrap();
    db.path(id2).unwrap().unwrap();
    assert_eq!(
        db.db
            .query_row("SELECT typeof(asset) FROM leaf WHERE pos=1", [], |r| r
                .get::<_, String>(
                0
            ))
            .unwrap(),
        "blob"
    );
}
