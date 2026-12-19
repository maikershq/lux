//! Offline storage/CPU measurement. No RPC, signed transactions or network.
use std::time::Instant;

use lux_wire::types::Pubkey;
use serde_json::json;

use crate::{
    events::Change,
    pda,
    proof::{self, Commitment, hash},
    store::Store,
};

#[test]
#[ignore = "opt-in 16K leaf disk benchmark"]
fn sparse_store_scale() {
    let path = std::env::temp_dir().join(format!(
        "lux-scale-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let mut c = Commitment {
        tree: Pubkey([17; 32]),
        root: Pubkey([0; 32]),
        version: 1,
        depth: 20,
    };
    let mut store = Store::open(path.to_str().unwrap(), &[c.tree]).unwrap();
    let mut sample = vec![];
    let start = Instant::now();
    for batch in 0..1024u32 {
        let mut events = vec![];
        for i in batch * 16..(batch + 1) * 16 {
            let nonce = u64::from(i).to_le_bytes();
            let id = pda(proof::BUBBLEGUM, &[b"asset", &c.tree.0, &nonce]).unwrap();
            let owner = hash(&[&nonce]);
            let data = hash(&[&id.0]);
            let creators = Pubkey([0; 32]);
            let leaf = hash(&[
                &[1],
                &id.0,
                &owner.0,
                &owner.0,
                &nonce,
                &data.0,
                &creators.0,
            ]);
            let asset = json!({"id":id,"interface":"V1_NFT","burnt":false,"ownership":{"owner":owner},
                "content":{"metadata":{"name":"Offline sample"}},"grouping":[],
                "compression":{"tree":c.tree,"leaf_id":i,"compressed":true,"asset_hash":leaf,"data_hash":data,"creator_hash":creators}});
            events.push(Change {
                seq: u64::from(i) + 1,
                index: i,
                hash: leaf,
                asset: Some(asset),
            });
            if i % 16 == 0 {
                sample.push(id)
            }
        }
        store.ingest(c, 0, "offline", events).unwrap();
    }
    c.root = store.root(c).unwrap();
    store.publish(c, 16384).unwrap();
    assert_eq!(store.stats().unwrap()["assets"], 16384);
    let load = start.elapsed();
    let start = Instant::now();
    for id in sample {
        let p = store.path(id).unwrap().unwrap();
        assert_eq!(p.root, c.root);
        assert_eq!(p.proof["proof"].as_array().unwrap().len(), 20);
    }
    println!(
        "16,384 leaves in {load:?}, 1,024 local proofs in {:?}, {} bytes",
        start.elapsed(),
        path.metadata().unwrap().len()
    );
    drop(store);
    std::fs::remove_file(path).unwrap();
}
