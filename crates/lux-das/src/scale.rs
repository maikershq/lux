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
    measure(None);
}

#[test]
#[ignore = "opt-in V2 metadata and secondary index sizing"]
fn grouped_store_scale() {
    for uri_bytes in [128, 512] {
        print!("grouped V2, {uri_bytes} URI bytes: ");
        measure(Some(uri_bytes));
    }
}

fn measure(uri_bytes: Option<usize>) {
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
        version: if uri_bytes.is_some() { 2 } else { 1 },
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
            let (leaf, asset) = if let Some(n) = uri_bytes {
                let collection = Pubkey([7; 32]);
                let group = hash(&[&collection.0]);
                let delegate = Pubkey([9; 32]);
                let extra = hash(&[&data.0]);
                let leaf = hash(&[
                    &[2],
                    &id.0,
                    &owner.0,
                    &delegate.0,
                    &nonce,
                    &data.0,
                    &creators.0,
                    &group.0,
                    &extra.0,
                    &[0],
                ]);
                let uri = format!("https://example.org/{id}/");
                let uri = uri.clone() + &"x".repeat(n - uri.len());
                let asset = json!({"id":id,"interface":"MplBubblegumV2","burnt":false,"ownership":{"owner":owner,"delegate":delegate},
                    "content":{"metadata":{"name":format!("Offline sample #{i}"),"symbol":"TEST"},"json_uri":uri},
                    "grouping":[{"group_key":"collection","group_value":collection,"verified":true}],
                    "compression":{"tree":c.tree,"leaf_id":i,"compressed":true,"asset_hash":leaf,"data_hash":data,
                    "creator_hash":creators,"collection_hash":group,"asset_data_hash":extra,"flags":0}});
                (leaf, asset)
            } else {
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
                (leaf, asset)
            };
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
