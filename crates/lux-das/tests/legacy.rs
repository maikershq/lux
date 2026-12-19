use axum::{Json, Router, routing::post};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;

const ID: &str = "DL4pWLrfh2wXiovZLtbjeXDYMoo6zoa7wFCVJX8qUpxw";
const PDA: &str = "CNufokc7qAgoGuZTqWGbBgJJTWUS7VM3pEkGCJSSWoCH";
const OWNER: &str = "GzFzShD9gDMdunCEZEBNMxsYvvjzsfNVrvZeqk6ETt6U";
async fn serve(app: Router) -> String {
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = socket.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(socket, app).await.unwrap() });
    format!("http://{addr}")
}

async fn read(mode: &str) -> Value {
    let mut fixtures: Value = serde_json::from_str(include_str!("fixtures/metadata.json")).unwrap();
    if mode == "program" {
        fixtures["metadata"]["owner"] = json!(ID);
    }
    if mode == "mint" || mode == "holder" || mode == "metadata" {
        let d = &mut fixtures[mode]["data"][0];
        let mut bytes = STANDARD.decode(d.as_str().unwrap()).unwrap();
        let pos = match mode {
            "mint" => 36,
            "holder" => 64,
            _ => 33,
        };
        bytes[pos] ^= 1;
        *d = json!(STANDARD.encode(bytes));
    }
    let log = Arc::new(Mutex::new(Vec::new()));
    let calls = log.clone();
    let handler = move |Json(req): Json<Value>| {
        log.lock().unwrap().push(req["method"].clone());
        let keys = &req["params"][0];
        let value = match req["method"].as_str().unwrap() {
            "getMultipleAccounts" => Value::Array(
                keys.as_array()
                    .unwrap()
                    .iter()
                    .map(|k| {
                        if k == ID {
                            fixtures["mint"].clone()
                        } else if k == PDA {
                            fixtures["metadata"].clone()
                        } else if *k == fixtures["address"] {
                            fixtures["holder"].clone()
                        } else {
                            Value::Null
                        }
                    })
                    .collect(),
            ),
            "getTokenLargestAccounts" => json!([{"amount":"1","address":fixtures["address"]}]),
            _ => panic!("unexpected call"),
        };
        async move {
            Json(
                json!({"jsonrpc":"2.0","id":req["id"],"result":{"value":value,"context":{"slot":555}}}),
            )
        }
    };
    let rpc = serve(Router::new().route("/", post(handler))).await;
    let url = serve(lux_das::router(&rpc).unwrap()).await;
    let result: Value = reqwest::Client::new()
        .post(url)
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"getAsset","params":{"id":ID}}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(calls.lock().unwrap().len() <= 4);
    result
}

#[tokio::test]
async fn verifies_mad_lads_pda_and_holder_without_any_das_endpoint() {
    let r = read("").await;
    assert_eq!(r["result"]["interface"], "ProgrammableNFT", "{r}");
    assert_eq!(r["result"]["content"]["metadata"]["name"], "Mad Lads #1");
    assert_eq!(r["result"]["ownership"]["owner"], OWNER);
    assert_eq!(r["result"]["ownership"]["frozen"], true);
    assert_eq!(
        r["result"]["grouping"][0]["group_value"],
        "J1S9H3QjnRtBbbuD4HjPV6RpRhwuk4zKbxsnCHuTgh9w"
    );
    for bad in ["program", "mint", "holder", "metadata"] {
        assert!(read(bad).await.get("error").is_some(), "{bad}");
    }
}

#[tokio::test]
async fn chunks_large_native_batches_and_bounds_concurrent_holder_discovery() {
    use lux_wire::types::Pubkey;
    use solana_address::Address;
    use std::{
        collections::BTreeMap,
        sync::atomic::{AtomicUsize, Ordering},
    };
    let f: Value = serde_json::from_str(include_str!("fixtures/metadata.json")).unwrap();
    let program: Pubkey = "metaqbxxUerdq28cj1RbAWkYQm3ybzjb6a8bt518x1s"
        .parse()
        .unwrap();
    let program = Address::new_from_array(program.0);
    let mut ids = Vec::new();
    let mut accounts = BTreeMap::new();
    let mut holders = BTreeMap::new();
    for i in 1..=35 {
        let mint = Pubkey([i; 32]);
        let addr = Pubkey([100 + i; 32]);
        let pda =
            Address::find_program_address(&[b"metadata", program.as_ref(), &mint.0], &program).0;
        ids.push(mint.to_string());
        holders.insert(mint.to_string(), addr);
        accounts.insert(mint.to_string(), f["mint"].clone());
        for (k, name, offset) in [
            (Pubkey(pda.to_bytes()).to_string(), "metadata", 33),
            (addr.to_string(), "holder", 0),
        ] {
            let mut a = f[name].clone();
            let mut b = STANDARD.decode(a["data"][0].as_str().unwrap()).unwrap();
            b[offset..offset + 32].copy_from_slice(&mint.0);
            a["data"][0] = json!(STANDARD.encode(b));
            accounts.insert(k, a);
        }
    }
    let peak = Arc::new(AtomicUsize::new(0));
    let high = peak.clone();
    let pending = Arc::new(AtomicUsize::new(0));
    let handler = move |Json(req): Json<Value>| {
        let keys = &req["params"][0];
        let largest = req["method"] == "getTokenLargestAccounts";
        let value = if largest {
            json!([{"amount":"1","address":holders[keys.as_str().unwrap()]}])
        } else {
            let keys = keys.as_array().unwrap();
            assert!(keys.len() <= 100);
            Value::Array(
                keys.iter()
                    .map(|k| accounts[k.as_str().unwrap()].clone())
                    .collect(),
            )
        };
        let (n, max) = (pending.clone(), high.clone());
        async move {
            if largest {
                max.fetch_max(1 + n.fetch_add(1, Ordering::SeqCst), Ordering::SeqCst);
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                n.fetch_sub(1, Ordering::SeqCst);
            }
            Json(
                json!({"jsonrpc":"2.0","id":req["id"],"result":{"value":value,"context":{"slot":555}}}),
            )
        }
    };
    ids.reverse();
    let rpc = serve(Router::new().route("/", post(handler))).await;
    let url = serve(lux_das::router(&rpc).unwrap()).await;
    let r: Value = reqwest::Client::new()
        .post(url)
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"getAssetBatch","params":{"ids":ids}}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r["result"].as_array().map(Vec::len), Some(ids.len()), "{r}");
    for (i, id) in ids.iter().enumerate() {
        assert_eq!(r["result"][i]["id"], *id);
    }
    assert!((2..=4).contains(&peak.load(Ordering::SeqCst)));
}
