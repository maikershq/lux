use axum::{Json, Router, routing::post};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::net::TcpListener;

const V1: &str = include_str!("fixtures/replay-v1.json");
const V2: &str = include_str!("fixtures/replay-v2.json");
const MOVE: &str = include_str!("fixtures/replay-transfer.json");
const BURN: &str = include_str!("fixtures/replay-burn.json");

async fn serve(app: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

struct Rpc {
    url: String,
    fixture: Value,
    calls: Arc<Mutex<Vec<Value>>>,
}

impl Rpc {
    async fn new(mut fixture: Value, missing: bool) -> Self {
        if missing {
            fixture["transactions"].as_array_mut().unwrap().remove(2);
        }
        let log = Arc::new(Mutex::new(Vec::new()));
        let calls = log.clone();
        let data = fixture.clone();
        let handler = move |Json(q): Json<Value>| {
            log.lock().unwrap().push(q.clone());
            let txs = data["transactions"].as_array().unwrap();
            let p = &q["params"];
            let result = match q["method"].as_str().unwrap() {
                "getSignaturesForAddress" => {
                    assert_eq!(p[0], data["tree"]);
                    let skip = txs
                        .iter()
                        .position(|t| t["transaction"]["signatures"][0] == p[1]["before"])
                        .map_or(0, |i| i + 1);
                    Value::Array(txs.iter().skip(skip).take(2).map(|t|json!({"signature":t["transaction"]["signatures"][0],"slot":t["slot"],"err":null})).collect())
                }
                "getTransaction" => txs
                    .iter()
                    .find(|t| t["transaction"]["signatures"][0] == p[0])
                    .unwrap()
                    .clone(),
                "getMultipleAccounts" => {
                    let rows = p[0]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|k| {
                            if k != &data["tree"] {
                                return Value::Null;
                            }
                            let mut row = data["header"].clone();
                            if p[1]["dataSlice"]["length"] == 32 {
                                assert_eq!(p[1]["dataSlice"]["offset"], data["offset"]);
                                row["data"][0] = data["root"].clone();
                            }
                            row
                        })
                        .collect::<Vec<_>>();
                    json!({"value":rows,"context":{"slot":data["slot"]}})
                }
                other => panic!("forbidden upstream method {other}"),
            };
            async move { Json(json!({"jsonrpc":"2.0","id":1,"result":result})) }
        };
        Self {
            url: serve(Router::new().route("/", post(handler))).await,
            fixture,
            calls,
        }
    }
    async fn run(&self, path: &str) -> String {
        let tree = self.fixture["tree"].as_str().unwrap().parse().unwrap();
        let url = serve(
            lux_das::router_local(
                &self.url,
                path,
                vec![tree],
                Duration::from_secs(60),
                Duration::ZERO,
            )
            .unwrap(),
        )
        .await;
        for _ in 0..150 {
            let h: Value = reqwest::get(format!("{url}/health"))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if h["local"]["ready"] == 1 || h["local"]["errors"] == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        url
    }
}
async fn ask(url: &str, m: &str, p: Value) -> Value {
    reqwest::Client::new()
        .post(url)
        .json(&json!({"jsonrpc":"2.0","method":m,"params":p,"id":1}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}

#[tokio::test]
async fn standard_rpc_only_replay_and_proof_round_trip() {
    for (fixture, id, owner) in [
        (
            V1,
            "BmYVNNeAAtGuzyRu87LTWCBo4Dt7BqdmECgb7pAbTm2x",
            "C57waY9vP2WMBhvoVyYVXyx7726tgaJiZk3JftCXGVTi",
        ),
        (
            V2,
            "4ktd3nUKp81sGdmTA6faw9TA21ZQawwwqMGmXEPkC6wD",
            "DU323DieHUGPmYamp6A4Ai1V4YSYgRi35mGpzJGrjf7k",
        ),
        (
            MOVE,
            "GzJknjjbF4KCRMDiDHiTfu2h9AmL7JD9W5iEsyDaLcQX",
            "uXuLp356bszsd15wsWFisVEK9Nxa3HEbfySfmbUJhLH",
        ),
    ] {
        let f = Rpc::new(serde_json::from_str(fixture).unwrap(), false).await;
        let url = f.run(":memory:").await;
        let r = ask(&url, "getAsset", json!({"id":id})).await;
        assert_eq!(r["result"]["ownership"]["owner"], owner, "{r}");
        let p = ask(&url, "getAssetProof", json!({"id":id})).await;
        assert_eq!(p["result"]["tree_id"], f.fixture["tree"], "{p}");
        let v = ask(
            &url,
            "verifyAssetProof",
            json!({"proof":p["result"],"asset":r["result"]}),
        )
        .await;
        assert_eq!(v["result"]["verified"], true, "{v}");
        let page = ask(
            &url,
            "getAssetsByOwner",
            json!({"ownerAddress":owner,"scope":"compressed"}),
        )
        .await;
        assert!(
            page["result"]["items"]
                .as_array()
                .unwrap()
                .iter()
                .any(|a| a["id"] == id)
        );
        if fixture != MOVE {
            let group = &r["result"]["grouping"][0]["group_value"];
            assert!(group.is_string(), "{r}");
            let resp = ask(
                &url,
                "getAssetsByGroup",
                json!({"groupKey":"collection","groupValue":group,"scope":"compressed","limit":2}),
            )
            .await;
            assert_eq!(resp["result"]["total"], 4, "{resp}");
            let b = ask(&url, "getAssetProofBatch", json!({"ids":[id,id]})).await;
            assert_eq!(b["result"][id], p["result"]);
        }
        assert!(f.calls.lock().unwrap().iter().all(|q| matches!(
            q["method"].as_str(),
            Some("getSignaturesForAddress" | "getMultipleAccounts" | "getTransaction")
        )));
    }
}

#[tokio::test]
async fn never_publish_an_incomplete_tree_or_a_stale_root() {
    for gap in [true, false] {
        let mut data: Value = serde_json::from_str(V2).unwrap();
        if !gap {
            data["root"] = json!("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=");
        }
        let f = Rpc::new(data, gap).await;
        let url = f.run(":memory:").await;
        let r = ask(
            &url,
            "searchAssets",
            json!({"compressed":true,"ownerAddress":f.fixture["tree"]}),
        )
        .await;
        assert!(r.get("error").is_some(), "{r}");
    }
}

#[tokio::test]
async fn burn_tombstones_survive_reverse_replay_and_restart() {
    let path = std::env::temp_dir().join(format!(
        "lux-replay-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    for round in 0..2 {
        let f = Rpc::new(serde_json::from_str(BURN).unwrap(), false).await;
        let url = f.run(path.to_str().unwrap()).await;
        let h: Value = reqwest::get(format!("{url}/health"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(h["local"]["ready"], 1, "{h}");
        assert_eq!(h["local"]["assets"], 0);
        let history = f
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|q| q["method"] == "getTransaction")
            .count();
        if round == 1 {
            assert_eq!(history, 0)
        } else {
            assert!(history >= 4)
        }
    }
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn incremental_restart_fetches_one_new_mint_and_accepts_loaded_keys() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    let path = std::env::temp_dir().join(format!(
        "lux-step-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let mut full: Value = serde_json::from_str(V2).unwrap();
    // Move the last static key into loaded addresses without changing compiled key indices.
    for tx in full["transactions"].as_array_mut().unwrap() {
        let loaded = tx["transaction"]["message"]["accountKeys"]
            .as_array_mut()
            .unwrap()
            .pop()
            .unwrap();
        tx["meta"]["loadedAddresses"]["readonly"] = json!([loaded]);
    }
    // Route the newest mint through a CPI instead of a top-level Bubblegum call.
    let tx = &mut full["transactions"][0];
    let mut mint = tx["transaction"]["message"]["instructions"][1].clone();
    mint["stackHeight"] = json!(2);
    tx["transaction"]["message"]["instructions"][1]["programIdIndex"] = json!(0);
    let inner = tx["meta"]["innerInstructions"][0]["instructions"]
        .as_array_mut()
        .unwrap();
    for ix in &mut *inner {
        ix["stackHeight"] = json!(ix["stackHeight"].as_u64().unwrap() + 1);
    }
    inner.insert(0, mint);
    let mut earlier = full.clone();
    earlier["transactions"].as_array_mut().unwrap().remove(0);
    let mut header = STANDARD
        .decode(full["header"]["data"][0].as_str().unwrap())
        .unwrap();
    header[56] = 3;
    header[64] = 3;
    header[72] = 4;
    earlier["header"]["data"][0] = json!(STANDARD.encode(header));
    earlier["offset"] = json!(80 + 3 * (40 + 32 * 10));
    let event = earlier["transactions"][0]["meta"]["innerInstructions"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|g| g["instructions"].as_array().unwrap())
        .filter_map(|ix| bs58::decode(ix["data"].as_str()?).into_vec().ok())
        .find(|b| b.len() == 446 && b.starts_with(&[0, 0]))
        .unwrap();
    earlier["root"] = json!(STANDARD.encode(&event[event.len() - 48..event.len() - 16]));
    let rpc = Rpc::new(earlier, false).await;
    let url = rpc.run(path.to_str().unwrap()).await;
    let health: Value = reqwest::get(format!("{url}/health"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["local"]["assets"], 3, "{health}");
    let next = Rpc::new(full, false).await;
    let url = next.run(path.to_str().unwrap()).await;
    let r = ask(
        &url,
        "getAssetProof",
        json!({"id":"4ktd3nUKp81sGdmTA6faw9TA21ZQawwwqMGmXEPkC6wD"}),
    )
    .await;
    assert!(r["result"]["proof"].is_array(), "{r}");
    assert_eq!(
        next.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|q| q["method"] == "getTransaction")
            .count(),
        1
    );
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn rejects_corrupt_leaf_events_and_non_bubblegum_invocations() {
    for mutate in [true, false] {
        let mut data: Value = serde_json::from_str(V1).unwrap();
        let tx = &mut data["transactions"][0];
        if mutate {
            for group in tx["meta"]["innerInstructions"].as_array_mut().unwrap() {
                for ix in group["instructions"].as_array_mut().unwrap() {
                    let mut b = bs58::decode(ix["data"].as_str().unwrap())
                        .into_vec()
                        .unwrap();
                    if b.len() == 209 {
                        b[41] ^= 1;
                        ix["data"] = json!(bs58::encode(b).into_string());
                    }
                }
            }
        } else {
            for k in tx["transaction"]["message"]["accountKeys"]
                .as_array_mut()
                .unwrap()
            {
                if k.as_str().unwrap().starts_with("BGUM") {
                    *k = json!("11111111111111111111111111111111")
                }
            }
        }
        let rpc = Rpc::new(data, false).await;
        let url = rpc.run(":memory:").await;
        let r = ask(
            &url,
            "getAssetProof",
            json!({"id":"BmYVNNeAAtGuzyRu87LTWCBo4Dt7BqdmECgb7pAbTm2x"}),
        )
        .await;
        assert_eq!(r["error"]["code"], -32008, "{r}");
    }
}

#[tokio::test]
async fn stale_disk_root_rebuilds_from_history_on_next_pass() {
    let path = std::env::temp_dir().join(format!(
        "lux-recover-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let data: Value = serde_json::from_str(V2).unwrap();
    let rpc = Rpc::new(data.clone(), false).await;
    rpc.run(path.to_str().unwrap()).await;
    let db = rusqlite::Connection::open(&path).unwrap();
    assert_eq!(
        db.execute("UPDATE node SET v=zeroblob(32) WHERE k=1", [])
            .unwrap(),
        1
    );
    drop(db);
    let broken = Rpc::new(data.clone(), false).await;
    let url = broken.run(path.to_str().unwrap()).await;
    let params = json!({"id":"4ktd3nUKp81sGdmTA6faw9TA21ZQawwwqMGmXEPkC6wD"});
    assert!(
        ask(&url, "getAssetProof", params.clone())
            .await
            .get("error")
            .is_some()
    );
    let repaired = Rpc::new(data, false).await;
    let new = repaired.run(path.to_str().unwrap()).await;
    assert!(ask(&new, "getAssetProof", params).await["result"]["proof"].is_array());
    let r = ask(
        &new,
        "searchAssets",
        json!({"scope":"all","compressed":true,"ownerAddress":repaired.fixture["tree"]}),
    )
    .await;
    assert_eq!(r["error"]["code"], -32007);
    std::fs::remove_file(path).unwrap();
}
