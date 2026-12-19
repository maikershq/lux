use std::sync::{Arc, Mutex};

use axum::{Json, Router, routing::post};
use base64::{Engine, engine::general_purpose::STANDARD};
use lux_wire::types::Pubkey;
use serde_json::{Value, json};
use tokio::net::TcpListener;

const CORE: &str = "CoREENxT6tW1HoK8ypY1SxRMZTcVPm7R94rH4PZNhX7d";
fn key(n: u8) -> Pubkey {
    Pubkey([n; 32])
}

fn record(n: u8) -> Value {
    let mut bytes = vec![if n == 9 { 5 } else { 1 }];
    bytes.extend([7; 32]);
    if n != 9 {
        bytes.push(if n == 4 { 1 } else { 2 });
        bytes.extend([9; 32]);
    }
    for field in [format!("Item {n}"), "https://example.org/nft".to_owned()] {
        bytes.extend((field.len() as u32).to_le_bytes());
        bytes.extend(field.as_bytes());
    }
    if n == 9 {
        bytes.extend(5u32.to_le_bytes());
        bytes.extend(2u32.to_le_bytes());
    } else {
        bytes.push(0);
    }
    if n == 6 {
        bytes.truncate(70)
    }
    json!({"owner": if n == 5 { key(1).to_string() } else { CORE.to_owned() },
           "executable":false,"data":[STANDARD.encode(bytes),"base64"]})
}

async fn serve(app: Router) -> String {
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = tcp.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(tcp, app).await.unwrap() });
    format!("http://{addr}")
}

fn reply(req: &Value, mode: &str, request_number: usize) -> Json<Value> {
    let id = req["id"].clone();
    if mode == "throttle" {
        return Json(json!({"jsonrpc":"2.0","id":id,"error":{"code":429,"message":"busy"}}));
    }
    let discovery = req["method"] == "getProgramAccounts";
    if !discovery && ((mode == "lag" && request_number == 2) || mode == "behind") {
        return Json(
            json!({"jsonrpc":"2.0","id":id,"error":{"code":-32016,"message":"minimum context slot not reached"}}),
        );
    }
    if mode == "overflow" && !discovery {
        return Json(json!({"jsonrpc":"2.0","id":id,"result":{"unused":"0".repeat(524_288)}}));
    }
    let values: Vec<Value> = if discovery {
        let ids = match mode {
            "duplicate" => vec![1, 1],
            "empty" => vec![],
            "transfer" if request_number > 2 => vec![1],
            _ => vec![2, 1],
        };
        ids.into_iter()
            .map(|n| json!({"pubkey":key(n),"account":{"owner":CORE,"executable":false}}))
            .collect()
    } else {
        req["params"][0]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| {
                let n = serde_json::from_value::<Pubkey>(v.clone()).unwrap().0[0];
                match (mode, n) {
                    (_, 8) | ("burn", 1) => Value::Null,
                    ("wrong-authority", 1) => record(4),
                    _ => record(n),
                }
            })
            .collect()
    };
    let slot = if discovery {
        77
    } else if mode == "old" {
        76
    } else {
        78
    };
    Json(json!({"jsonrpc":"2.0","id":id,"result":{"context":{"slot":slot},"value":values}}))
}

struct Fixture {
    url: String,
    requests: Arc<Mutex<Vec<Value>>>,
}

impl Fixture {
    async fn new(mode: &'static str) -> Self {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let log = requests.clone();
        let handler = move |Json(req): Json<Value>| {
            let request_number = {
                let mut log = log.lock().unwrap();
                log.push(req.clone());
                log.len()
            };
            async move { reply(&req, mode, request_number) }
        };
        let rpc = serve(Router::new().route("/", post(handler))).await;
        Self {
            url: serve(lux_das::router(&rpc).unwrap()).await,
            requests,
        }
    }

    async fn ask(&self, method: &str, params: Value) -> Value {
        let answer: Value = reqwest::Client::new()
            .post(&self.url)
            .json(&json!({"jsonrpc":"2.0","id":"abc","method":method,"params":params}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(answer["id"], "abc");
        answer
    }
}

fn group(page: usize) -> Value {
    json!({"groupKey":"collection","groupValue":key(9),"page":page,"limit":1})
}

#[tokio::test]
async fn discovers_once_and_reads_only_the_requested_page() {
    let f = Fixture::new("").await;
    let (a, b) = tokio::join!(
        f.ask("getAssetsByGroup", group(1)),
        f.ask("getAssetsByGroup", group(2))
    );
    for (answer, n) in [(a, 1), (b, 2)] {
        let r = &answer["result"];
        assert_eq!(r["total"], 2, "{answer}");
        assert_eq!(r["items"][0]["id"], json!(key(n)));
        assert_eq!(r["items"][0]["grouping"][0]["group_value"], json!(key(9)));
        assert_eq!(r["items"].as_array().unwrap().len(), 1);
        assert_eq!(r["indexSlot"], 77);
    }
    let log = f.requests.lock().unwrap();
    assert_eq!(log.len(), 3);
    assert_eq!(log[0]["params"][0], CORE);
    let cfg = &log[0]["params"][1];
    assert_eq!(cfg["dataSlice"]["length"], 0);
    assert_eq!(
        cfg["filters"],
        json!([{"memcmp":{"offset":0,"bytes":"2"}},{"memcmp":{"offset":33,"bytes":"3"}},{"memcmp":{"offset":34,"bytes":key(9)}}])
    );
    for req in &log[1..] {
        assert_eq!(req["method"], "getMultipleAccounts");
        assert_eq!(req["params"][0].as_array().unwrap().len(), 2);
        assert_eq!(req["params"][1]["minContextSlot"], 77);
        assert_eq!(req["params"][1]["commitment"], "finalized");
    }
}

#[tokio::test]
async fn direct_reads_preserve_nulls_order_and_authority_kind() {
    let f = Fixture::new("").await;
    let batch = f
        .ask(
            "getAssetBatch",
            json!({"ids":[key(1),key(5),key(8),key(4),key(9),key(1)]}),
        )
        .await;
    let items = batch["result"].as_array().unwrap();
    assert_eq!(items[0]["content"]["metadata"]["name"], "Item 1");
    assert_eq!(items[0]["ownership"]["owner"], json!(key(7)));
    assert_eq!(items[0], items[5]);
    assert!(items[1].is_null() && items[2].is_null());
    assert_eq!(items[3]["grouping"], json!([]));
    assert_eq!(
        items[4]["mpl_core_info"],
        json!({"num_minted":5,"current_size":2})
    );
    for n in [5, 6, 8] {
        let a = f.ask("getAsset", json!({"id":key(n)})).await;
        assert!(a.get("error").is_some(), "{a}");
    }
}

#[tokio::test]
async fn filters_intersect_and_transfers_and_bad_snapshots_fail_closed() {
    let f = Fixture::new("").await;
    let both = json!({"ownerAddress":key(7),"grouping":["collection",key(9)]});
    let a = f.ask("searchAssets", both).await;
    assert_eq!(a["result"]["total"], 2, "{a}");
    assert_eq!(
        f.requests.lock().unwrap()[0]["params"][1]["filters"][1]["memcmp"],
        json!({"offset":1,"bytes":key(7)})
    );
    for _ in 0..2 {
        let a = f
            .ask("getAssetsByOwner", json!({"ownerAddress":key(3)}))
            .await;
        assert!(a.get("error").is_some(), "{a}");
    }
    assert_eq!(
        f.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r["method"] == "getProgramAccounts")
            .count(),
        3
    );
    for mode in [
        "old",
        "duplicate",
        "burn",
        "wrong-authority",
        "empty",
        "throttle",
    ] {
        let f = Fixture::new(mode).await;
        let a = f.ask("getAssetsByGroup", group(1)).await;
        assert!(a.get("error").is_some(), "{mode} {a}");
        if mode == "throttle" {
            assert_eq!(a["error"]["code"], -32429);
        }
    }
}

#[tokio::test]
async fn rejects_unbounded_or_unsupported_queries_without_rpc() {
    let f = Fixture::new("").await;
    for (method, params) in [
        ("getAssetProof", json!({"id":key(1)})),
        ("searchAssets", json!({})),
        (
            "searchAssets",
            json!({"ownerAddress":key(2),"compressed":true}),
        ),
        ("getAssetsByOwner", json!({"ownerAddress":"abc"})),
        ("getAssetsByGroup", group(0)),
        ("getAssetsByGroup", group(usize::MAX)),
        (
            "getAssetsByGroup",
            json!({"groupKey":"creator","groupValue":key(1)}),
        ),
        ("getAssetBatch", json!({"ids":vec![key(1);101]})),
        (
            "getAssetsByOwner",
            json!({"ownerAddress":key(2),"limit":101}),
        ),
    ] {
        let a = f.ask(method, params).await;
        assert!(a.get("error").is_some(), "{method} {a}");
    }
    assert!(f.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn retries_replica_lag_once_and_never_relaxes_the_slot_floor() {
    for mode in ["lag", "behind"] {
        let f = Fixture::new(mode).await;
        let a = f.ask("getAssetsByGroup", group(1)).await;
        assert_eq!(a.get("result").is_some(), mode == "lag", "{a}");
        let reqs = f.requests.lock().unwrap();
        assert_eq!(reqs.len(), 3);
        assert_eq!(reqs[1], reqs[2]);
        assert_eq!(reqs[1]["params"][1]["minContextSlot"], 77);
    }
}

#[tokio::test]
async fn bounds_page_payload_and_handles_empty_pages_and_successful_owner_reads() {
    let f = Fixture::new("overflow").await;
    assert_eq!(
        f.ask("getAsset", json!({"id":key(1)})).await["error"]["code"],
        -32005
    );
    let f = Fixture::new("").await;
    let a = f.ask("getAssetsByGroup", group(3)).await;
    assert_eq!(a["result"]["items"], json!([]));
    assert_eq!(a["result"]["total"], 2);
    let a = f
        .ask("getAssetsByOwner", json!({"ownerAddress":key(7)}))
        .await;
    assert_eq!(a["result"]["items"].as_array().unwrap().len(), 2);
    assert_eq!(a["result"]["scope"], "MplCoreAsset");
}

#[tokio::test]
async fn nonvisible_transfers_change_owner_totals_on_next_query() {
    for method in ["getAssetsByOwner", "searchAssets"] {
        let f = Fixture::new("transfer").await;
        let mut p = json!({"ownerAddress":key(7),"limit":1});
        if method == "searchAssets" {
            p["grouping"] = json!(["collection", key(9)]);
        }
        let before = f.ask(method, p.clone()).await;
        let after = f.ask(method, p).await;
        assert_eq!(before["result"]["total"], 2);
        assert_eq!(after["result"]["total"], 1);
    }
}
