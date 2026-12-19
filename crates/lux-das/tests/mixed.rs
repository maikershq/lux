use axum::{Json, Router, routing::post};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;

async fn serve(app: Router) -> String {
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = socket.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(socket, app).await.unwrap() });
    format!("http://{addr}")
}

fn cases() -> Vec<Value> {
    serde_json::from_str(include_str!("fixtures/bubblegum.json")).unwrap()
}

fn mock(req: &Value, c: &Value, mode: &str) -> Value {
    if let Some(paths) = c["paths"].as_array() {
        let ids = req["params"]["ids"].as_array();
        let find = |id: &Value| paths.iter().find(|p| &p["asset"]["id"] == id).unwrap();
        return match req["method"].as_str().unwrap() {
            "getAssetBatch" => Value::Array(
                ids.unwrap()
                    .iter()
                    .map(|id| find(id)["asset"].clone())
                    .collect(),
            ),
            "getAssetProofBatch" => {
                let mut map = json!({});
                for id in ids.unwrap() {
                    map[id.as_str().unwrap()] = find(id)["proof"].clone();
                }
                map
            }
            _ => {
                let mut first = paths[0].clone();
                first["header"] = c["header"].clone();
                first["root"] = c["root"].clone();
                mock(req, &first, mode)
            }
        };
    }
    let asset = &c["asset"];
    let proof = &c["proof"];
    let p = &req["params"];
    match req["method"].as_str().unwrap() {
        "getAssetsByGroup" | "getAssetsByOwner" | "searchAssets" => {
            json!({"page":1,"items":[asset]})
        }
        "getAssetBatch" => json!([asset]),
        "getAssetProofBatch" => json!({asset["id"].as_str().unwrap():proof}),
        "getMultipleAccounts" => {
            let mut rows = vec![];
            for id in p[0].as_array().unwrap() {
                let mut row = Value::Null;
                if id == &proof["tree_id"] {
                    row = c["header"].clone();
                    if p[1]["dataSlice"]["length"] == 32 {
                        row["data"][0] = c["root"].clone();
                        if mode == "stale" {
                            row["data"][0] = json!("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=");
                        }
                    }
                    if p[1]["dataSlice"]["length"] == 80
                        && (mode == "authority"
                            || (mode == "rotate" && p[1]["minContextSlot"] == 555))
                    {
                        use base64::{Engine, engine::general_purpose::STANDARD};
                        let mut b = STANDARD.decode(row["data"][0].as_str().unwrap()).unwrap();
                        b[if mode == "authority" { 10 } else { 56 }] ^= 1;
                        row["data"][0] = json!(STANDARD.encode(b));
                    }
                    if mode == "program" {
                        row["owner"] = json!("11111111111111111111111111111111");
                    }
                }
                rows.push(row);
            }
            json!({"context":{"slot":555},"value":rows})
        }
        m => panic!("unexpected RPC {m}"),
    }
}

struct Test {
    url: String,
    requests: Arc<Mutex<Vec<Value>>>,
}

impl Test {
    async fn new(c: Value, mode: &'static str) -> Self {
        let log = Arc::new(Mutex::new(Vec::new()));
        let requests = log.clone();
        let handler = move |Json(req): Json<Value>| {
            log.lock().unwrap().push(req.clone());
            let result = mock(&req, &c, mode);
            async move { Json(json!({"jsonrpc":"2.0","id":req["id"],"result":result})) }
        };
        let rpc = serve(Router::new().route("/", post(handler))).await;
        let witness = (mode != "local").then_some(rpc.as_str());
        let url = serve(lux_das::router_with_witness(&rpc, witness).unwrap()).await;
        Self { url, requests }
    }
    async fn call(&self, m: &str, p: Value) -> Value {
        reqwest::Client::new()
            .post(&self.url)
            .json(&json!({"jsonrpc":"2.0","id":"test","method":m,"params":p}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap()
    }
}

#[tokio::test]
async fn verifies_mainnet_v1_delegated_and_v2_paths_and_batches() {
    for case in cases() {
        let f = Test::new(case.clone(), "").await;
        let id = &case["asset"]["id"];
        let a = f.call("getAsset", json!({"id":id})).await;
        assert_eq!(a["result"]["id"], *id, "{a}");
        assert_eq!(
            a["result"]["ownership"]["owner"],
            case["asset"]["ownership"]["owner"]
        );
        let p = f.call("getAssetProof", json!({"id":id})).await;
        assert_eq!(p["result"]["root"], case["proof"]["root"], "{p}");
        let b = f.call("getAssetProofBatch", json!({"ids":[id]})).await;
        assert_eq!(
            b["result"][id.as_str().unwrap()]["proof"],
            case["proof"]["proof"],
            "{b}"
        );
        assert!(
            f.requests
                .lock()
                .unwrap()
                .iter()
                .filter(|r| r["method"] == "getMultipleAccounts"
                    && r["params"][0][0] == case["proof"]["tree_id"])
                .all(|r| r["params"][1]["dataSlice"]["length"].as_u64().unwrap() <= 80)
        );
    }
}

#[tokio::test]
async fn rejects_forgery_and_accepts_supplied_witness_without_das() {
    let c = cases().remove(2);
    let params = json!({"asset":c["asset"],"proof":c["proof"]});
    let f = Test::new(c.clone(), "local").await;
    let valid = f.call("verifyAssetProof", params.clone()).await;
    assert_eq!(valid["result"]["verified"], true, "{valid}");
    for pointer in [
        "/asset/id",
        "/asset/ownership/owner",
        "/asset/compression/data_hash",
        "/asset/compression/asset_data_hash",
        "/asset/compression/collection_hash",
        "/proof/leaf",
        "/proof/tree_id",
        "/proof/root",
        "/proof/proof/0",
    ] {
        let mut bad = params.clone();
        *bad.pointer_mut(pointer).unwrap() = json!("11111111111111111111111111111111");
        assert!(
            f.call("verifyAssetProof", bad).await.get("error").is_some(),
            "{pointer}"
        );
    }
    for pointer in [
        "/proof/node_index",
        "/asset/compression/leaf_id",
        "/asset/compression/flags",
    ] {
        let mut bad = params.clone();
        *bad.pointer_mut(pointer).unwrap() = json!(123);
        assert!(f.call("verifyAssetProof", bad).await.get("error").is_some());
    }
    assert!(
        f.requests
            .lock()
            .unwrap()
            .iter()
            .all(|r| r["method"] == "getMultipleAccounts")
    );
    for mode in ["program", "stale", "authority", "rotate"] {
        let bad = Test::new(c.clone(), mode).await;
        assert!(
            bad.call("verifyAssetProof", params.clone())
                .await
                .get("error")
                .is_some()
        );
    }
}

#[tokio::test]
async fn verifies_collection_membership_and_rejects_spoofed_group_labels() {
    for mut c in cases().into_iter().skip(1) {
        let f = Test::new(c.clone(), "").await;
        let mut group = json!({"groupKey":"collection","groupValue":c["asset"]["grouping"][0]["group_value"],"scope":"all"});
        let page = f.call("getAssetsByGroup", group.clone()).await;
        assert_eq!(
            page["result"]["items"][0]["grouping"][0]["verified"], true,
            "{page}"
        );
        group["groupValue"] = json!("11111111111111111111111111111111");
        c["asset"]["grouping"][0]["group_value"] = group["groupValue"].clone();
        let bad = Test::new(c, "").await.call("getAssetsByGroup", group).await;
        assert!(bad.get("error").is_some() || bad["result"]["items"] == json!([]));
    }
}

#[tokio::test]
async fn limits_witnesses_and_deduplicates_before_hydration() {
    let c = cases().remove(0);
    let id = &c["asset"]["id"];
    let f = Test::new(c.clone(), "").await;
    for (m, p) in [
        ("getAssetProofBatch", json!({"ids":vec![id;17]})),
        (
            "getAssetsByOwner",
            json!({"scope":"all","ownerAddress":id,"limit":17}),
        ),
    ] {
        assert_eq!(f.call(m, p).await["error"]["code"], -32602);
    }
    assert!(f.requests.lock().unwrap().is_empty());
    let r = f.call("getAssetBatch", json!({"ids":[id,id]})).await;
    assert_eq!(r["result"][0]["id"], *id, "{r}");
    assert_eq!(r["result"][0], r["result"][1]);
    let reqs = f.requests.lock().unwrap();
    assert_eq!(reqs.len(), 6);
    assert_eq!(reqs[1]["params"]["ids"], json!([id]));
    let slices = reqs[3..]
        .iter()
        .map(|r| r["params"][1]["dataSlice"]["length"].as_u64().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(slices, vec![80, 32, 80]);
}

#[tokio::test]
async fn verifies_two_distinct_leaves_against_one_root_or_rejects_the_whole_batch() {
    let mut c: Value = serde_json::from_str(include_str!("fixtures/shared.json")).unwrap();
    let ids = c["paths"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["asset"]["id"].as_str().unwrap().to_string())
        .collect::<Vec<_>>();
    let f = Test::new(c.clone(), "").await;
    let r = f
        .call("getAssetProofBatch", json!({"ids":[ids[1],ids[0],ids[1]]}))
        .await;
    assert_eq!(r["result"].as_object().unwrap().len(), 2);
    for (i, id) in ids.iter().enumerate() {
        assert_eq!(r["result"][id], c["paths"][i]["proof"]);
    }
    {
        let log = f.requests.lock().unwrap();
        assert_eq!(log.len(), 5);
        assert!(
            log[2..]
                .iter()
                .all(|q| q["params"][0] == json!([c["paths"][0]["proof"]["tree_id"]]))
        );
        assert_eq!(
            log[3]["params"][1]["dataSlice"],
            json!({"offset":c["offset"],"length":32})
        );
    }
    c["paths"][1]["proof"]["proof"][0] = json!(ids[0]);
    let bad = Test::new(c, "")
        .await
        .call("getAssetProofBatch", json!({"ids":ids}))
        .await;
    assert_eq!(bad["error"]["code"], -32006);
    assert!(bad.get("result").is_none());
}
