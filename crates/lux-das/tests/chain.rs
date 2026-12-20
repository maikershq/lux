use axum::{Json, Router, routing::post};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

const V1: &str = include_str!("fixtures/replay-v1.json");
const V2: &str = include_str!("fixtures/replay-v2.json");
const OWNER: &str = "C57waY9vP2WMBhvoVyYVXyx7726tgaJiZk3JftCXGVTi";
const ID: &str = "BmYVNNeAAtGuzyRu87LTWCBo4Dt7BqdmECgb7pAbTm2x";
const SLOT: u64 = 483558300;
async fn serve(app: Router) -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    format!("http://{addr}")
}
async fn rpc(mode: Arc<AtomicUsize>, reads: Arc<AtomicUsize>) -> String {
    let a: Value = serde_json::from_str(V1).unwrap();
    let b: Value = serde_json::from_str(V2).unwrap();
    let handler = move |Json(q): Json<Value>| {
        let phase = mode.load(Ordering::SeqCst);
        if let Some(batch) = q.as_array() {
            reads.fetch_add(1, Ordering::SeqCst);
            if phase == 5 {
                return std::future::ready(Json(
                    json!({"jsonrpc":"2.0","id":null,"error":{"code":-32600}}),
                ));
            }
            assert_eq!(phase, 4);
            let rows = batch
                .iter()
                .rev()
                .map(|req| {
                    assert_eq!(req["method"], "getTransaction");
                    let t = [&a, &b]
                        .into_iter()
                        .flat_map(|f| f["transactions"].as_array().unwrap())
                        .find(|t| t["transaction"]["signatures"][0] == req["params"][0])
                        .unwrap();
                    json!({"jsonrpc":"2.0","id":req["id"],"result":t})
                })
                .collect::<Vec<_>>();
            return std::future::ready(Json(json!(rows)));
        }
        let p = &q["params"];
        let result = match q["method"].as_str().unwrap() {
            "getProgramAccounts" => {
                assert_eq!(p[1]["dataSlice"], json!({"offset":0,"length":80}));
                assert_eq!(p[1]["withContext"], true);
                assert_eq!(p[1]["filters"][0]["memcmp"]["bytes"], "5R");
                assert_eq!(p[1]["commitment"], "finalized");
                let mut list = vec![];
                if p[0] == a["header"]["owner"] {
                    list.push(json!({"pubkey":a["tree"],"account":a["header"]}));
                    list.push(json!({"pubkey":OWNER,"account":a["header"]})); // unrelated compression account
                } else {
                    assert_eq!(p[0], b["header"]["owner"]);
                    if phase == 1 {
                        return std::future::ready(Json(
                            json!({"jsonrpc":"2.0","id":1,"error":{"code":-32016}}),
                        ));
                    }
                    if phase >= 2 {
                        list.push(json!({"pubkey":b["tree"],"account":b["header"]}));
                    }
                }
                json!({"value":list,"context":{"slot":SLOT}})
            }
            "getSignaturesForAddress" => {
                let data = if p[0] == a["tree"] {
                    &a
                } else {
                    assert_eq!(p[0], b["tree"]);
                    &b
                };
                let rows = data["transactions"].as_array().unwrap();
                if phase == 6 && p[0] == a["tree"] && p[1]["before"].is_null() {
                    let failed = (1..=8u8).map(|i|json!({"slot":SLOT, "signature":bs58::encode([i;64]).into_string(), "err":"failed"})).collect::<Vec<_>>();
                    return std::future::ready(Json(
                        json!({"jsonrpc":"2.0","id":1,"result":failed}),
                    ));
                }
                let start = rows
                    .iter()
                    .position(|t| t["transaction"]["signatures"][0] == p[1]["before"])
                    .map_or(0, |i| i + 1);
                let list=rows.iter().skip(start).take(p[1]["limit"].as_u64().unwrap() as usize).map(|t| json!({"signature":t["transaction"]["signatures"][0],"slot":t["slot"],"err":null})).collect::<Vec<_>>();
                json!(list)
            }
            "getTransaction" => {
                reads.fetch_add(1, Ordering::SeqCst);
                let tx = [&a, &b]
                    .into_iter()
                    .flat_map(|f| f["transactions"].as_array().unwrap())
                    .find(|t| t["transaction"]["signatures"][0] == p[0])
                    .unwrap();
                if phase == 2 && b["transactions"].as_array().unwrap().contains(tx) {
                    Value::Null
                } else {
                    tx.clone()
                }
            }
            "getMultipleAccounts" => {
                let list = p[0]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|k| {
                        let Some(f) = [&a, &b].into_iter().find(|f| &f["tree"] == k) else {
                            return Value::Null;
                        };
                        let mut h = f["header"].clone();
                        if p[1]["dataSlice"]["length"] == 32 {
                            assert_eq!(p[1]["dataSlice"]["offset"], f["offset"]);
                            h["data"][0] = f["root"].clone();
                        }
                        h
                    })
                    .collect::<Vec<_>>();
                json!({"value":list,"context":{"slot":SLOT}})
            }
            other => panic!("forbidden method {other}"),
        };
        std::future::ready(Json(json!({"jsonrpc":"2.0","id":1,"result":result})))
    };
    serve(Router::new().route("/", post(handler))).await
}
async fn call(url: &str, m: &str, params: Value) -> Value {
    reqwest::Client::new()
        .post(url)
        .json(&json!({"jsonrpc":"2.0","id":5,"method":m,"params":params}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}
async fn wait(url: &str, ok: impl Fn(&Value) -> bool) -> Value {
    let mut h = Value::Null;
    for _ in 0..400 {
        h = reqwest::get(format!("{url}/health"))
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()["local"]
            .clone();
        if ok(&h) {
            return h;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{h}")
}
async fn run(source: &str) -> String {
    serve(
        lux_das::router_chain(
            source,
            ":memory:",
            Duration::from_millis(150),
            Duration::ZERO,
            None,
        )
        .unwrap(),
    )
    .await
}
#[tokio::test]
async fn auto_discovery_two_programs_partial_pages_and_recovery() {
    let mode = Arc::new(AtomicUsize::new(0));
    let src = rpc(mode.clone(), Arc::default()).await;
    let url = run(&src).await;
    let h = wait(&url, |h| h["ready"] == 1).await;
    assert_eq!(h["trees"], 1);
    assert_eq!(h["assets"], 4);
    assert_eq!(h["targetChanges"], 4);
    mode.store(1, Ordering::SeqCst);
    let h = wait(&url, |h| h["scanFailed"] == true).await;
    assert_eq!(h["ready"], 1);
    assert!(call(&url, "getAssetProof", json!({"id":ID})).await["result"]["proof"].is_array());
    mode.store(2, Ordering::SeqCst);
    wait(&url, |h| h["trees"] == 2 && h["errors"] == 1).await;
    let q = json!({"ownerAddress":OWNER,"scope":"compressed"});
    let partial = call(&url, "getAssetsByOwner", q.clone()).await;
    assert_eq!(partial["result"]["coverage"]["partial"], true, "{partial}");
    assert!(
        partial["result"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|a| a["id"] == ID)
    );
    assert_eq!(
        call(&url, "getAssetProof", json!({"id":OWNER})).await["error"]["code"],
        -32008
    );
    mode.store(3, Ordering::SeqCst);
    let h = wait(&url, |h| h["ready"] == 2).await;
    assert_eq!(h["assets"], 8);
    assert_eq!(h["errors"], 0);
    let page = call(&url, "getAssetsByOwner", q).await;
    assert_eq!(page["result"]["coverage"]["partial"], false, "{page}");
    assert_eq!(page["result"]["coverage"]["mode"], "full-chain");
    assert_eq!(page["result"]["discovery"], "local");
}
#[tokio::test]
async fn no_results_before_first_successful_census() {
    let src = rpc(Arc::new(AtomicUsize::new(1)), Arc::default()).await;
    let url = run(&src).await;
    wait(&url, |h| h["scanFailed"] == true).await;
    assert_eq!(
        call(
            &url,
            "getAssetsByOwner",
            json!({"ownerAddress":OWNER,"scope":"compressed"})
        )
        .await["error"]["code"],
        -32008
    );
}

#[tokio::test]
async fn bulk_seed_requires_fresh_roots_and_restarts_without_history() {
    let reads = Arc::new(AtomicUsize::new(0));
    let src = rpc(Arc::new(AtomicUsize::new(3)), reads.clone()).await;
    let path = std::env::temp_dir().join(format!(
        "lux-chain-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let file = path.to_str().unwrap();
    let mut stream = String::new();
    for data in [V1, V2] {
        let f: Value = serde_json::from_str(data).unwrap();
        for row in f["transactions"].as_array().unwrap().iter().rev() {
            stream.push_str(&format!("{row}\n"));
        }
    }
    for count in [8, 0] {
        let result = lux_das::import_chain(&src, file, Some(2 << 20), stream.as_bytes())
            .await
            .unwrap();
        assert_eq!(result["staged"], count);
        assert_eq!(result["catalog"]["ready"], 0);
    }
    let url = serve(
        lux_das::router_chain(
            &src,
            file,
            Duration::from_secs(60),
            Duration::ZERO,
            Some(2 << 20),
        )
        .unwrap(),
    )
    .await;
    let h = wait(&url, |h| h["ready"] == 2).await;
    assert_eq!(h["verifiedChanges"], 8);
    assert_eq!(reads.load(Ordering::SeqCst), 0);
    assert!(call(&url, "getAssetProof", json!({"id":ID})).await["result"]["proof"].is_array());
    assert!(
        lux_das::import_chain(&src, file, None, stream.as_bytes())
            .await
            .is_err()
    );
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn retries_interrupted_tree_before_next_census() {
    let mode = Arc::new(AtomicUsize::new(2));
    let src = rpc(mode.clone(), Arc::default()).await;
    let url = serve(
        lux_das::router_chain(
            &src,
            ":memory:",
            Duration::from_secs(3600),
            Duration::ZERO,
            None,
        )
        .unwrap(),
    )
    .await;
    wait(&url, |h| h["errors"] == 1 && h["ready"] == 1).await;
    mode.store(3, Ordering::SeqCst);
    wait(&url, |h| h["ready"] == 2 && h["errors"] == 0).await;
}

#[tokio::test]
async fn reverse_order_batch_and_incompatible_endpoint() {
    for (mode, requests) in [(4, 2), (5, 9)] {
        let reads = Arc::new(AtomicUsize::new(0));
        let src = rpc(Arc::new(AtomicUsize::new(mode)), reads.clone()).await;
        let url = serve(
            lux_das::router_chain_batched(
                &src,
                ":memory:",
                Duration::from_secs(60),
                Duration::ZERO,
                None,
                4,
            )
            .unwrap(),
        )
        .await;
        let h = wait(&url, |h| h["ready"] == 2).await;
        assert_eq!(h["verifiedChanges"], 8);
        assert_eq!(h["assets"], 8);
        assert_eq!(reads.load(Ordering::SeqCst), requests);
        assert!(call(&url, "getAssetProof", json!({"id":ID})).await["result"]["proof"].is_array());
    }
}

#[tokio::test]
async fn partial_prefix_can_advance_past_a_page_of_failed_signatures() {
    let src = rpc(Arc::new(AtomicUsize::new(6)), Arc::default()).await;
    let path = std::env::temp_dir().join(format!(
        "lux-prefix-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let file = path.to_str().unwrap();
    let f: Value = serde_json::from_str(V1).unwrap();
    let line = f["transactions"][3].to_string();
    let stats = lux_das::import_chain(&src, file, None, line.as_bytes())
        .await
        .unwrap();
    assert_eq!(stats["staged"], 1);
    let url = serve(
        lux_das::router_chain(&src, file, Duration::from_secs(60), Duration::ZERO, None).unwrap(),
    )
    .await;
    wait(&url, |h| h["ready"] == 2).await;
    std::fs::remove_file(path).unwrap();
}

#[cfg(feature = "archive")]
#[tokio::test]
async fn prior_trees_require_complete_sequences_and_matching_roots() {
    let source = rpc(Arc::new(AtomicUsize::new(3)), Arc::default()).await;
    let mut db = lux_das::archive::Archive::open(&source, ":memory:", 2 << 20, SLOT)
        .await
        .unwrap();
    let mut slots = db.seed_slots(&source).await.unwrap();
    assert_eq!(slots.len(), 10);
    for f in [V1, V2] {
        assert!(db.verify_prefix(&source).await.is_err());
        let v: Value = serde_json::from_str(f).unwrap();
        for row in v["transactions"].as_array().unwrap() {
            let slot = row["slot"].as_u64().unwrap();
            assert!(slots.remove(&slot));
            let record = row.to_string();
            assert!(db.seed(slot + 1, 1, record.as_bytes()).is_err());
            for _ in 0..2 {
                db.seed(slot, record.len() as u64, record.as_bytes())
                    .unwrap();
            }
        }
    }
    assert!(db.seed_slots(&source).await.unwrap().is_empty());
    db.verify_prefix(&source).await.unwrap();
    let status = db.status().unwrap();
    assert_eq!(status["prefixVerifiedTrees"], 2);
    assert_eq!(status["next"], SLOT);
    assert_eq!(status["seedBlocks"], 10);
    assert_eq!(status["staged"], 8);
    assert_eq!(status["catalog"]["ready"], 0);
}
