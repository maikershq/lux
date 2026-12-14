use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use axum::{Json, Router, extract::State, routing::post};
use base64::Engine as _;
use lux_cli::server::build_router;
use lux_client::{Keypair, LuxClient, LuxConfig};
use lux_wire::types::SYSTEM_PROGRAM_ID;
use serde_json::{Value, json};
use tokio::net::TcpListener;

async fn spawn_upstream_rpc() -> (String, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_cl = calls.clone();
    let leader = Keypair::generate().pubkey();

    let app = Router::new()
        .route(
            "/",
            post(
                move |State(c): State<Arc<AtomicUsize>>, Json(req): Json<Value>| async move {
                    let id = req.get("id").cloned().unwrap_or(json!(1));
                    let method = req["method"].as_str().unwrap_or("");
                    if method == "getMultipleAccounts" {
                        c.fetch_add(1, Ordering::SeqCst);
                    }
                    let result = match method {
                        "getSlot" => json!(77),
                        "getEpochInfo" => json!({
                            "absoluteSlot": 77,
                            "epoch": 0,
                            "slotIndex": 77,
                            "slotsInEpoch": 100
                        }),
                        "getLeaderSchedule" => {
                            json!({ leader.to_string(): (0..100).collect::<Vec<u64>>() })
                        }
                        "getClusterNodes" => json!([{
                            "pubkey": leader.to_string(),
                            "tpuQuic": "127.0.0.1:8009",
                            "rpc": "127.0.0.1:8899",
                            "shredVersion": 99
                        }]),
                        "getMultipleAccounts" => {
                            let keys = req["params"][0].as_array().cloned().unwrap_or_default();
                            let compressed =
                                zstd::bulk::compress(b"daemon-cached-bytes", 3).unwrap();
                            let b64 = base64::engine::general_purpose::STANDARD.encode(compressed);
                            let vals: Vec<Value> = keys
                                .iter()
                                .map(|_| {
                                    json!({
                                        "lamports": 9_000_000u64,
                                        "owner": SYSTEM_PROGRAM_ID.to_string(),
                                        "executable": false,
                                        "rentEpoch": 0,
                                        "space": 19,
                                        "data": [b64, "base64+zstd"]
                                    })
                                })
                                .collect();
                            json!({ "context": { "slot": 77 }, "value": vals })
                        }
                        _ => json!(null),
                    };
                    Json(json!({ "jsonrpc": "2.0", "id": id, "result": result }))
                },
            ),
        )
        .with_state(calls_cl);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), calls)
}

#[tokio::test]
async fn daemon_serves_cached_json_rpc_and_rest_endpoints() {
    let (upstream, upstream_acc_calls) = spawn_upstream_rpc().await;
    let mut cfg = LuxConfig::localnet();
    cfg.rpc_urls = vec![upstream];
    cfg.ws_url = None;
    cfg.enable_gossip = false;

    let client = LuxClient::connect(cfg).await.unwrap();
    let app = build_router(client.clone());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let http = reqwest::Client::new();
    let pk = Keypair::generate().pubkey();

    // 1. JSON-RPC getAccountInfo twice -> second call must hit cache (1 upstream call total).
    for _ in 0..2 {
        let resp: Value = http
            .post(format!("http://{addr}/"))
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "getAccountInfo",
                "params": [pk.to_string(), { "encoding": "base64" }]
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(resp["result"]["context"]["slot"], 77);
        assert_eq!(resp["result"]["value"]["lamports"], 9_000_000);
        let b64 = resp["result"]["value"]["data"][0].as_str().unwrap();
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(b64)
            .unwrap();
        assert_eq!(decoded, b"daemon-cached-bytes");
    }
    assert_eq!(upstream_acc_calls.load(Ordering::SeqCst), 1);

    // 1b. Client requests encoding="base64+zstd" -> served from cache with 0 upstream calls!
    let zstd_resp: Value = http
        .post(format!("http://{addr}/"))
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "getAccountInfo",
            "params": [pk.to_string(), { "encoding": "base64+zstd" }]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(zstd_resp["result"]["value"]["data"][1], "base64+zstd");
    let zstd_raw = base64::engine::general_purpose::STANDARD
        .decode(zstd_resp["result"]["value"]["data"][0].as_str().unwrap())
        .unwrap();
    let plain = zstd::bulk::decompress(&zstd_raw, 1024).unwrap();
    assert_eq!(plain, b"daemon-cached-bytes");
    assert_eq!(upstream_acc_calls.load(Ordering::SeqCst), 1);

    // 2. REST /v1/accounts/{pubkey} -> hits the exact same cache!
    let rest: Value = http
        .get(format!("http://{addr}/v1/accounts/{pk}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rest["slot"], 77);
    assert_eq!(rest["account"]["lamports"], 9_000_000);
    assert_eq!(upstream_acc_calls.load(Ordering::SeqCst), 1);

    // 3. /health and /v1/leaders respond cleanly.
    let health: Value = http
        .get(format!("http://{addr}/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(health["read_metrics"]["cache_hits"].as_u64().unwrap() >= 2);

    let leaders: Value = http
        .get(format!("http://{addr}/v1/leaders?fanout=2"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(leaders["slot"], 77);
    assert_eq!(leaders["leaders"].as_array().unwrap().len(), 1);

    client.shutdown();
}
