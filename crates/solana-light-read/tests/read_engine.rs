use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{Json, Router, extract::State, routing::post};
use base64::Engine as _;
use serde_json::{Value, json};
use solana_light_read::{
    Commitment, DataSlice, ReadOptions,
    engine::{ReadConfig, ReadEngine},
};
use solana_light_wire::types::{Keypair, SYSTEM_PROGRAM_ID};
use tokio::net::TcpListener;

#[derive(Clone)]
struct MockRpcState {
    calls: Arc<AtomicUsize>,
    delay: Duration,
    slot: u64,
    fail: bool,
}

async fn spawn_mock_rpc(delay: Duration, slot: u64, fail: bool) -> (String, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let state = MockRpcState {
        calls: calls.clone(),
        delay,
        slot,
        fail,
    };
    let app = Router::new().route("/", post(handle_rpc)).with_state(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), calls)
}

async fn handle_rpc(State(st): State<MockRpcState>, Json(req): Json<Value>) -> Json<Value> {
    st.calls.fetch_add(1, Ordering::SeqCst);
    if !st.delay.is_zero() {
        tokio::time::sleep(st.delay).await;
    }
    let id = req.get("id").cloned().unwrap_or(json!(1));
    if st.fail {
        return Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32005, "message": "node unhealthy" }
        }));
    }
    let method = req.get("method").and_then(Value::as_str).unwrap_or("");
    match method {
        "getMultipleAccounts" => {
            let keys = req["params"][0].as_array().cloned().unwrap_or_default();
            let cfg = &req["params"][1];
            let encoding = cfg
                .get("encoding")
                .and_then(Value::as_str)
                .unwrap_or("base64");
            let slice_offset = cfg
                .get("dataSlice")
                .and_then(|s| s.get("offset"))
                .and_then(Value::as_u64)
                .unwrap_or(0) as usize;
            let slice_len = cfg
                .get("dataSlice")
                .and_then(|s| s.get("length"))
                .and_then(Value::as_u64)
                .map(|v| v as usize);

            let raw_payload = b"hello-solana-light-compressed-payload";
            let sliced = match slice_len {
                Some(len) => {
                    &raw_payload[slice_offset.min(raw_payload.len())
                        ..(slice_offset + len).min(raw_payload.len())]
                }
                None => raw_payload,
            };
            let encoded = if encoding == "base64+zstd" {
                let compressed = zstd::bulk::compress(sliced, 3).unwrap();
                base64::engine::general_purpose::STANDARD.encode(compressed)
            } else {
                base64::engine::general_purpose::STANDARD.encode(sliced)
            };

            let values: Vec<Value> = keys
                .iter()
                .enumerate()
                .map(|(idx, _)| {
                    json!({
                        "lamports": 1_000_000u64 + idx as u64,
                        "owner": SYSTEM_PROGRAM_ID.to_string(),
                        "executable": false,
                        "rentEpoch": 0,
                        "space": raw_payload.len(),
                        "data": [encoded, encoding],
                    })
                })
                .collect();
            Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "context": { "slot": st.slot },
                    "value": values,
                }
            }))
        }
        "getSlot" => Json(json!({ "jsonrpc": "2.0", "id": id, "result": st.slot })),
        _ => Json(json!({ "jsonrpc": "2.0", "id": id, "result": null })),
    }
}

#[tokio::test]
async fn coalesces_concurrent_reads_decodes_zstd_and_caches_hits() {
    let (url, calls) = spawn_mock_rpc(Duration::ZERO, 100, false).await;
    let engine = ReadEngine::new(ReadConfig {
        rpc_urls: vec![url],
        coalesce_window: Duration::from_millis(15),
        cache_ttl: Duration::from_secs(10),
        ..ReadConfig::default()
    })
    .unwrap();

    let keys: Vec<_> = (0..12).map(|_| Keypair::generate().pubkey()).collect();

    // Fire 12 concurrent single-account reads -> MUST coalesce into 1 getMultipleAccounts RPC call!
    let mut handles = Vec::new();
    for &k in &keys {
        let eng = engine.clone();
        handles.push(tokio::spawn(async move {
            eng.get_account(k, ReadOptions::default()).await.unwrap()
        }));
    }
    for h in handles {
        let (acc, slot) = h.await.unwrap();
        assert_eq!(slot, 100);
        let acc = acc.expect("account present");
        assert_eq!(acc.data, b"hello-solana-light-compressed-payload");
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "12 concurrent reads must coalesce to 1 RPC call"
    );

    // Second read of all 12 keys -> 100% cache hit (0 additional RPC calls!).
    for &k in &keys {
        let (acc, slot) = engine.get_account(k, ReadOptions::default()).await.unwrap();
        assert_eq!(slot, 100);
        assert!(acc.is_some());
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "cached reads must trigger 0 RPC calls"
    );

    // Sliced read fetches exact byte slice!
    let slice_opts = ReadOptions {
        commitment: Commitment::Confirmed,
        data_slice: Some(DataSlice {
            offset: 6,
            length: 6,
        }),
        ..ReadOptions::default()
    };
    let (acc, _) = engine.get_account(keys[0], slice_opts).await.unwrap();
    assert_eq!(acc.unwrap().data, b"solana");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn hedged_router_routes_around_failed_and_slow_endpoints() {
    let (bad_url, _) = spawn_mock_rpc(Duration::ZERO, 50, true).await;
    let (slow_url, _) = spawn_mock_rpc(Duration::from_millis(250), 99, false).await;
    let (fast_url, fast_calls) = spawn_mock_rpc(Duration::ZERO, 200, false).await;

    let engine = ReadEngine::new(ReadConfig {
        rpc_urls: vec![bad_url, slow_url, fast_url],
        hedge_after: Duration::from_millis(25),
        coalesce_window: Duration::from_millis(2),
        ..ReadConfig::default()
    })
    .unwrap();

    let key = Keypair::generate().pubkey();
    let (acc, slot) = engine
        .get_account(key, ReadOptions::default())
        .await
        .unwrap();
    assert!(acc.is_some());
    assert!(slot >= 99);
    assert!(fast_calls.load(Ordering::SeqCst) >= 1);
}
