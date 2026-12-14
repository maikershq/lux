use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{Json, Router, extract::State, routing::post};
use base64::Engine as _;
use lux_read::{
    Commitment, DataSlice, ReadOptions,
    engine::{ReadConfig, ReadEngine},
};
use lux_wire::types::{Keypair, SYSTEM_PROGRAM_ID};
use serde_json::{Value, json};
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

            let raw_payload = b"hello-lux-compressed-payload";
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
        assert_eq!(acc.data, b"hello-lux-compressed-payload");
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

    // Sliced read on cached full account is satisfied locally with 0 additional RPC calls!
    let slice_opts = ReadOptions {
        commitment: Commitment::Confirmed,
        data_slice: Some(DataSlice {
            offset: 6,
            length: 3,
        }),
        ..ReadOptions::default()
    };
    let (acc, _) = engine.get_account(keys[0], slice_opts).await.unwrap();
    assert_eq!(acc.unwrap().data, b"lux");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "local slice from cached full account must trigger 0 RPC calls"
    );

    // Sliced read on an uncached key fetches exact byte slice over RPC.
    let fresh_key = Keypair::generate().pubkey();
    let (acc, _) = engine.get_account(fresh_key, slice_opts).await.unwrap();
    assert_eq!(acc.unwrap().data, b"lux");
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

async fn spawn_custom_lamports_rpc(slot: u64, lamports: u64) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let mut buf = vec![0u8; 65536];
                let Ok(n) = stream.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                let raw = String::from_utf8_lossy(&buf[..n]);
                let Some((_, body)) = raw.split_once("\r\n\r\n") else {
                    return;
                };
                let Ok(req): Result<Value, _> = serde_json::from_str(body) else {
                    return;
                };
                let id = req.get("id").cloned().unwrap_or(json!(1));
                let keys = req
                    .pointer("/params/0")
                    .and_then(Value::as_array)
                    .map(|a| a.len())
                    .unwrap_or(1);
                let items: Vec<Value> = (0..keys)
                    .map(|_| {
                        json!({
                            "lamports": lamports,
                            "owner": "11111111111111111111111111111111",
                            "executable": false,
                            "rentEpoch": 0,
                            "space": 0,
                            "data": ["", "base64"]
                        })
                    })
                    .collect();
                let resp = json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": { "context": { "slot": slot }, "value": items }
                });
                let resp_str = resp.to_string();
                let http = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    resp_str.len(),
                    resp_str
                );
                let _ = stream.write_all(http.as_bytes()).await;
            });
        }
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn probe_rpc_candidates_filters_stale_and_restricted_peers() {
    use lux_read::discovery::{ProbeConfig, probe_rpc_candidates};

    let (fast_fresh, _) = spawn_mock_rpc(Duration::ZERO, 500, false).await;
    let (slow_fresh, _) = spawn_mock_rpc(Duration::from_millis(40), 498, false).await;
    let (stale, _) = spawn_mock_rpc(Duration::ZERO, 400, false).await;
    let (restricted, _) = spawn_mock_rpc(Duration::ZERO, 500, true).await;

    let verified = probe_rpc_candidates(
        &[
            stale.clone(),
            restricted.clone(),
            slow_fresh.clone(),
            fast_fresh.clone(),
        ],
        &ProbeConfig {
            probe_timeout: Duration::from_secs(2),
            max_concurrent: 8,
            max_slot_lag: 32,
        },
    )
    .await;

    let urls: Vec<String> = verified.iter().map(|v| v.url.clone()).collect();
    assert_eq!(urls, vec![fast_fresh, slow_fresh]);
    assert!(verified[0].latency_ms <= verified[1].latency_ms);
}

#[tokio::test]
async fn quorum_read_defeats_spoofed_peer_and_rejects_mismatch() {
    use lux_read::ReadError;

    let honest_a = spawn_custom_lamports_rpc(500, 1_500_000).await;
    let honest_b = spawn_custom_lamports_rpc(502, 1_500_000).await;
    let liar = spawn_custom_lamports_rpc(502, 999_999_999).await;

    // 2 honest + 1 lying peer -> quorum 2 succeeds with honest value and highest agreeing slot.
    let engine = ReadEngine::new(ReadConfig {
        rpc_urls: vec![liar.clone(), honest_a.clone(), honest_b],
        quorum: 2,
        coalesce_window: Duration::from_millis(1),
        ..ReadConfig::default()
    })
    .unwrap();
    let key = Keypair::generate().pubkey();
    let (acc, slot) = engine
        .get_account(key, ReadOptions::default())
        .await
        .unwrap();
    assert_eq!(acc.unwrap().lamports, 1_500_000);
    assert_eq!(slot, 502);
    // PARP equivocation slashing: lying peer at the same slot must be quarantined!
    assert_eq!(engine.metrics().equivocations_slashed, 1);
    let liar_ep = engine
        .endpoints()
        .into_iter()
        .find(|e| e.url == liar)
        .expect("liar endpoint snapshot");
    assert!(!liar_ep.healthy);

    // 1 honest + 1 lying peer -> quorum 2 must reject with QuorumMismatch!
    let split = ReadEngine::new(ReadConfig {
        rpc_urls: vec![honest_a, liar],
        quorum: 2,
        coalesce_window: Duration::from_millis(1),
        ..ReadConfig::default()
    })
    .unwrap();
    let err = split
        .get_account(key, ReadOptions::default())
        .await
        .unwrap_err();
    assert!(matches!(err, ReadError::QuorumMismatch { required: 2, .. }));
}

#[test]
fn sieve_cache_retains_hot_keys_enforces_byte_cap_and_ws_invalidates_slices() {
    use lux_read::{
        AccountData,
        cache::{AccountCache, CacheKey, ReadMetrics},
    };

    let metrics = Arc::new(ReadMetrics::default());
    // 64 entries max, 64 KiB byte cap.
    let cache = AccountCache::with_max_bytes(64, 64 * 1024, Duration::from_secs(30), metrics);

    let hot = Keypair::generate().pubkey();
    let hot_key = CacheKey {
        pubkey: hot,
        slice: None,
        commitment: Commitment::Confirmed,
    };
    let mk_acc = |len: usize, lamports: u64| AccountData {
        lamports,
        owner: SYSTEM_PROGRAM_ID,
        executable: false,
        rent_epoch: 0,
        space: len as u64,
        data: vec![0xAB; len],
    };

    cache.upsert(hot_key, Some(mk_acc(256, 42)), 10);
    // Touch hot key so SIEVE marks visited = true.
    assert_eq!(cache.get(&hot_key, None).unwrap().0.unwrap().lamports, 42);

    // Flood 96 one-hit cold entries (1 KiB each > 64 KiB cap) -> SIEVE must retain `hot` and obey byte cap!
    for i in 0..96u64 {
        let cold = Keypair::generate().pubkey();
        let ck = CacheKey {
            pubkey: cold,
            slice: None,
            commitment: Commitment::Confirmed,
        };
        cache.upsert(ck, Some(mk_acc(1024, i)), 10);
        // Re-touch hot periodically like a real mint/config account.
        if i % 20 == 0 {
            let _ = cache.get(&hot_key, None);
        }
    }
    assert!(cache.bytes_used() <= 64 * 1024);
    assert_eq!(cache.get(&hot_key, None).unwrap().0.unwrap().lamports, 42);

    // WS account update must invalidate sliced views in O(1) while updating full account.
    let slice_key = CacheKey {
        pubkey: hot,
        slice: Some(DataSlice {
            offset: 0,
            length: 4,
        }),
        commitment: Commitment::Confirmed,
    };
    cache.upsert(slice_key, Some(mk_acc(4, 42)), 10);
    cache.upsert_from_ws(hot, Commitment::Confirmed, Some(mk_acc(256, 99)), 11);
    let (sliced_after_ws, slot) = cache.get(&slice_key, None).unwrap();
    assert_eq!(slot, 11);
    assert_eq!(sliced_after_ws.unwrap().lamports, 99);
}
