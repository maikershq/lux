use std::time::Duration;

use axum::{Json, Router, routing::post};
use base64::Engine as _;
use serde_json::{Value, json};
use solana_light_client::{
    ClusterPreset, Commitment, Keypair, LightClientConfig, ReadOptions, SolanaLightClient,
};
use solana_light_wire::types::{Hash, SYSTEM_PROGRAM_ID};
use tokio::net::TcpListener;

async fn spawn_simple_rpc() -> String {
    let leader = Keypair::generate().pubkey();
    let bh = Hash::new([0x77; 32]);
    let app = Router::new().route(
        "/",
        post(move |Json(req): Json<Value>| async move {
            let id = req.get("id").cloned().unwrap_or(json!(1));
            let method = req["method"].as_str().unwrap_or("");
            let result = match method {
                "getSlot" => json!(42),
                "getEpochInfo" => json!({
                    "absoluteSlot": 42,
                    "epoch": 0,
                    "slotIndex": 42,
                    "slotsInEpoch": 100
                }),
                "getLeaderSchedule" => {
                    json!({ leader.to_string(): (0..100).collect::<Vec<u64>>() })
                }
                "getClusterNodes" => json!([{
                    "pubkey": leader.to_string(),
                    "gossip": "127.0.0.1:8001",
                    "tpuQuic": "127.0.0.1:8009",
                    "rpc": "127.0.0.1:8899",
                    "shredVersion": 1234,
                    "version": "3.0.15"
                }]),
                "getLatestBlockhash" => json!({
                    "context": { "slot": 42 },
                    "value": { "blockhash": bh.to_string(), "lastValidBlockHeight": 100 }
                }),
                "getMultipleAccounts" => {
                    let keys = req["params"][0].as_array().cloned().unwrap_or_default();
                    let payload = zstd::bulk::compress(b"facade-ok", 3).unwrap();
                    let b64 = base64::engine::general_purpose::STANDARD.encode(payload);
                    let vals: Vec<Value> = keys
                        .iter()
                        .map(|_| {
                            json!({
                                "lamports": 5_000_000u64,
                                "owner": SYSTEM_PROGRAM_ID.to_string(),
                                "executable": false,
                                "rentEpoch": 0,
                                "space": 9,
                                "data": [b64, "base64+zstd"]
                            })
                        })
                        .collect();
                    json!({ "context": { "slot": 42 }, "value": vals })
                }
                _ => json!(null),
            };
            Json(json!({ "jsonrpc": "2.0", "id": id, "result": result }))
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

#[test]
fn cluster_presets_configure_expected_defaults() {
    let m = LightClientConfig::from_preset(ClusterPreset::Mainnet);
    assert!(!m.rpc_urls.is_empty());
    assert!(!m.gossip_entrypoints.is_empty());
    let l = LightClientConfig::from_preset(ClusterPreset::Localnet);
    assert_eq!(l.rpc_urls[0], "http://127.0.0.1:8899");
}

#[tokio::test]
async fn unified_client_reads_caches_and_resolves_leaders_without_gossip() {
    let rpc = spawn_simple_rpc().await;
    let mut cfg = LightClientConfig::localnet();
    cfg.rpc_urls = vec![rpc];
    cfg.ws_url = None;
    cfg.enable_gossip = false;

    let client = SolanaLightClient::connect(cfg).await.unwrap();
    let pk = Keypair::generate().pubkey();

    let (acc, slot) = client
        .get_account(pk, ReadOptions::default())
        .await
        .unwrap();
    assert_eq!(slot, 42);
    assert_eq!(acc.unwrap().data, b"facade-ok");

    let (bal, _) = client.get_balance(pk, Commitment::Confirmed).await.unwrap();
    assert_eq!(bal, 5_000_000);

    let (lslot, leaders) = client.upcoming_leaders(2).await.unwrap();
    assert_eq!(lslot, 42);
    assert_eq!(leaders.len(), 1);
    assert!(leaders[0].tpu_quic.is_some());

    let health = client.health_snapshot();
    assert_eq!(health.peers, 1);
    assert!(!health.p2p_pool);
    assert_eq!(health.quorum, 1);
    assert!(health.read_metrics.rpc_calls >= 1);

    client.shutdown();
    tokio::time::sleep(Duration::from_millis(10)).await;
}

#[test]
fn p2p_pool_clears_hardcoded_rpc_and_ws_presets() {
    let mut cfg = LightClientConfig::from_preset(ClusterPreset::Mainnet);
    assert!(!cfg.rpc_urls.is_empty());
    assert!(cfg.ws_url.is_some());

    cfg.enable_p2p_pool();
    assert!(cfg.p2p_pool);
    assert!(cfg.enable_gossip);
    assert!(cfg.discover_gossip_rpcs);
    assert!(cfg.rpc_urls.is_empty());
    assert!(cfg.ws_url.is_none());
}
