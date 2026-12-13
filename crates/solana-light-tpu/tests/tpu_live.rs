//! Live end-to-end direct TPU QUIC transaction write test against `solana-test-validator` (Agave 3.0.15).
//! Proves a signed SystemProgram transfer lands on-chain purely via mTLS QUIC (RPC fallback disabled!).

use std::{net::SocketAddr, time::Duration};

use serde_json::json;
use solana_light_p2p::gossip::{GossipConfig, GossipSpy};
use solana_light_read::{
    Commitment,
    engine::{ReadConfig, ReadEngine},
};
use solana_light_tpu::writer::{LeaderWriter, TpuConfig};
use solana_light_wire::{tx::build_system_transfer, types::Keypair};

#[tokio::test]
#[ignore = "requires a running solana-test-validator; set SOLANA_RPC_URL and SOLANA_GOSSIP_ADDR"]
async fn live_direct_quic_tpu_transfer_without_rpc_send() {
    let rpc_url =
        std::env::var("SOLANA_RPC_URL").unwrap_or_else(|_| "http://127.0.0.1:18899".into());
    let gossip_addr: SocketAddr = std::env::var("SOLANA_GOSSIP_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:18001".into())
        .parse()
        .expect("valid SOLANA_GOSSIP_ADDR");

    let spy = GossipSpy::spawn(GossipConfig {
        entrypoints: vec![gossip_addr],
        pull_interval: Duration::from_millis(100),
        ..GossipConfig::default()
    })
    .await
    .unwrap();
    spy.wait_for_peers(1, Duration::from_secs(8)).await.unwrap();

    let read = ReadEngine::new(ReadConfig {
        rpc_urls: vec![rpc_url],
        ..ReadConfig::default()
    })
    .unwrap();

    // Fund an ephemeral payer via faucet airdrop on localnet.
    let payer = Keypair::generate();
    let recipient = Keypair::generate().pubkey();
    let _airdrop = read
        .raw_json_rpc(
            "requestAirdrop",
            json!([payer.pubkey().to_string(), 2_000_000_000u64]),
        )
        .await
        .expect("airdrop request");

    // Wait until payer receives airdrop balance.
    for _ in 0..40 {
        let (bal, _) = read
            .get_balance(payer.pubkey(), Commitment::Confirmed)
            .await
            .unwrap();
        if bal >= 1_000_000_000 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    let writer = LeaderWriter::new(
        read.clone(),
        spy.table().clone(),
        TpuConfig {
            rpc_fallback: false, // STRICT: NO RPC sendTransaction fallback!
            fanout_leaders: 4,
            ..TpuConfig::default()
        },
    )
    .unwrap();
    writer.refresh_schedule().await.unwrap();

    let (blockhash, _, _) = read
        .get_latest_blockhash(Commitment::Confirmed)
        .await
        .unwrap();
    let transfer_lamports = 1_000_000u64;
    let raw_tx = build_system_transfer(&payer, &recipient, transfer_lamports, blockhash);

    let report = writer
        .send_and_confirm(&raw_tx, Duration::from_secs(12))
        .await
        .expect("direct QUIC TPU tx must land and confirm");
    println!(
        "LIVE DIRECT QUIC TPU LANDED: sig={} quic_targets={} used_rpc_fallback={}",
        report.signature,
        report.quic_delivered.len(),
        report.used_rpc_fallback
    );
    assert!(!report.quic_delivered.is_empty());
    assert!(!report.used_rpc_fallback);

    let (recipient_bal, _) = read
        .get_balance(recipient, Commitment::Confirmed)
        .await
        .unwrap();
    assert_eq!(recipient_bal, transfer_lamports);

    spy.shutdown();
}
