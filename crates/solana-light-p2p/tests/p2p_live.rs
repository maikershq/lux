//! Live wire-interoperability test against a running `solana-test-validator` (Agave 3.0.15).
//! Run with: `SOLANA_GOSSIP_ADDR=127.0.0.1:<port> cargo test -p solana-light-p2p --test p2p_live -- --ignored --nocapture`

use std::{net::SocketAddr, time::Duration};

use solana_light_p2p::{
    gossip::{GossipConfig, GossipSpy},
    repair::RepairClient,
};
use solana_light_wire::gossip::SocketKind;

#[tokio::test]
#[ignore = "requires a running solana-test-validator; set SOLANA_GOSSIP_ADDR and optional SOLANA_TEST_SLOT"]
async fn live_agave_gossip_and_serve_repair_shred_decode() {
    let gossip_addr: SocketAddr = std::env::var("SOLANA_GOSSIP_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:8001".into())
        .parse()
        .expect("valid SOLANA_GOSSIP_ADDR");

    let spy = GossipSpy::spawn(GossipConfig {
        entrypoints: vec![gossip_addr],
        pull_interval: Duration::from_millis(100),
        ..GossipConfig::default()
    })
    .await
    .expect("spawn gossip spy");

    let count = spy
        .wait_for_peers(1, Duration::from_secs(10))
        .await
        .expect("discover live validator over UDP gossip");
    assert!(count >= 1);

    let peers = spy.table().summaries();
    let validator = &peers[0];
    println!(
        "LIVE GOSSIP PEER: pubkey={} ver={} shred_ver={} tpu_quic={:?} rpc={:?} repair={:?}",
        validator.pubkey,
        validator.version,
        validator.shred_version,
        validator.tpu_quic,
        validator.rpc,
        validator.serve_repair
    );
    assert!(validator.tpu_quic.is_some(), "expected tpu_quic socket");
    assert!(validator.rpc.is_some(), "expected rpc socket");

    let ci = spy.table().get(&validator.pubkey).unwrap();
    let repair_addr = ci
        .socket(SocketKind::ServeRepair)
        .expect("validator should advertise serve_repair");

    let target_slot: u64 = std::env::var("SOLANA_TEST_SLOT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(2);

    let repair = RepairClient::bind_ephemeral().await.unwrap();
    let block = repair
        .fetch_slot_block(
            validator.pubkey,
            repair_addr,
            target_slot,
            Duration::from_secs(8),
        )
        .await
        .expect("fetch and decode real Agave Merkle shreds via UDP serve_repair");

    println!(
        "LIVE REPAIR BLOCK: slot={} shreds={} entries={} blockhash={:?}",
        block.slot,
        block.shred_count,
        block.entries.len(),
        block.blockhash
    );
    assert_eq!(block.slot, target_slot);
    assert!(!block.entries.is_empty());
    assert!(block.blockhash.is_some());

    spy.shutdown();
}
