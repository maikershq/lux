//! CLI subcommand handlers (`gossip`, `leaders`, `account`, `accounts`, `balance`, `blockhash`, `shreds`, `send`, `transfer`, `bench`).

use std::{
    path::Path,
    time::{Duration, Instant},
};

use base64::Engine as _;
use serde_json::{Value, json};
use solana_light_client::{Commitment, DataSlice, Keypair, Pubkey, ReadOptions, SolanaLightClient};

pub fn load_keypair(path: &Path) -> Result<Keypair, String> {
    let text =
        std::fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()))?;
    let bytes: Vec<u8> =
        serde_json::from_str(&text).map_err(|e| format!("parse keypair json: {e}"))?;
    Keypair::from_bytes(&bytes).map_err(|e| format!("invalid keypair bytes: {e}"))
}

pub async fn cmd_gossip(
    client: &SolanaLightClient,
    wait_secs: u64,
    limit: usize,
) -> Result<(), String> {
    let _ = client
        .wait_for_gossip_peers(1, Duration::from_secs(wait_secs))
        .await;
    tokio::time::sleep(Duration::from_millis(250)).await;
    let peers = client.peers();
    let shown: Vec<_> = peers.iter().take(limit).collect();
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "total_peers": peers.len(),
            "shred_version": client.cluster_table().shred_version(),
            "peers": shown,
        }))
        .unwrap()
    );
    Ok(())
}

pub async fn cmd_leaders(client: &SolanaLightClient, fanout: usize) -> Result<(), String> {
    let (slot, leaders) = client
        .upcoming_leaders(fanout)
        .await
        .map_err(|e| e.to_string())?;
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({ "slot": slot, "leaders": leaders })).unwrap()
    );
    Ok(())
}

pub async fn cmd_account(
    client: &SolanaLightClient,
    pubkey: Pubkey,
    offset: Option<usize>,
    length: Option<usize>,
) -> Result<(), String> {
    let data_slice = match (offset, length) {
        (Some(offset), Some(length)) => Some(DataSlice { offset, length }),
        _ => None,
    };
    let (acc, slot) = client
        .get_account(
            pubkey,
            ReadOptions {
                data_slice,
                ..ReadOptions::default()
            },
        )
        .await
        .map_err(|e| e.to_string())?;
    let val = acc.map(|a| {
        json!({
            "lamports": a.lamports,
            "owner": a.owner.to_string(),
            "executable": a.executable,
            "space": a.space,
            "data_len": a.data.len(),
            "data_base64": base64::engine::general_purpose::STANDARD.encode(&a.data),
        })
    });
    println!(
        "{}",
        serde_json::to_string_pretty(
            &json!({ "slot": slot, "pubkey": pubkey.to_string(), "account": val })
        )
        .unwrap()
    );
    Ok(())
}

pub async fn cmd_accounts(
    client: &SolanaLightClient,
    pubkeys: &[Pubkey],
    offset: Option<usize>,
    length: Option<usize>,
) -> Result<(), String> {
    let data_slice = match (offset, length) {
        (Some(offset), Some(length)) => Some(DataSlice { offset, length }),
        _ => None,
    };
    let (accs, slot) = client
        .get_multiple_accounts(
            pubkeys,
            ReadOptions {
                data_slice,
                ..ReadOptions::default()
            },
        )
        .await
        .map_err(|e| e.to_string())?;
    let items: Vec<_> = pubkeys
        .iter()
        .zip(accs)
        .map(|(pk, a)| {
            json!({
                "pubkey": pk.to_string(),
                "lamports": a.as_ref().map(|x| x.lamports),
                "owner": a.as_ref().map(|x| x.owner.to_string()),
                "space": a.as_ref().map(|x| x.space),
                "data_len": a.as_ref().map(|x| x.data.len()),
            })
        })
        .collect();
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({ "slot": slot, "accounts": items })).unwrap()
    );
    Ok(())
}

pub async fn cmd_balance(client: &SolanaLightClient, pubkey: Pubkey) -> Result<(), String> {
    let (lamports, slot) = client
        .get_balance(pubkey, Commitment::Confirmed)
        .await
        .map_err(|e| e.to_string())?;
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "pubkey": pubkey.to_string(),
            "slot": slot,
            "lamports": lamports,
            "sol": lamports as f64 / 1_000_000_000.0,
        }))
        .unwrap()
    );
    Ok(())
}

pub async fn cmd_blockhash(client: &SolanaLightClient) -> Result<(), String> {
    let (bh, height, slot) = client
        .get_latest_blockhash(Commitment::Confirmed)
        .await
        .map_err(|e| e.to_string())?;
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "slot": slot,
            "blockhash": bh.to_string(),
            "last_valid_block_height": height,
        }))
        .unwrap()
    );
    Ok(())
}

pub async fn cmd_shreds(
    client: &SolanaLightClient,
    slot: u64,
    timeout_secs: u64,
    verify_cert: bool,
) -> Result<(), String> {
    let _ = client
        .wait_for_gossip_peers(1, Duration::from_secs(3))
        .await;
    // On public clusters, briefly wait for a handful of ServeRepair peers for multi-peer striping.
    let repair_peers = client.cluster_table().serve_repair_peers();
    if repair_peers
        .first()
        .is_some_and(|(_, addr)| !addr.ip().is_loopback())
    {
        let _ = client
            .wait_for_gossip_peers(32, Duration::from_secs(2))
            .await;
    }
    let block = client
        .fetch_slot_block(slot, Duration::from_secs(timeout_secs))
        .await
        .map_err(|e| e.to_string())?;
    let tx_count = block.transactions().count();
    let final_cert_meta = block.final_cert.as_ref().map(|c| {
        json!({
            "slot": c.slot,
            "block_id": c.block_id.to_string(),
            "kind": if c.notar_aggregate.is_some() { "slow" } else { "fast" },
        })
    });
    let cert_verification = if verify_cert {
        Some(
            client
                .verify_block_finalization_cert(&block)
                .await
                .map_err(|e| e.to_string())?,
        )
    } else {
        None
    };
    let cert_verified = cert_verification
        .as_ref()
        .and_then(|opt| opt.as_ref())
        .is_some();
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "slot": block.slot,
            "shreds": block.shred_count,
            "entries": block.entries.len(),
            "transactions": tx_count,
            "poh_blockhash": block.blockhash.map(|h| h.to_string()),
            "parent_slot": block.parent_slot,
            "parent_block_id": block.parent_block_id.map(|h| h.to_string()),
            "bank_hash": block.bank_hash.map(|h| h.to_string()),
            "user_agent": block.user_agent,
            "final_cert": final_cert_meta,
            "cert_verified": if verify_cert { Value::Bool(cert_verified) } else { Value::Null },
            "cert_verification": cert_verification.flatten(),
        }))
        .unwrap()
    );
    Ok(())
}

pub async fn cmd_send(
    client: &SolanaLightClient,
    tx_base64: &str,
    confirm: bool,
    timeout_secs: u64,
) -> Result<(), String> {
    let raw = base64::engine::general_purpose::STANDARD
        .decode(tx_base64.trim())
        .map_err(|e| format!("invalid base64 tx: {e}"))?;
    let report = if confirm {
        client
            .send_and_confirm(&raw, Duration::from_secs(timeout_secs))
            .await
    } else {
        client.send_transaction(&raw).await
    }
    .map_err(|e| e.to_string())?;
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
    Ok(())
}

pub async fn cmd_transfer(
    client: &SolanaLightClient,
    keypair_path: &Path,
    to: Pubkey,
    lamports: u64,
    use_v1: bool,
    v1_config: solana_light_client::TxV1Config,
    timeout_secs: u64,
) -> Result<(), String> {
    let payer = load_keypair(keypair_path)?;
    let report = if use_v1 {
        client
            .transfer_sol_v1(
                &payer,
                to,
                lamports,
                v1_config,
                Duration::from_secs(timeout_secs),
            )
            .await
    } else {
        client
            .transfer_sol(&payer, to, lamports, Duration::from_secs(timeout_secs))
            .await
    }
    .map_err(|e| e.to_string())?;
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
    Ok(())
}

pub async fn cmd_bench(
    client: &SolanaLightClient,
    pubkeys: &[Pubkey],
    iterations: usize,
) -> Result<(), String> {
    if pubkeys.is_empty() {
        return Err("provide at least one --account pubkey for bench".into());
    }
    let before = client.read_engine().metrics();

    // Cold concurrent fanout (tests micro-batch coalescing).
    let cold_start = Instant::now();
    let mut handles = Vec::with_capacity(pubkeys.len());
    for &pk in pubkeys {
        let c = client.clone();
        handles.push(tokio::spawn(async move {
            c.get_account(pk, ReadOptions::default()).await
        }));
    }
    for h in handles {
        h.await
            .map_err(|e| e.to_string())?
            .map_err(|e| e.to_string())?;
    }
    let cold_ms = cold_start.elapsed().as_secs_f64() * 1000.0;
    let after_cold = client.read_engine().metrics();

    // Warm cache reads (sub-millisecond local latency).
    let mut warm_lat_us = Vec::with_capacity(iterations);
    for i in 0..iterations {
        let pk = pubkeys[i % pubkeys.len()];
        let t0 = Instant::now();
        client
            .get_account(pk, ReadOptions::default())
            .await
            .map_err(|e| e.to_string())?;
        warm_lat_us.push(t0.elapsed().as_micros() as u64);
    }
    warm_lat_us.sort_unstable();
    let p50_us = warm_lat_us[warm_lat_us.len() / 2];
    let p99_us = warm_lat_us[(warm_lat_us.len() * 99) / 100];
    let after_warm = client.read_engine().metrics();

    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "accounts": pubkeys.len(),
            "cold_concurrent_ms": (cold_ms * 100.0).round() / 100.0,
            "cold_rpc_calls": after_cold.rpc_calls.saturating_sub(before.rpc_calls),
            "warm_iterations": iterations,
            "warm_rpc_calls": after_warm.rpc_calls.saturating_sub(after_cold.rpc_calls),
            "warm_p50_us": p50_us,
            "warm_p99_us": p99_us,
            "read_metrics": after_warm,
        }))
        .unwrap()
    );
    Ok(())
}
