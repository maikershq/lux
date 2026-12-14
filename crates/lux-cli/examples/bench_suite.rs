//! Reproducible `--release` microbenchmark suite for `lux` Phases 1-3 hot paths.
//!
//! Run with: `cargo run --release -p lux-cli --example bench_suite`

use std::{
    hint::black_box,
    sync::Arc,
    time::{Duration, Instant},
};

use blst::min_pk::{AggregateSignature, SecretKey};
use lux_cli::{
    json_parsed::{SPL_TOKEN_PROGRAM_ID, SYSTEM_PROGRAM_ID, try_parse_local},
    json_parsed_ext::ADDRESS_LOOKUP_TABLE_PROGRAM_ID,
    rpc_proxy::account_to_rpc_json_encoded,
};
use lux_client::{AccountData, Commitment, DataSlice, LuxClient, LuxConfig, Pubkey};
use lux_read::cache::{AccountCache, CacheKey, ReadMetrics};
use lux_wire::{
    block_component::{BlockFinalizationCert, VotesAggregate},
    bls::{
        ALPENGLOW_BLS_DST, BlsValidatorEntry, EpochBlsKeyset, FinalityCertVerifier,
        encode_base2_bitmap, verify_block_finalization_cert, vote_payload_finalize,
        vote_payload_notar,
    },
    codec::WireWriter,
    gossip::{ContactInfo, CrdsData, CrdsValue, Version},
    shred::{FecSetAssembler, ParsedShred, build_test_fec_set},
    tx::{decode_versioned_tx, extract_first_signature},
    types::{Hash, Keypair},
};
use reed_solomon_erasure::galois_8::ReedSolomon;

fn bench_ns<F: FnMut()>(warmup: usize, iters: usize, mut f: F) -> f64 {
    for _ in 0..warmup {
        f();
    }
    let start = Instant::now();
    for _ in 0..iters {
        f();
    }
    start.elapsed().as_nanos() as f64 / iters as f64
}

fn build_large_tx_v1(payload_len: usize) -> Vec<u8> {
    let k0 = Keypair::generate().pubkey();
    let k1 = Keypair::generate().pubkey();
    let bh = Hash::new([0x99; 32]);
    let mut w = WireWriter::with_capacity(payload_len + 256);
    w.write_u8(0x81);
    w.write_u8(1);
    w.write_u8(0);
    w.write_u8(1);
    w.write_u32(0b00111);
    w.write_hash(&bh);
    w.write_u8(1);
    w.write_u8(2);
    w.write_pubkey(&k0);
    w.write_pubkey(&k1);
    w.write_u64(5_000);
    w.write_u32(200_000);
    w.write_u8(1);
    w.write_u8(1);
    w.write_u16(payload_len as u16);
    w.write_u8(0);
    w.write_bytes(&vec![0x5a; payload_len]);
    w.write_bytes(&[0xab; 64]);
    w.into_bytes()
}

fn bench_tx_v1() {
    let raw = build_large_tx_v1(7_900);
    let fast_ns = bench_ns(1_000, 100_000, || {
        black_box(extract_first_signature(black_box(&raw)).unwrap());
    });
    let full_ns = bench_ns(500, 20_000, || {
        black_box(decode_versioned_tx(black_box(&raw)).unwrap());
    });
    println!(
        "tx_v1_sig_extract ({} B) | extract_first_signature: {:.1} ns | decode_versioned_tx: {:.1} ns | speedup: {:.1}x",
        raw.len(),
        fast_ns,
        full_ns,
        full_ns / fast_ns
    );
}

fn bench_crds_ed25519() {
    for batch_n in [32usize, 64] {
        let vals: Vec<CrdsValue> = (0..batch_n)
            .map(|i| {
                let kp = Keypair::generate();
                let ci = ContactInfo::new(
                    kp.pubkey(),
                    1_700_000_000_000 + i as u64,
                    50093,
                    Version::new(4, 5, 0),
                );
                CrdsValue::new_signed(CrdsData::ContactInfo(ci), &kp)
            })
            .collect();
        let seq_us = bench_ns(5, 80, || {
            for v in &vals {
                assert!(black_box(v.verify()));
            }
        }) / 1_000.0;
        let batch_us = bench_ns(5, 80, || {
            let ok = CrdsValue::verify_batch(black_box(&vals));
            assert!(ok.into_iter().all(|b| b));
        }) / 1_000.0;
        println!(
            "gossip_crds_ed25519 (n={batch_n}) | sequential: {:.1} us | verify_batch: {:.1} us | speedup: {:.2}x",
            seq_us,
            batch_us,
            seq_us / batch_us
        );
    }
}

fn bench_shred_fec() {
    let payload = vec![0x3c; 28_000];
    let raw_shreds = build_test_fec_set(481_200_000, 0, &payload, 32, 32);
    let parsed: Vec<ParsedShred> = raw_shreds
        .iter()
        .map(|s| ParsedShred::parse(s).unwrap())
        .collect();
    // Keep 16 data shreds + 16 coding shreds (50% erasure loss).
    let subset: Vec<ParsedShred> = parsed
        .iter()
        .take(16)
        .chain(parsed.iter().skip(32).take(16))
        .cloned()
        .collect();

    let rs_new_us = bench_ns(10, 500, || {
        black_box(ReedSolomon::new(32, 32).unwrap());
    }) / 1_000.0;

    let mut asm = FecSetAssembler::new();
    for s in &subset {
        asm.insert(s.clone()).unwrap();
    }
    let recover_us = bench_ns(20, 500, || {
        let rec = asm.try_recover().unwrap().unwrap();
        black_box(rec.len());
    }) / 1_000.0;
    let throughput_mb_s = (32.0 * 987.0) / (recover_us * 1e-6) / (1024.0 * 1024.0);
    println!(
        "shred_fec_32x32 (50% loss) | ReedSolomon::new (saved): {:.1} us | cached simd-accel recover: {:.1} us ({:.1} MiB/s)",
        rs_new_us, recover_us, throughput_mb_s
    );
}

fn bench_alpenglow_bls() {
    let n_vals = 500usize;
    let n_signers = 410usize; // 82% stake (mirrors live Mainnet Fast Finalization)
    let mut sks = Vec::with_capacity(n_vals);
    let mut entries = Vec::with_capacity(n_vals);
    for rank in 0..n_vals {
        let mut ikm = [0u8; 32];
        ikm[..8].copy_from_slice(&(rank as u64 + 1).to_le_bytes());
        let sk = SecretKey::key_gen(&ikm, &[]).unwrap();
        let pk = sk.sk_to_pk();
        entries.push(BlsValidatorEntry {
            rank,
            stake: 1_000_000,
            bls_pubkey_compressed: pk.compress(),
        });
        sks.push(sk);
    }
    let total_stake = n_vals as u64 * 1_000_000;
    let slot = 481_200_123u64;
    let block_id = Hash::new([0x77; 32]);
    let shred_ver = 50093u16;

    let notar_msg = vote_payload_notar(slot, block_id, shred_ver);
    let fin_msg = vote_payload_finalize(slot, shred_ver);
    let sign_ranks: Vec<usize> = (0..n_signers).collect();
    let bitmap = encode_base2_bitmap(&sign_ranks, n_vals);

    let sign_agg = |msg: &[u8]| {
        let sigs: Vec<_> = sign_ranks
            .iter()
            .map(|&r| sks[r].sign(msg, ALPENGLOW_BLS_DST, &[]))
            .collect();
        let refs: Vec<_> = sigs.iter().collect();
        AggregateSignature::aggregate(&refs, true)
            .unwrap()
            .to_signature()
            .compress()
    };
    let notar_agg = VotesAggregate {
        signature_compressed: sign_agg(&notar_msg),
        bitmap: bitmap.clone(),
    };
    let fast_cert = BlockFinalizationCert {
        slot,
        block_id,
        notar_aggregate: None,
        final_aggregate: notar_agg.clone(),
    };
    let slow_cert = BlockFinalizationCert {
        slot,
        block_id,
        notar_aggregate: Some(notar_agg),
        final_aggregate: VotesAggregate {
            signature_compressed: sign_agg(&fin_msg),
            bitmap,
        },
    };

    let keyset = EpochBlsKeyset::new(100, total_stake, &entries).unwrap();
    let naive_fast_ms = bench_ns(2, 10, || {
        black_box(
            verify_block_finalization_cert(&fast_cert, shred_ver, total_stake, &entries).unwrap(),
        );
    }) / 1_000_000.0;
    let cached_fast_ms = bench_ns(5, 50, || {
        black_box(keyset.verify_cert(&fast_cert, shred_ver).unwrap());
    }) / 1_000_000.0;
    let cached_slow_ms = bench_ns(5, 50, || {
        black_box(keyset.verify_cert(&slow_cert, shred_ver).unwrap());
    }) / 1_000_000.0;
    println!(
        "alpenglow_bls (500 vals, 410 signers) | naive Fast: {:.2} ms | EpochBlsKeyset Fast (sub): {:.2} ms ({:.1}x) | EpochBlsKeyset Slow (shared pairing): {:.2} ms",
        naive_fast_ms,
        cached_fast_ms,
        naive_fast_ms / cached_fast_ms,
        cached_slow_ms
    );
}

fn make_account(owner: Pubkey, lamports: u64, data: Vec<u8>) -> AccountData {
    let space = data.len() as u64;
    AccountData {
        lamports,
        owner,
        executable: false,
        rent_epoch: 0,
        space,
        data,
    }
}

fn cache_key(pubkey: Pubkey, slice: Option<DataSlice>) -> CacheKey {
    CacheKey {
        pubkey,
        slice,
        commitment: Commitment::Confirmed,
    }
}

fn bench_sieve_cache() {
    let cache = AccountCache::new(
        16_384,
        Duration::from_secs(60),
        Arc::new(ReadMetrics::default()),
    );
    let keys: Vec<Pubkey> = (0..10_000).map(|_| Keypair::generate().pubkey()).collect();
    let sample = make_account(
        SYSTEM_PROGRAM_ID.parse().unwrap(),
        1_500_000_000,
        vec![0x42; 1_024],
    );
    for &pk in &keys {
        cache.upsert(cache_key(pk, None), Some(sample.clone()), 481_200_000);
    }

    let hot_key = cache_key(keys[42], None);
    let hit_ns = bench_ns(10_000, 200_000, || {
        black_box(cache.get(&hot_key, None));
    });
    let slice_key = cache_key(
        keys[42],
        Some(DataSlice {
            offset: 0,
            length: 0,
        }),
    );
    let slice_ns = bench_ns(10_000, 200_000, || {
        black_box(cache.get(&slice_key, None));
    });
    let mut inv_idx = 0usize;
    let inv_ns = bench_ns(100, 5_000, || {
        cache.invalidate_pubkey(&keys[inv_idx % keys.len()]);
        inv_idx += 1;
    });
    println!(
        "sieve_cache (10k x 1 KiB) | hit: {hit_ns:.0} ns ({:.2}M ops/s) | local balance slice: {slice_ns:.0} ns | O(1) ws invalidate: {inv_ns:.0} ns",
        1_000.0 / hit_ns
    );
}

fn bench_local_proxy_decoders() {
    let mut mint_data = vec![0u8; 82];
    mint_data[0..4].copy_from_slice(&1u32.to_le_bytes());
    mint_data[36..44].copy_from_slice(&1_500_000_000u64.to_le_bytes());
    mint_data[44] = 6;
    mint_data[45] = 1;
    let mint_acc = make_account(SPL_TOKEN_PROGRAM_ID.parse().unwrap(), 1_461_600, mint_data);

    let mut alt_data = vec![0u8; 56 + 32 * 32];
    alt_data[0..4].copy_from_slice(&1u32.to_le_bytes());
    alt_data[4..12].copy_from_slice(&u64::MAX.to_le_bytes());
    let alt_acc = make_account(
        ADDRESS_LOOKUP_TABLE_PROGRAM_ID.parse().unwrap(),
        2_000_000,
        alt_data,
    );

    let mint_ns = bench_ns(1_000, 50_000, || {
        black_box(try_parse_local(&mint_acc));
    });
    let alt_ns = bench_ns(500, 20_000, || {
        black_box(try_parse_local(&alt_acc));
    });
    let zstd_us = bench_ns(200, 5_000, || {
        black_box(account_to_rpc_json_encoded(&alt_acc, "base64+zstd"));
    }) / 1_000.0;
    println!(
        "local_proxy | jsonParsed SPL Mint: {mint_ns:.0} ns | jsonParsed ALT (32 keys): {:.1} us | cached base64+zstd (1080 B): {zstd_us:.1} us",
        alt_ns / 1_000.0
    );
}

async fn bench_localnet_writes() {
    let mut cfg = LuxConfig::localnet();
    if let Ok(rpc) = std::env::var("LUX_RPC") {
        cfg.rpc_urls = vec![rpc];
    }
    if let Ok(ws) = std::env::var("LUX_WS") {
        cfg.ws_url = Some(ws);
    }
    if let Ok(gossip) = std::env::var("LUX_GOSSIP") {
        cfg.gossip_entrypoints = vec![gossip];
    }
    let client = LuxClient::connect(cfg)
        .await
        .expect("localnet connect (is solana-test-validator running?)");
    tokio::time::sleep(Duration::from_millis(1_500)).await;

    let payer = Keypair::generate();
    let dest = Keypair::generate().pubkey();
    let airdrop_sig: String = serde_json::from_value(
        client
            .raw_json_rpc(
                "requestAirdrop",
                serde_json::json!([payer.pubkey().to_string(), 2_000_000_000u64]),
            )
            .await
            .expect("requestAirdrop"),
    )
    .expect("airdrop sig");
    for _ in 0..40 {
        let (bal, _) = client
            .get_balance(payer.pubkey(), Commitment::Confirmed)
            .await
            .unwrap_or((0, 0));
        if bal >= 1_000_000_000 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    println!("localnet_airdrop | sig: {airdrop_sig}");

    let mut elapsed = Vec::new();
    let mut ws_hits = 0usize;
    for i in 0..5u64 {
        let r = client
            .transfer_sol(&payer, dest, 1_000_000 + i, Duration::from_secs(15))
            .await
            .expect("transfer_sol");
        if r.confirmed_via_ws {
            ws_hits += 1;
        }
        elapsed.push(r.elapsed_ms);
        println!(
            "localnet_quic_tx[{i}] | handshake_ms: {} | write_ms: {} | elapsed_ms: {} | ws: {} | quic_targets: {} | fallback: {}",
            r.handshake_ms,
            r.write_ms,
            r.elapsed_ms,
            r.confirmed_via_ws,
            r.quic_delivered.len(),
            r.used_rpc_fallback
        );
    }
    elapsed.sort_unstable();
    println!(
        "localnet_quic_summary | n=5 | p50_ms: {} | min_ms: {} | max_ms: {} | ws_confirmed: {ws_hits}/5",
        elapsed[elapsed.len() / 2],
        elapsed[0],
        elapsed[elapsed.len() - 1]
    );
    client.shutdown();
}

#[tokio::main]
async fn main() {
    let run_localnet = std::env::args().any(|a| a == "--localnet");
    if run_localnet {
        println!("=== lux localnet direct QUIC write benchmark ===");
        bench_localnet_writes().await;
        return;
    }
    println!("=== lux release microbenchmarks ===");
    bench_tx_v1();
    bench_crds_ed25519();
    bench_shred_fec();
    bench_alpenglow_bls();
    bench_sieve_cache();
    bench_local_proxy_decoders();
}
