use blst::min_pk::{AggregateSignature, SecretKey};
use lux_wire::{
    block_component::{
        BlockComponent, BlockFinalizationCert, BlockMarker, VotesAggregate, decode_block_component,
    },
    bls::{
        ALPENGLOW_BLS_DST, BlsValidatorEntry, EpochBlsKeyset, FinalityCertVerifier,
        FinalizationKind, decode_base2_bitmap, encode_base2_bitmap, verify_block_finalization_cert,
        vote_payload_finalize, vote_payload_notar,
    },
    codec::WireWriter,
    tx::{
        MAX_TX_SIZE_V1, TxV1Config, build_system_transfer, build_v1_system_transfer,
        decode_versioned_tx, extract_first_signature, max_tx_wire_size,
    },
    types::{Hash, Keypair},
};

#[test]
fn build_v1_system_transfer_roundtrip_and_signature_verify() {
    let payer = Keypair::generate();
    let recv = Keypair::generate().pubkey();
    let bh = Hash::new([0x99; 32]);
    let built = build_v1_system_transfer(
        &payer,
        &recv,
        2_500_000,
        bh,
        TxV1Config {
            priority_fee_lamports: Some(10_000),
            compute_unit_limit: Some(2_000),
            ..TxV1Config::default()
        },
    );
    assert_eq!(built[0], 0x81);
    assert_eq!(MAX_TX_SIZE_V1, 8_192);
    assert_eq!(max_tx_wire_size(&built), 8_192);
    let dec = decode_versioned_tx(&built).unwrap();
    assert_eq!(dec.version, Some(1));
    assert_eq!(dec.static_account_keys[0], payer.pubkey());
    assert_eq!(dec.static_account_keys[1], recv);
    assert_eq!(dec.recent_blockhash, bh);
    assert!(dec.signatures[0].verify(&payer.pubkey(), &built[..built.len() - 64]));
    assert_eq!(extract_first_signature(&built).unwrap(), dec.signatures[0]);

    let legacy = build_system_transfer(&payer, &recv, 1_000, bh);
    assert_eq!(max_tx_wire_size(&legacy), 1_232);
    let legacy_dec = decode_versioned_tx(&legacy).unwrap();
    assert_eq!(
        extract_first_signature(&legacy).unwrap(),
        legacy_dec.signatures[0]
    );
    assert!(extract_first_signature(&[]).is_err());
    assert!(extract_first_signature(&[0x00]).is_err());
    assert!(extract_first_signature(&[0x82, 0x01]).is_err());
}

#[test]
fn alpenglow_bls_finalization_cert_fast_slow_footer_and_rejections() {
    let sks: Vec<SecretKey> = (0u8..5)
        .map(|i| SecretKey::key_gen(&[i + 1; 32], &[]).unwrap())
        .collect();
    let validators: Vec<BlsValidatorEntry> = sks
        .iter()
        .enumerate()
        .map(|(rank, sk)| BlsValidatorEntry {
            rank,
            stake: 200,
            bls_pubkey_compressed: sk.sk_to_pk().to_bytes(),
        })
        .collect();
    let total_stake = 1_000;
    let slot = 481_166_326;
    let block_id = Hash::new([0x42; 32]);
    let shred_version = 50_093;

    // Fast finalization: 4/5 validators = 80% stake signing Notar payload.
    let notar_msg = vote_payload_notar(slot, block_id, shred_version);
    let fast_sigs: Vec<_> = sks[..4]
        .iter()
        .map(|sk| sk.sign(&notar_msg, ALPENGLOW_BLS_DST, &[]))
        .collect();
    let fast_refs: Vec<_> = fast_sigs.iter().collect();
    let fast_agg = AggregateSignature::aggregate(&fast_refs, true)
        .unwrap()
        .to_signature();
    let fast_bitmap = encode_base2_bitmap(&[0, 1, 2, 3], 5);

    // Also test parsing this cert out of a full BlockFooterV1 wire blob!
    let bank_hash = Hash::new([0x77; 32]);
    let ua = b"agave/4.5.0";
    let mut inner = WireWriter::new();
    inner.write_u8(1); // VersionedBlockFooter::V1
    inner.write_hash(&bank_hash);
    inner.write_u64(1_765_000_000_000);
    inner.write_u8(ua.len() as u8);
    inner.write_bytes(ua);
    inner.write_u8(1); // block_final_cert present
    inner.write_u64(slot);
    inner.write_hash(&block_id);
    inner.write_bytes(&fast_agg.to_bytes());
    inner.write_u16(fast_bitmap.len() as u16);
    inner.write_bytes(&fast_bitmap);
    inner.write_u8(0); // notar_aggregate = None (Fast finalization)
    inner.write_bytes(&[0, 0]); // skip/notar reward certs = None
    let inner_bytes = inner.into_bytes();

    let mut frame = WireWriter::new();
    frame.write_u64(0);
    frame.write_u16(1);
    frame.write_u8(0); // BlockFooter
    frame.write_u16(inner_bytes.len() as u16);
    frame.write_bytes(&inner_bytes);

    let BlockComponent::Marker(BlockMarker::BlockFooter(footer)) =
        decode_block_component(&frame.into_bytes()).unwrap()
    else {
        panic!("expected BlockFooter");
    };
    let fast_cert = footer.block_final_cert.expect("parsed final cert");
    let rep = verify_block_finalization_cert(&fast_cert, shred_version, total_stake, &validators)
        .unwrap();
    assert_eq!(rep.kind, FinalizationKind::Fast);
    assert_eq!(rep.final_signers, 4);
    assert_eq!(rep.final_stake, 800);

    // Slow finalization: 3/5 (60%) Notar + 3/5 (60%) Finalize.
    let fin_msg = vote_payload_finalize(slot, shred_version);
    let notar3: Vec<_> = sks[..3]
        .iter()
        .map(|sk| sk.sign(&notar_msg, ALPENGLOW_BLS_DST, &[]))
        .collect();
    let fin3: Vec<_> = sks[2..5]
        .iter()
        .map(|sk| sk.sign(&fin_msg, ALPENGLOW_BLS_DST, &[]))
        .collect();
    let slow_cert = BlockFinalizationCert {
        slot,
        block_id,
        final_aggregate: VotesAggregate {
            signature_compressed: AggregateSignature::aggregate(
                &fin3.iter().collect::<Vec<_>>(),
                true,
            )
            .unwrap()
            .to_signature()
            .to_bytes(),
            bitmap: encode_base2_bitmap(&[2, 3, 4], 5),
        },
        notar_aggregate: Some(VotesAggregate {
            signature_compressed: AggregateSignature::aggregate(
                &notar3.iter().collect::<Vec<_>>(),
                true,
            )
            .unwrap()
            .to_signature()
            .to_bytes(),
            bitmap: encode_base2_bitmap(&[0, 1, 2], 5),
        }),
    };
    let srep = verify_block_finalization_cert(&slow_cert, shred_version, total_stake, &validators)
        .unwrap();
    assert_eq!(srep.kind, FinalizationKind::Slow);
    assert_eq!(srep.final_signers, 3);
    assert_eq!(srep.notar_signers, Some(3));

    // Reject insufficient stake on Fast (< 80%: 3/5 = 60%).
    let low_fast = BlockFinalizationCert {
        slot,
        block_id,
        final_aggregate: slow_cert.notar_aggregate.clone().unwrap(),
        notar_aggregate: None,
    };
    assert!(
        verify_block_finalization_cert(&low_fast, shred_version, total_stake, &validators).is_err()
    );

    // Reject wrong shred_version (signature mismatch).
    assert!(
        verify_block_finalization_cert(&fast_cert, shred_version + 1, total_stake, &validators)
            .is_err()
    );

    // Reject non-zero trailing padding bit in Base2 bitmap.
    let bad_bitmap = vec![0u8, 5, 0, 0b1000_0001];
    assert!(decode_base2_bitmap(&bad_bitmap, 5).is_err());

    // EpochBlsKeyset reuse: all-signers O(1) path (5/5), majority subtraction (4/5), and Slow shared pairing.
    let keyset = EpochBlsKeyset::new(900, total_stake, &validators).unwrap();
    assert_eq!(keyset.epoch(), 900);
    let all_sigs: Vec<_> = sks
        .iter()
        .map(|sk| sk.sign(&notar_msg, ALPENGLOW_BLS_DST, &[]))
        .collect();
    let all_cert = BlockFinalizationCert {
        slot,
        block_id,
        final_aggregate: VotesAggregate {
            signature_compressed: AggregateSignature::aggregate(
                &all_sigs.iter().collect::<Vec<_>>(),
                true,
            )
            .unwrap()
            .to_signature()
            .to_bytes(),
            bitmap: encode_base2_bitmap(&[0, 1, 2, 3, 4], 5),
        },
        notar_aggregate: None,
    };
    let all_rep = keyset.verify_cert(&all_cert, shred_version).unwrap();
    assert_eq!(all_rep.final_signers, 5);
    assert_eq!(all_rep.final_stake, 1_000);
    assert_eq!(
        keyset.verify_cert(&fast_cert, shred_version).unwrap().kind,
        FinalizationKind::Fast
    );
    assert_eq!(
        keyset.verify_cert(&slow_cert, shred_version).unwrap().kind,
        FinalizationKind::Slow
    );
}
