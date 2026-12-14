use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use lux_wire::{
    codec::{WireReader, WireWriter},
    gossip::{
        ContactInfo, CrdsData, CrdsFilter, CrdsValue, Ping, Pong, Protocol, SocketKind, Version,
    },
    repair::{RepairProtocol, RepairRequestHeader, parse_repair_response, sign_repair_request},
    shred::{FecSetAssembler, ParsedShred, ShredVariant, build_test_fec_set},
    tls::{extract_ed25519_pubkey_from_cert, generate_ed25519_tls_cert, quic_server_name},
    tx::{Entry, build_system_transfer, decode_entries, decode_versioned_tx},
    types::{Hash, Keypair, Pubkey, Signature},
};

#[test]
fn pubkey_base58_and_keypair_sign_verify() {
    let kp = Keypair::generate();
    let encoded = kp.pubkey().to_string();
    let decoded: Pubkey = encoded.parse().expect("valid base58 pubkey");
    assert_eq!(decoded, kp.pubkey());

    let msg = b"lux-wire-test";
    let sig = kp.sign(msg);
    assert!(sig.verify(&kp.pubkey(), msg));
    assert!(!sig.verify(&kp.pubkey(), b"tampered"));
}

#[test]
fn codec_varint_and_short_u16_roundtrip() {
    let mut w = WireWriter::new();
    for v in [0u16, 1, 127, 128, 16383, 16384, u16::MAX] {
        w.write_short_u16(v);
        w.write_leb128_u16(v);
    }
    for v in [0u64, 1, 127, 128, 1_700_000_000_000u64, u64::MAX] {
        w.write_leb128_u64(v);
    }
    let bytes = w.into_bytes();
    let mut r = WireReader::new(&bytes);
    for v in [0u16, 1, 127, 128, 16383, 16384, u16::MAX] {
        assert_eq!(r.read_short_u16().unwrap(), v);
        assert_eq!(r.read_leb128_u16().unwrap(), v);
    }
    for v in [0u64, 1, 127, 128, 1_700_000_000_000u64, u64::MAX] {
        assert_eq!(r.read_leb128_u64().unwrap(), v);
    }
    assert_eq!(r.remaining(), 0);
}

#[test]
fn gossip_ping_pong_and_contact_info_roundtrip() {
    let kp = Keypair::generate();
    let ping = Ping::new_random(&kp);
    assert!(ping.verify());

    let peer = Keypair::generate();
    let pong = Pong::from_ping(&ping, &peer);
    assert!(pong.verify());

    let ping_bytes = Protocol::PingMessage(ping.clone()).to_bytes();
    let decoded_ping = Protocol::from_bytes(&ping_bytes).unwrap();
    match decoded_ping {
        Protocol::PingMessage(p) => assert_eq!(p, ping),
        other => panic!("expected PingMessage, got {other:?}"),
    }

    let pong_bytes = Protocol::PongMessage(pong.clone()).to_bytes();
    let decoded_pong = Protocol::from_bytes(&pong_bytes).unwrap();
    match decoded_pong {
        Protocol::PongMessage(p) => assert_eq!(p, pong),
        other => panic!("expected PongMessage, got {other:?}"),
    }

    let mut ci = ContactInfo::new(
        kp.pubkey(),
        1_700_000_000_000,
        12345,
        Version::new(3, 0, 15),
    );
    let gossip_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 8001);
    let tpu_quic = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 8009);
    let rpc_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 8899);
    ci.set_socket(SocketKind::Gossip, gossip_addr);
    ci.set_socket(SocketKind::TpuQuic, tpu_quic);
    ci.set_socket(SocketKind::Rpc, rpc_addr);

    let val = CrdsValue::new_signed(CrdsData::ContactInfo(ci.clone()), &kp);
    assert!(val.verify());

    let filter = CrdsFilter::empty_with_mask(6, 3);
    let req_bytes = Protocol::PullRequest(filter, val.clone()).to_bytes();
    let decoded_req = Protocol::from_bytes(&req_bytes).unwrap();
    match decoded_req {
        Protocol::PullRequest(f, caller) => {
            assert_eq!(f.mask_bits, 6);
            assert!(caller.verify());
            match caller.data {
                CrdsData::ContactInfo(parsed) => {
                    assert_eq!(parsed.pubkey, kp.pubkey());
                    assert_eq!(parsed.socket(SocketKind::Gossip), Some(gossip_addr));
                    assert_eq!(parsed.socket(SocketKind::TpuQuic), Some(tpu_quic));
                    assert_eq!(parsed.socket(SocketKind::Rpc), Some(rpc_addr));
                }
                other => panic!("expected ContactInfo, got {other:?}"),
            }
        }
        other => panic!("expected PullRequest, got {other:?}"),
    }
}

#[test]
fn repair_request_sign_and_response_nonce_parsing() {
    let sender = Keypair::generate();
    let recipient = Keypair::generate().pubkey();
    let header = RepairRequestHeader::new(sender.pubkey(), recipient, 1_700_000_000_000, 42);
    let req = RepairProtocol::WindowIndex {
        header,
        slot: 100,
        shred_index: 5,
    };
    let wire = sign_repair_request(&req, &sender);
    assert_eq!(u32::from_le_bytes(wire[0..4].try_into().unwrap()), 8);

    // Verify signature covers [&wire[..4], &wire[68..]]
    let sig = Signature::from_bytes(wire[4..68].try_into().unwrap());
    let mut signed_msg = Vec::with_capacity(wire.len() - 64);
    signed_msg.extend_from_slice(&wire[..4]);
    signed_msg.extend_from_slice(&wire[68..]);
    assert!(sig.verify(&sender.pubkey(), &signed_msg));

    // Verify trailing nonce extraction on a synthetic Merkle data shred response.
    let mut packet = vec![0u8; 1203 + 4];
    packet[64] = ShredVariant::MERKLE_DATA_TAG;
    packet[1203..1207].copy_from_slice(&42u32.to_le_bytes());
    let (shred_slice, nonce) = parse_repair_response(&packet).unwrap();
    assert_eq!(shred_slice.len(), 1203);
    assert_eq!(nonce, 42);
}

#[test]
fn merkle_shred_fec_recovery_and_entry_tx_decode() {
    let payer = Keypair::generate();
    let recipient = Keypair::generate().pubkey();
    let recent_blockhash = Hash::new([0xAB; 32]);
    let tx_bytes = build_system_transfer(&payer, &recipient, 1_000_000, recent_blockhash);
    let parsed_tx = decode_versioned_tx(&tx_bytes).unwrap();
    assert_eq!(parsed_tx.signatures.len(), 1);
    assert_eq!(parsed_tx.recent_blockhash, recent_blockhash);
    assert_eq!(parsed_tx.static_account_keys[0], payer.pubkey());
    assert_eq!(parsed_tx.static_account_keys[1], recipient);

    // Serialize a 2-entry block, shred into FEC set (4 data + 2 code), drop 2 data shreds, recover!
    let final_poh = Hash::new([0xCD; 32]);
    let entries = vec![
        Entry {
            num_hashes: 12,
            hash: Hash::new([0x11; 32]),
            transactions: vec![parsed_tx],
        },
        Entry {
            num_hashes: 1,
            hash: final_poh,
            transactions: vec![],
        },
    ];
    let entry_bytes = Entry::encode_vec(&entries);
    let shreds = build_test_fec_set(555, 0, &entry_bytes, 4, 2);
    assert_eq!(shreds.len(), 6);

    // Drop data shreds 0 and 2, feed remaining 2 data + 2 coding shreds into FEC assembler.
    let mut assembler = FecSetAssembler::new();
    for (idx, raw) in shreds.iter().enumerate() {
        if idx == 0 || idx == 2 {
            continue;
        }
        let parsed = ParsedShred::parse(raw).unwrap();
        assembler.insert(parsed).unwrap();
    }
    let recovered = assembler.try_recover().unwrap().expect("FEC must recover");
    assert_eq!(recovered.len(), 4);

    let mut payload = Vec::new();
    for d in &recovered {
        payload.extend_from_slice(&d.payload);
    }
    let decoded_entries = decode_entries(&payload).unwrap();
    assert_eq!(decoded_entries.len(), 2);
    assert_eq!(decoded_entries.last().unwrap().hash, final_poh);
    assert_eq!(decoded_entries[0].transactions.len(), 1);
    assert_eq!(
        decoded_entries[0].transactions[0].recent_blockhash,
        recent_blockhash
    );
}

#[test]
fn ed25519_tls_cert_roundtrip_and_sni() {
    let kp = Keypair::generate();
    let (cert_der, key_pkcs8) = generate_ed25519_tls_cert(&kp);
    assert_eq!(key_pkcs8.len(), 48);
    assert_eq!(
        extract_ed25519_pubkey_from_cert(&cert_der),
        Some(kp.pubkey())
    );

    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 20, 30, 40)), 8009);
    assert_eq!(quic_server_name(addr), "10.20.30.40.8009.sol");
}

#[test]
fn alpenglow_block_component_markers_and_trailing_padding() {
    use lux_wire::{
        block_component::{BlockComponent, BlockMarker, decode_block_component},
        codec::WireWriter,
    };

    // 1. EntryBatch followed by trailing garbage/padding bytes (must be ignored).
    let entry = Entry {
        num_hashes: 7,
        hash: Hash::new([0x55; 32]),
        transactions: vec![],
    };
    let mut padded = Entry::encode_vec(std::slice::from_ref(&entry));
    padded.extend_from_slice(&[0xff, 0xaa, 0x99, 0x88, 0x77, 0x66, 0x55, 0x44, 0x33]);
    let decoded = decode_block_component(&padded).unwrap();
    assert_eq!(decoded, BlockComponent::EntryBatch(vec![entry]));

    // 2. BlockHeaderV1 marker (entry_count=0, version=1, variant=1, inner_ver=1).
    let parent_id = Hash::new([0x33; 32]);
    let mut hdr = WireWriter::new();
    hdr.write_u64(0);
    hdr.write_u16(1); // VersionedBlockMarker::V1
    hdr.write_u8(1); // BlockMarkerV1::BlockHeader
    hdr.write_u16(1 + 8 + 32);
    hdr.write_u8(1); // VersionedBlockHeader::V1
    hdr.write_u64(481_162_090);
    hdr.write_hash(&parent_id);
    match decode_block_component(&hdr.into_bytes()).unwrap() {
        BlockComponent::Marker(BlockMarker::BlockHeader(h)) => {
            assert_eq!(h.parent_slot, 481_162_090);
            assert_eq!(h.parent_block_id, parent_id);
        }
        other => panic!("expected BlockHeader, got {other:?}"),
    }

    // 3. BlockFooterV1 marker (entry_count=0, version=1, variant=0, inner_ver=1).
    let bank_hash = Hash::new([0x77; 32]);
    let ua = b"agave/4.5.0";
    let mut ftr = WireWriter::new();
    ftr.write_u64(0);
    ftr.write_u16(1);
    ftr.write_u8(0); // BlockMarkerV1::BlockFooter
    ftr.write_u16((1 + 32 + 8 + 1 + ua.len() + 3) as u16);
    ftr.write_u8(1); // VersionedBlockFooter::V1
    ftr.write_hash(&bank_hash);
    ftr.write_u64(1_765_000_000_000);
    ftr.write_u8(ua.len() as u8);
    ftr.write_bytes(ua);
    ftr.write_bytes(&[0, 0, 0]); // None for 3 optional certs
    match decode_block_component(&ftr.into_bytes()).unwrap() {
        BlockComponent::Marker(BlockMarker::BlockFooter(f)) => {
            assert_eq!(f.bank_hash, bank_hash);
            assert_eq!(f.producer_time_nanos, 1_765_000_000_000);
            assert_eq!(f.user_agent, "agave/4.5.0");
        }
        other => panic!("expected BlockFooter, got {other:?}"),
    }

    // 4. SIMD-0385 Transaction V1 (0x81 prefix, inline config mask, tail signatures).
    let k0 = Keypair::generate().pubkey();
    let k1 = Keypair::generate().pubkey();
    let bh = Hash::new([0x99; 32]);
    let mut v1 = WireWriter::new();
    v1.write_u8(0x81); // VersionByte = 129
    v1.write_u8(1); // num_required_signatures
    v1.write_u8(0); // num_readonly_signed
    v1.write_u8(1); // num_readonly_unsigned
    v1.write_u32(0b00111); // priority_fee (2 bits = 8B) + compute_unit_limit (1 bit = 4B) -> 12B
    v1.write_hash(&bh);
    v1.write_u8(1); // num_instructions
    v1.write_u8(2); // num_addresses
    v1.write_pubkey(&k0);
    v1.write_pubkey(&k1);
    v1.write_u64(5_000); // priority_fee
    v1.write_u32(200_000); // compute_unit_limit
    v1.write_u8(1); // ix[0].program_id_index
    v1.write_u8(1); // ix[0].num_accounts
    v1.write_u16(4); // ix[0].data_len
    v1.write_u8(0); // ix[0].accounts
    v1.write_bytes(&[1, 2, 3, 4]); // ix[0].data
    v1.write_bytes(&[0xab; 64]); // tail signature
    let v1_bytes = v1.into_bytes();
    let parsed_v1 = decode_versioned_tx(&v1_bytes).unwrap();
    assert_eq!(parsed_v1.version, Some(1));
    assert_eq!(parsed_v1.signatures.len(), 1);
    assert_eq!(parsed_v1.static_account_keys, vec![k0, k1]);
    assert_eq!(parsed_v1.recent_blockhash, bh);
    assert_eq!(parsed_v1.instructions.len(), 1);
    assert_eq!(parsed_v1.instructions[0].data, vec![1, 2, 3, 4]);
    assert_eq!(parsed_v1.raw_bytes, v1_bytes);
}

#[test]
fn crds_verify_batch_fast_path_and_mixed_fallback() {
    let mut values: Vec<CrdsValue> = (0..4)
        .map(|i| {
            let kp = Keypair::generate();
            let ci = ContactInfo::new(
                kp.pubkey(),
                1_700_000_000_000 + i,
                50093,
                Version::new(4, 5, 0),
            );
            CrdsValue::new_signed(CrdsData::ContactInfo(ci), &kp)
        })
        .collect();

    assert_eq!(
        CrdsValue::verify_batch(&values),
        vec![true, true, true, true]
    );

    // Flip one bit in value #1's signature -> batch fails and per-item fallback isolates index 1.
    values[1].signature.0[0] ^= 0x01;
    assert_eq!(
        CrdsValue::verify_batch(&values),
        vec![true, false, true, true]
    );
}
