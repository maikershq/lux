use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::Duration,
};

use lux_p2p::{
    gossip::{GossipConfig, GossipSpy},
    multicast::MulticastShredListener,
    repair::RepairClient,
    shred_block::SlotAssembler,
    table::ClusterTable,
};
use lux_wire::{
    codec::WireWriter,
    gossip::{ContactInfo, CrdsData, CrdsValue, Ping, Protocol, SocketKind, Version},
    shred::{ParsedShred, ShredVariant, build_test_fec_set},
    tx::{Entry, build_system_transfer, decode_versioned_tx},
    types::{Hash, Keypair},
};
use tokio::net::UdpSocket;

#[tokio::test]
async fn gossip_spy_completes_ping_pong_and_populates_cluster_table() {
    let server_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server_sock.local_addr().unwrap();
    let server_kp = Keypair::generate();
    let server_pk = server_kp.pubkey();

    // Mock Agave gossip entrypoint: answers first PullRequest with Ping, then after Pong sends PullResponse.
    let server_task = tokio::spawn(async move {
        let mut buf = vec![0u8; 2048];
        let mut verified_pong = false;
        let mut expected_ping: Option<Ping> = None;

        for _ in 0..8 {
            let Ok(Ok((n, from))) =
                tokio::time::timeout(Duration::from_secs(3), server_sock.recv_from(&mut buf)).await
            else {
                break;
            };
            let Ok(proto) = Protocol::from_bytes(&buf[..n]) else {
                continue;
            };
            match proto {
                Protocol::PullRequest(_, _) => {
                    if !verified_pong {
                        let ping = Ping::new_random(&server_kp);
                        let pkt = Protocol::PingMessage(ping.clone()).to_bytes();
                        expected_ping = Some(ping);
                        let _ = server_sock.send_to(&pkt, from).await;
                    } else {
                        let mut ci = ContactInfo::new(
                            server_pk,
                            1_700_000_000_000,
                            4242,
                            Version::new(3, 0, 15),
                        );
                        ci.set_socket(SocketKind::Gossip, server_addr);
                        ci.set_socket(
                            SocketKind::TpuQuic,
                            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8009),
                        );
                        ci.set_socket(
                            SocketKind::Rpc,
                            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8899),
                        );
                        let val = CrdsValue::new_signed(CrdsData::ContactInfo(ci), &server_kp);
                        let resp = Protocol::PullResponse(server_pk, vec![val]).to_bytes();
                        let _ = server_sock.send_to(&resp, from).await;
                        break;
                    }
                }
                Protocol::PongMessage(pong) => {
                    if let Some(ref p) = expected_ping {
                        let expected_hash =
                            lux_wire::types::sha256v(&[b"SOLANA_PING_PONG", &p.token]);
                        if pong.verify() && pong.hash == expected_hash {
                            verified_pong = true;
                        }
                    }
                }
                _ => {}
            }
        }
    });

    let spy = GossipSpy::spawn(GossipConfig {
        entrypoints: vec![server_addr],
        pull_interval: Duration::from_millis(50),
        ..GossipConfig::default()
    })
    .await
    .unwrap();

    spy.wait_for_peers(1, Duration::from_secs(3)).await.unwrap();
    let table: &ClusterTable = spy.table();
    assert_eq!(
        table.tpu_quic(&server_pk),
        Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8009))
    );
    assert_eq!(
        table
            .get(&server_pk)
            .and_then(|c| c.socket(SocketKind::Rpc)),
        Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8899))
    );
    // Loopback RPC sockets must not be exposed as auto-discovered public RPC endpoints.
    assert!(table.public_rpc_urls().is_empty());
    assert_eq!(table.shred_version(), Some(4242));

    spy.shutdown();
    let _ = server_task.await;
}

#[tokio::test]
async fn repair_client_handles_ping_challenge_and_recovers_block_entries() {
    let server_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server_sock.local_addr().unwrap();
    let server_kp = Keypair::generate();
    let server_pk = server_kp.pubkey();

    let payer = Keypair::generate();
    let dest = Keypair::generate().pubkey();
    let tx_bh = Hash::new([0x22; 32]);
    let tx_bytes = build_system_transfer(&payer, &dest, 5000, tx_bh);
    let parsed_tx = decode_versioned_tx(&tx_bytes).unwrap();
    let final_poh = Hash::new([0xEE; 32]);
    let entry_bytes = Entry::encode_vec(&[
        Entry {
            num_hashes: 10,
            hash: Hash::new([0x10; 32]),
            transactions: vec![parsed_tx],
        },
        Entry {
            num_hashes: 1,
            hash: final_poh,
            transactions: vec![],
        },
    ]);
    // 4 data shreds + 2 coding shreds; mock server drops data shred #1 to test live FEC recovery!
    let shreds = build_test_fec_set(900, 0, &entry_bytes, 4, 2);

    let server_task = tokio::spawn(async move {
        let mut buf = vec![0u8; 2048];
        let mut authed = false;
        for _ in 0..32 {
            let Ok(Ok((n, from))) =
                tokio::time::timeout(Duration::from_secs(3), server_sock.recv_from(&mut buf)).await
            else {
                break;
            };
            if n < 4 {
                continue;
            }
            let disc = u32::from_le_bytes(buf[0..4].try_into().unwrap());
            if disc == 7 {
                authed = true;
                continue;
            }
            if !authed {
                let ping = Ping::new_random(&server_kp);
                let mut w = WireWriter::with_capacity(132);
                w.write_u32(0);
                ping.write_to(&mut w);
                let _ = server_sock.send_to(&w.into_bytes(), from).await;
                continue;
            }
            // WindowIndex (8) or HighestWindowIndex (9): nonce at offset 140..144, shred_index at 152..160.
            if (disc == 8 || disc == 9) && n >= 160 {
                let nonce = u32::from_le_bytes(buf[140..144].try_into().unwrap());
                let idx = u64::from_le_bytes(buf[152..160].try_into().unwrap()) as usize;
                let reply_shred = if disc == 9 {
                    &shreds[3] // highest data shred (marked LAST_SHRED_IN_SLOT)
                } else if idx == 1 {
                    // Simulate lost data shred #1 by serving coding shred #0 instead!
                    &shreds[4]
                } else if idx < shreds.len() {
                    &shreds[idx]
                } else {
                    continue;
                };
                let mut pkt = Vec::with_capacity(reply_shred.len() + 4);
                pkt.extend_from_slice(reply_shred);
                pkt.extend_from_slice(&nonce.to_le_bytes());
                let _ = server_sock.send_to(&pkt, from).await;
            }
        }
    });

    let client = RepairClient::bind_ephemeral().await.unwrap();
    let block = client
        .fetch_slot_block(server_pk, server_addr, 900, Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(block.slot, 900);
    assert_eq!(block.blockhash, Some(final_poh));
    assert_eq!(block.entries.len(), 2);
    assert_eq!(block.transactions().count(), 1);

    drop(server_task);
}

#[test]
fn public_rpc_urls_filters_non_routable_and_ssrf_addresses() {
    use std::net::Ipv6Addr;

    let table = ClusterTable::new();
    let cases: &[(IpAddr, u16)] = &[
        (IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 7211),
        (IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5)), 8899),
        (IpAddr::V4(Ipv4Addr::new(172, 16, 0, 1)), 8899),
        (IpAddr::V4(Ipv4Addr::new(192, 168, 1, 10)), 8899),
        (IpAddr::V4(Ipv4Addr::new(169, 254, 169, 254)), 80),
        (IpAddr::V4(Ipv4Addr::new(100, 64, 0, 1)), 8899),
        (IpAddr::V6(Ipv4Addr::LOCALHOST.to_ipv6_mapped()), 8899),
        (IpAddr::V6(Ipv6Addr::LOCALHOST), 8899),
        (IpAddr::V4(Ipv4Addr::new(45, 134, 108, 222)), 8899),
    ];
    for &(ip, port) in cases {
        let pk = Keypair::generate().pubkey();
        let mut ci = ContactInfo::new(pk, 1, 50093, Version::default());
        ci.set_socket(SocketKind::Rpc, SocketAddr::new(ip, port));
        ci.set_socket(
            SocketKind::RpcPubsub,
            SocketAddr::new(ip, port.saturating_add(1)),
        );
        table.upsert_contact(ci);
    }
    assert_eq!(
        table.public_rpc_urls(),
        vec!["http://45.134.108.222:8899".to_string()]
    );
    assert_eq!(
        table.public_ws_urls(),
        vec!["ws://45.134.108.222:8900".to_string()]
    );
}

#[test]
fn sample_diverse_gossip_peers_resists_single_subnet_sybil_flood() {
    let table = ClusterTable::new();
    // 20 Sybil peers concentrated inside a single /24 subnet.
    for host in 1..=20u8 {
        let pk = Keypair::generate().pubkey();
        let mut ci = ContactInfo::new(pk, 1, 50093, Version::new(4, 5, 0));
        ci.set_socket(
            SocketKind::Gossip,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 1, 1, host)), 8001),
        );
        table.upsert_contact(ci);
    }
    // 4 honest peers across 4 distinct /24 subnets.
    let honest_ips = [
        Ipv4Addr::new(45, 1, 1, 1),
        Ipv4Addr::new(46, 2, 1, 1),
        Ipv4Addr::new(47, 3, 1, 1),
        Ipv4Addr::new(48, 4, 1, 1),
    ];
    for ip in honest_ips {
        let pk = Keypair::generate().pubkey();
        let mut ci = ContactInfo::new(pk, 1, 50093, Version::new(4, 5, 0));
        ci.set_socket(SocketKind::Gossip, SocketAddr::new(IpAddr::V4(ip), 8001));
        table.upsert_contact(ci);
    }

    let exclude = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8001);
    let sample = table.sample_diverse_gossip_peers(5, exclude);
    assert_eq!(sample.len(), 5);
    for ip in honest_ips {
        assert!(
            sample.contains(&SocketAddr::new(IpAddr::V4(ip), 8001)),
            "must include distinct subnet peer {ip}"
        );
    }
    let sybil_count = sample
        .iter()
        .filter(|a| matches!(a.ip(), IpAddr::V4(v4) if v4.octets()[0..3] == [10, 1, 1]))
        .count();
    assert_eq!(sybil_count, 1);
}

#[test]
fn slot_assembler_rejects_mismatched_chained_merkle_root() {
    let entry_bytes = Entry::encode_vec(&[Entry {
        num_hashes: 3,
        hash: Hash::new([0xAA; 32]),
        transactions: vec![],
    }]);
    let shreds = build_test_fec_set(777, 0, &entry_bytes, 2, 2);

    let mut asm = SlotAssembler::new(777);
    assert!(asm.ingest(ParsedShred::parse(&shreds[0]).unwrap()));

    // Tamper chained_merkle_root on shred #1 -> assembler must reject it.
    let mut poisoned = shreds[1].clone();
    let variant = ShredVariant::from_byte(poisoned[64]).unwrap();
    poisoned[variant.end_of_body()] ^= 0xFF;
    assert!(!asm.ingest(ParsedShred::parse(&poisoned).unwrap()));
    assert!(!asm.is_complete());

    // Valid coding shred recovers the missing data shred #1 and completes the slot.
    assert!(asm.ingest(ParsedShred::parse(&shreds[2]).unwrap()));
    assert!(asm.is_complete());
    let block = asm.assemble().unwrap();
    assert_eq!(block.blockhash, Some(Hash::new([0xAA; 32])));
}

#[tokio::test]
async fn multicast_shred_listener_receives_and_recovers_block_over_udp() {
    let mut listener =
        MulticastShredListener::bind_unicast("127.0.0.1:0".parse().unwrap()).unwrap();
    let dst = listener.local_addr().unwrap();

    let final_poh = Hash::new([0xCC; 32]);
    let entry_bytes = Entry::encode_vec(&[Entry {
        num_hashes: 5,
        hash: final_poh,
        transactions: vec![],
    }]);
    let shreds = build_test_fec_set(1234, 0, &entry_bytes, 4, 2);

    let sender = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    // Send 3 data shreds (dropping #2) + 1 coding shred -> listener recovers via FEC.
    for idx in [0usize, 1, 3, 4] {
        sender.send_to(&shreds[idx], dst).await.unwrap();
    }

    let block = listener.next_block(Duration::from_secs(2)).await.unwrap();
    assert_eq!(block.slot, 1234);
    assert_eq!(block.blockhash, Some(final_poh));
    assert_eq!(block.shred_count, 4);
}
