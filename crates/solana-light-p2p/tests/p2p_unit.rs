use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::Duration,
};

use solana_light_p2p::{
    gossip::{GossipConfig, GossipSpy},
    repair::RepairClient,
    table::ClusterTable,
};
use solana_light_wire::{
    codec::WireWriter,
    gossip::{ContactInfo, CrdsData, CrdsValue, Ping, Protocol, SocketKind, Version},
    shred::build_test_fec_set,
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
                            solana_light_wire::types::sha256v(&[b"SOLANA_PING_PONG", &p.token]);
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
