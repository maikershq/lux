//! UDP ServeRepair client: Ping/Pong auth, multi-peer Merkle shred fetching, FEC recovery, and Alpenglow BlockComponent decoding.

use std::{
    collections::{HashMap, HashSet},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::atomic::{AtomicU32, Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use lux_wire::{
    gossip::Pong,
    repair::{
        RepairProtocol, RepairRequestHeader, parse_repair_ping, parse_repair_response,
        sign_repair_request,
    },
    shred::ParsedShred,
    types::{Keypair, Pubkey},
};
use tokio::net::UdpSocket;
use tracing::trace;

pub use crate::shred_block::ReassembledBlock;
use crate::{
    P2pError, P2pResult,
    shred_block::SlotAssembler,
    udp::{DEFAULT_UDP_BUF_BYTES, bind_tuned_udp, recv_burst},
};

const MAX_REPAIR_PEERS: usize = 8;
const PIPELINE_BURST_PER_TICK: usize = 128;
const BURST_INTERVAL: Duration = Duration::from_millis(25);
const INFLIGHT_RESEND_COOLDOWN: Duration = Duration::from_millis(180);

/// UDP client speaking Agave `ServeRepair` to fetch raw Merkle shreds directly from validators.
pub struct RepairClient {
    socket: UdpSocket,
    keypair: Keypair,
    nonce: AtomicU32,
}

impl RepairClient {
    pub async fn bind_ephemeral() -> P2pResult<Self> {
        let socket = bind_tuned_udp(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0),
            DEFAULT_UDP_BUF_BYTES,
        )?;
        Ok(Self {
            socket,
            keypair: Keypair::generate(),
            nonce: AtomicU32::new(1),
        })
    }

    pub fn pubkey(&self) -> Pubkey {
        self.keypair.pubkey()
    }

    fn next_nonce(&self) -> u32 {
        self.nonce.fetch_add(1, Ordering::Relaxed)
    }

    async fn send_window_index(
        &self,
        peer_id: Pubkey,
        peer_addr: SocketAddr,
        slot: u64,
        shred_index: u64,
        highest: bool,
    ) -> P2pResult<u32> {
        let nonce = self.next_nonce();
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let header = RepairRequestHeader::new(self.keypair.pubkey(), peer_id, ts, nonce);
        let req = if highest {
            RepairProtocol::HighestWindowIndex {
                header,
                slot,
                shred_index,
            }
        } else {
            RepairProtocol::WindowIndex {
                header,
                slot,
                shred_index,
            }
        };
        let pkt = sign_repair_request(&req, &self.keypair);
        self.socket.send_to(&pkt, peer_addr).await?;
        Ok(nonce)
    }

    /// Fetches all shreds of `slot` from a single `ServeRepair` peer.
    pub async fn fetch_slot_block(
        &self,
        peer_id: Pubkey,
        peer_addr: SocketAddr,
        slot: u64,
        timeout: Duration,
    ) -> P2pResult<ReassembledBlock> {
        self.fetch_slot_block_multi(&[(peer_id, peer_addr)], slot, timeout)
            .await
    }

    /// Fetches all shreds of `slot` striped across multiple `ServeRepair` peers with
    /// pipelined `WindowIndex` bursts, per-peer Ping/Pong auth, FEC recovery, and
    /// Agave v3.0 + v4.x/Alpenglow `BlockComponent` decoding.
    pub async fn fetch_slot_block_multi(
        &self,
        peers: &[(Pubkey, SocketAddr)],
        slot: u64,
        timeout: Duration,
    ) -> P2pResult<ReassembledBlock> {
        if peers.is_empty() {
            return Err(P2pError::NoPeers("serve_repair".into()));
        }
        let active: Vec<(Pubkey, SocketAddr)> =
            peers.iter().copied().take(MAX_REPAIR_PEERS).collect();
        let peer_by_addr: HashMap<SocketAddr, Pubkey> =
            active.iter().map(|&(pk, addr)| (addr, pk)).collect();

        let deadline = Instant::now() + timeout;
        let mut bufs: Vec<Vec<u8>> = (0..32).map(|_| vec![0u8; 2048]).collect();
        let mut assembler = SlotAssembler::new(slot);
        let mut in_flight: HashMap<u32, Instant> = HashMap::new();
        let mut authed: Vec<(Pubkey, SocketAddr)> = Vec::new();
        let mut authed_set: HashSet<SocketAddr> = HashSet::new();
        let mut rr_cursor: usize = 0;

        // Initial probe across all candidate peers (triggers ServeRepair Ping/Pong challenge).
        for &(pk, addr) in &active {
            let _ = self.send_window_index(pk, addr, slot, 0, true).await;
        }
        let mut last_burst = Instant::now();

        while Instant::now() < deadline {
            if assembler.is_complete() {
                return assembler.assemble();
            }
            if let Some(last) = assembler.last_shred_idx() {
                if last_burst.elapsed() >= BURST_INTERVAL {
                    let targets = if authed.is_empty() { &active } else { &authed };
                    let now = Instant::now();
                    let mut sent = 0usize;
                    for idx in 0..=last {
                        if sent >= PIPELINE_BURST_PER_TICK {
                            break;
                        }
                        if assembler.has_data_shred(idx) {
                            continue;
                        }
                        if in_flight
                            .get(&idx)
                            .is_some_and(|t| now.duration_since(*t) < INFLIGHT_RESEND_COOLDOWN)
                        {
                            continue;
                        }
                        let (pk, addr) = targets[rr_cursor % targets.len()];
                        rr_cursor = rr_cursor.wrapping_add(1);
                        let _ = self
                            .send_window_index(pk, addr, slot, u64::from(idx), false)
                            .await;
                        in_flight.insert(idx, now);
                        sent += 1;
                    }
                    last_burst = now;
                }
            } else if last_burst.elapsed() >= Duration::from_millis(120) {
                let targets = if authed.is_empty() { &active } else { &authed };
                for &(pk, addr) in targets {
                    let _ = self.send_window_index(pk, addr, slot, 0, true).await;
                }
                last_burst = Instant::now();
            }

            let wait = deadline
                .saturating_duration_since(Instant::now())
                .min(Duration::from_millis(15));
            let Ok(Ok(burst)) =
                tokio::time::timeout(wait, recv_burst(&self.socket, &mut bufs)).await
            else {
                continue;
            };
            for (i, (n, from)) in burst.into_iter().enumerate() {
                let pkt = &bufs[i][..n];
                if let Some(ping) = parse_repair_ping(pkt) {
                    let pong = Pong::from_ping(&ping, &self.keypair);
                    let reply = sign_repair_request(&RepairProtocol::Pong(pong), &self.keypair);
                    let _ = self.socket.send_to(&reply, from).await;
                    let peer_pk = peer_by_addr.get(&from).copied().unwrap_or(ping.from);
                    if authed_set.insert(from) {
                        authed.push((peer_pk, from));
                    }
                    trace!(%from, "answered serve_repair ping challenge");
                    if assembler.last_shred_idx().is_none() {
                        let _ = self.send_window_index(peer_pk, from, slot, 0, true).await;
                    }
                    continue;
                }

                let Ok((shred_bytes, _nonce)) = parse_repair_response(pkt) else {
                    continue;
                };
                let Ok(parsed) = ParsedShred::parse(shred_bytes) else {
                    continue;
                };
                if let Some(&pk) = peer_by_addr.get(&from)
                    && authed_set.insert(from)
                {
                    authed.push((pk, from));
                }
                assembler.ingest(parsed);
            }
        }

        assembler.finalize_pending_fecs();
        if assembler.is_complete() {
            return assembler.assemble();
        }

        Err(P2pError::Timeout(format!(
            "slot {slot} repair ({} shreds collected, last={:?}, authed_peers={})",
            assembler.data_shred_count(),
            assembler.last_shred_idx(),
            authed.len()
        )))
    }
}
