//! UDP ServeRepair client: Ping/Pong auth, multi-peer Merkle shred fetching, FEC recovery, and Alpenglow BlockComponent decoding.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::atomic::{AtomicU32, Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use solana_light_wire::{
    block_component::{BlockComponent, BlockFinalizationCert, BlockMarker, decode_block_component},
    gossip::Pong,
    repair::{
        RepairProtocol, RepairRequestHeader, parse_repair_ping, parse_repair_response,
        sign_repair_request,
    },
    shred::{DataShred, FecSetAssembler, ParsedShred},
    tx::{Entry, RawTransaction},
    types::{Hash, Keypair, Pubkey},
};
use tokio::net::UdpSocket;
use tracing::{debug, trace};

use crate::{P2pError, P2pResult};

const MAX_REPAIR_PEERS: usize = 8;
const PIPELINE_BURST_PER_TICK: usize = 128;
const BURST_INTERVAL: Duration = Duration::from_millis(25);
const INFLIGHT_RESEND_COOLDOWN: Duration = Duration::from_millis(180);

/// Reassembled Solana block decoded directly from Merkle shreds (zero RPC read).
#[derive(Clone, Debug)]
pub struct ReassembledBlock {
    pub slot: u64,
    pub shred_count: usize,
    pub entries: Vec<Entry>,
    /// PoH blockhash (hash of the final Entry in the slot).
    pub blockhash: Option<Hash>,
    /// Alpenglow parent slot from `BlockHeaderV1` / `UpdateParentV1`, if present.
    pub parent_slot: Option<u64>,
    /// Alpenglow parent block ID from `BlockHeaderV1` / `UpdateParentV1`, if present.
    pub parent_block_id: Option<Hash>,
    /// Alpenglow `BlockFooterV1` bank hash, if present.
    pub bank_hash: Option<Hash>,
    /// Alpenglow `BlockFooterV1` validator user agent, if present.
    pub user_agent: Option<String>,
    /// Alpenglow `BlockFooterV1` Votor BLS12-381 finalization certificate, if present.
    pub final_cert: Option<BlockFinalizationCert>,
}

impl ReassembledBlock {
    pub fn transactions(&self) -> impl Iterator<Item = &RawTransaction> {
        self.entries.iter().flat_map(|e| e.transactions.iter())
    }
}

/// UDP client speaking Agave `ServeRepair` to fetch raw Merkle shreds directly from validators.
pub struct RepairClient {
    socket: UdpSocket,
    keypair: Keypair,
    nonce: AtomicU32,
}

impl RepairClient {
    pub async fn bind_ephemeral() -> P2pResult<Self> {
        let socket = UdpSocket::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0)).await?;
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
        let mut buf = vec![0u8; 2048];
        let mut data_by_idx: BTreeMap<u32, DataShred> = BTreeMap::new();
        let mut fec_sets: HashMap<u32, FecSetAssembler> = HashMap::new();
        let mut completed_fecs: HashSet<u32> = HashSet::new();
        let mut in_flight: HashMap<u32, Instant> = HashMap::new();
        let mut authed: Vec<(Pubkey, SocketAddr)> = Vec::new();
        let mut authed_set: HashSet<SocketAddr> = HashSet::new();
        let mut last_shred_idx: Option<u32> = None;
        let mut rr_cursor: usize = 0;

        // Initial probe across all candidate peers (triggers ServeRepair Ping/Pong challenge).
        for &(pk, addr) in &active {
            let _ = self.send_window_index(pk, addr, slot, 0, true).await;
        }
        let mut last_burst = Instant::now();

        while Instant::now() < deadline {
            if let Some(last) = last_shred_idx {
                if (0..=last).all(|i| data_by_idx.contains_key(&i)) {
                    return assemble_block(slot, &data_by_idx);
                }
                if last_burst.elapsed() >= BURST_INTERVAL {
                    let targets = if authed.is_empty() { &active } else { &authed };
                    let now = Instant::now();
                    let mut sent = 0usize;
                    for idx in 0..=last {
                        if sent >= PIPELINE_BURST_PER_TICK {
                            break;
                        }
                        if data_by_idx.contains_key(&idx) {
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
            let Ok(Ok((n, from))) =
                tokio::time::timeout(wait, self.socket.recv_from(&mut buf)).await
            else {
                continue;
            };
            let pkt = &buf[..n];

            if let Some(ping) = parse_repair_ping(pkt) {
                let pong = Pong::from_ping(&ping, &self.keypair);
                let reply = sign_repair_request(&RepairProtocol::Pong(pong), &self.keypair);
                let _ = self.socket.send_to(&reply, from).await;
                let peer_pk = peer_by_addr.get(&from).copied().unwrap_or(ping.from);
                if authed_set.insert(from) {
                    authed.push((peer_pk, from));
                }
                trace!(%from, "answered serve_repair ping challenge");
                if last_shred_idx.is_none() {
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
            ingest_shred(
                slot,
                parsed,
                &mut data_by_idx,
                &mut fec_sets,
                &mut completed_fecs,
                &mut last_shred_idx,
            );
        }

        for (&fec_idx, fec) in &fec_sets {
            if completed_fecs.contains(&fec_idx) {
                continue;
            }
            if let Ok(Some(recovered)) = fec.try_recover() {
                for rd in recovered {
                    if rd.last_in_slot() {
                        last_shred_idx = Some(rd.index);
                    }
                    data_by_idx.insert(rd.index, rd);
                }
            }
        }
        if let Some(last) = last_shred_idx
            && (0..=last).all(|i| data_by_idx.contains_key(&i))
        {
            return assemble_block(slot, &data_by_idx);
        }

        Err(P2pError::Timeout(format!(
            "slot {slot} repair ({} shreds collected, last={last_shred_idx:?}, authed_peers={})",
            data_by_idx.len(),
            authed.len()
        )))
    }
}

fn ingest_shred(
    slot: u64,
    parsed: ParsedShred,
    data_by_idx: &mut BTreeMap<u32, DataShred>,
    fec_sets: &mut HashMap<u32, FecSetAssembler>,
    completed_fecs: &mut HashSet<u32>,
    last_shred_idx: &mut Option<u32>,
) {
    match parsed {
        ParsedShred::Data(d) if d.slot == slot => {
            if d.last_in_slot() {
                *last_shred_idx = Some(d.index);
            }
            let fec_idx = d.fec_set_index;
            data_by_idx.insert(d.index, d.clone());
            if completed_fecs.contains(&fec_idx) {
                return;
            }
            let fec = fec_sets.entry(fec_idx).or_default();
            let _ = fec.insert(ParsedShred::Data(d));
            if let Ok(Some(recovered)) = fec.try_recover() {
                completed_fecs.insert(fec_idx);
                for rd in recovered {
                    if rd.last_in_slot() {
                        *last_shred_idx = Some(rd.index);
                    }
                    data_by_idx.insert(rd.index, rd);
                }
            }
        }
        ParsedShred::Code(c) if c.slot == slot => {
            let fec_idx = c.fec_set_index;
            if completed_fecs.contains(&fec_idx) {
                return;
            }
            let fec = fec_sets.entry(fec_idx).or_default();
            let _ = fec.insert(ParsedShred::Code(c));
            if let Ok(Some(recovered)) = fec.try_recover() {
                completed_fecs.insert(fec_idx);
                for rd in recovered {
                    if rd.last_in_slot() {
                        *last_shred_idx = Some(rd.index);
                    }
                    data_by_idx.insert(rd.index, rd);
                }
            }
        }
        _ => {}
    }
}

fn assemble_block(
    slot: u64,
    data_by_idx: &BTreeMap<u32, DataShred>,
) -> P2pResult<ReassembledBlock> {
    let mut entries = Vec::new();
    let mut segment = Vec::new();
    let mut parent_slot = None;
    let mut parent_block_id = None;
    let mut bank_hash = None;
    let mut user_agent = None;
    let mut final_cert = None;

    for shred in data_by_idx.values() {
        segment.extend_from_slice(&shred.payload);
        if shred.data_complete() && !segment.is_empty() {
            let component = decode_block_component(&segment).inspect_err(|err| {
                debug!(
                    slot,
                    shred_idx = shred.index,
                    flags = format_args!("0x{:02x}", shred.flags),
                    seg_len = segment.len(),
                    prefix = format_args!("{:02x?}", &segment[..segment.len().min(32)]),
                    %err,
                    "block component decode failed"
                );
            })?;
            apply_component(
                component,
                &mut entries,
                &mut parent_slot,
                &mut parent_block_id,
                &mut bank_hash,
                &mut user_agent,
                &mut final_cert,
            );
            segment.clear();
        }
    }
    if !segment.is_empty() {
        apply_component(
            decode_block_component(&segment)?,
            &mut entries,
            &mut parent_slot,
            &mut parent_block_id,
            &mut bank_hash,
            &mut user_agent,
            &mut final_cert,
        );
    }

    let blockhash = entries.last().map(|e| e.hash);
    Ok(ReassembledBlock {
        slot,
        shred_count: data_by_idx.len(),
        entries,
        blockhash,
        parent_slot,
        parent_block_id,
        bank_hash,
        user_agent,
        final_cert,
    })
}

fn apply_component(
    component: BlockComponent,
    entries: &mut Vec<Entry>,
    parent_slot: &mut Option<u64>,
    parent_block_id: &mut Option<Hash>,
    bank_hash: &mut Option<Hash>,
    user_agent: &mut Option<String>,
    final_cert: &mut Option<BlockFinalizationCert>,
) {
    match component {
        BlockComponent::EntryBatch(mut batch) => entries.append(&mut batch),
        BlockComponent::Marker(BlockMarker::BlockHeader(h)) => {
            *parent_slot = Some(h.parent_slot);
            *parent_block_id = Some(h.parent_block_id);
        }
        BlockComponent::Marker(BlockMarker::UpdateParent(u)) => {
            *parent_slot = Some(u.new_parent_slot);
            *parent_block_id = Some(u.new_parent_block_id);
        }
        BlockComponent::Marker(BlockMarker::BlockFooter(f)) => {
            *bank_hash = Some(f.bank_hash);
            *user_agent = Some(f.user_agent);
            if f.block_final_cert.is_some() {
                *final_cert = f.block_final_cert;
            }
        }
        BlockComponent::Marker(_) => {}
    }
}
