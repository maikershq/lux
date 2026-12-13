//! UDP ServeRepair client: Ping/Pong auth, Merkle shred fetching, FEC recovery, and Entry decoding.

use std::{
    collections::{BTreeMap, HashMap},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::atomic::{AtomicU32, Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use solana_light_wire::{
    gossip::Pong,
    repair::{
        RepairProtocol, RepairRequestHeader, parse_repair_ping, parse_repair_response,
        sign_repair_request,
    },
    shred::{DataShred, FecSetAssembler, ParsedShred},
    tx::{Entry, RawTransaction, decode_entries},
    types::{Hash, Keypair, Pubkey},
};
use tokio::net::UdpSocket;
use tracing::trace;

use crate::{P2pError, P2pResult};

/// Reassembled Solana block decoded directly from Merkle shreds (zero RPC read).
#[derive(Clone, Debug)]
pub struct ReassembledBlock {
    pub slot: u64,
    pub shred_count: usize,
    pub entries: Vec<Entry>,
    /// PoH blockhash (hash of the final Entry in the slot).
    pub blockhash: Option<Hash>,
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

    /// Fetches all shreds of `slot` from `peer_addr`, handles Ping/Pong auth + FEC recovery, and decodes Entries.
    pub async fn fetch_slot_block(
        &self,
        peer_id: Pubkey,
        peer_addr: SocketAddr,
        slot: u64,
        timeout: Duration,
    ) -> P2pResult<ReassembledBlock> {
        let deadline = Instant::now() + timeout;
        let mut buf = vec![0u8; 2048];
        let mut data_by_idx: BTreeMap<u32, DataShred> = BTreeMap::new();
        let mut fec_sets: HashMap<u32, FecSetAssembler> = HashMap::new();
        let mut last_shred_idx: Option<u32> = None;

        // Probe highest shred in slot first (also triggers ServeRepair Ping/Pong challenge).
        self.send_window_index(peer_id, peer_addr, slot, 0, true)
            .await?;

        let mut last_request_burst = Instant::now() - Duration::from_secs(1);

        while Instant::now() < deadline {
            if let Some(last) = last_shred_idx {
                let missing: Vec<u32> = (0..=last)
                    .filter(|idx| !data_by_idx.contains_key(idx))
                    .collect();
                if missing.is_empty() {
                    return assemble_block(slot, &data_by_idx);
                }
                if last_request_burst.elapsed() >= Duration::from_millis(80) {
                    for &idx in missing.iter().take(64) {
                        self.send_window_index(peer_id, peer_addr, slot, u64::from(idx), false)
                            .await?;
                    }
                    last_request_burst = Instant::now();
                }
            } else if last_request_burst.elapsed() >= Duration::from_millis(120) {
                self.send_window_index(peer_id, peer_addr, slot, 0, true)
                    .await?;
                last_request_burst = Instant::now();
            }

            let wait = deadline
                .saturating_duration_since(Instant::now())
                .min(Duration::from_millis(80));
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
                trace!(%from, "answered serve_repair ping challenge");
                // Immediately re-probe after auth Pong.
                self.send_window_index(peer_id, peer_addr, slot, 0, true)
                    .await?;
                last_request_burst = Instant::now();
                continue;
            }

            let Ok((shred_bytes, _nonce)) = parse_repair_response(pkt) else {
                continue;
            };
            let Ok(parsed) = ParsedShred::parse(shred_bytes) else {
                continue;
            };
            match parsed {
                ParsedShred::Data(d) if d.slot == slot => {
                    if d.last_in_slot() {
                        last_shred_idx = Some(d.index);
                    }
                    let fec_idx = d.fec_set_index;
                    data_by_idx.insert(d.index, d.clone());
                    let fec = fec_sets.entry(fec_idx).or_default();
                    let _ = fec.insert(ParsedShred::Data(d));
                    if let Ok(Some(recovered)) = fec.try_recover() {
                        for rd in recovered {
                            if rd.last_in_slot() {
                                last_shred_idx = Some(rd.index);
                            }
                            data_by_idx.insert(rd.index, rd);
                        }
                    }
                }
                ParsedShred::Code(c) if c.slot == slot => {
                    let fec_idx = c.fec_set_index;
                    let fec = fec_sets.entry(fec_idx).or_default();
                    let _ = fec.insert(ParsedShred::Code(c));
                    if let Ok(Some(recovered)) = fec.try_recover() {
                        for rd in recovered {
                            if rd.last_in_slot() {
                                last_shred_idx = Some(rd.index);
                            }
                            data_by_idx.insert(rd.index, rd);
                        }
                    }
                }
                _ => {}
            }
        }

        // Try FEC recovery one final time before giving up.
        for fec in fec_sets.values() {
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
            "slot {slot} repair ({} shreds collected, last={last_shred_idx:?})",
            data_by_idx.len()
        )))
    }
}

fn assemble_block(
    slot: u64,
    data_by_idx: &BTreeMap<u32, DataShred>,
) -> P2pResult<ReassembledBlock> {
    let mut entries = Vec::new();
    let mut segment = Vec::new();
    for shred in data_by_idx.values() {
        segment.extend_from_slice(&shred.payload);
        if shred.data_complete() && !segment.is_empty() {
            let mut decoded = decode_entries(&segment)?;
            entries.append(&mut decoded);
            segment.clear();
        }
    }
    if !segment.is_empty() {
        let mut decoded = decode_entries(&segment)?;
        entries.append(&mut decoded);
    }
    let blockhash = entries.last().map(|e| e.hash);
    Ok(ReassembledBlock {
        slot,
        shred_count: data_by_idx.len(),
        entries,
        blockhash,
    })
}
