//! Lock-free cluster peer topology table populated by Gossip CRDS or RPC bootstrap.

use std::{
    net::{IpAddr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicU16, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use dashmap::DashMap;
use serde::Serialize;
use solana_light_wire::{
    gossip::{ContactInfo, SnapshotHashes, SocketKind},
    types::Pubkey,
};

/// Peer metadata observed in Gossip CRDS.
#[derive(Clone, Debug)]
pub struct PeerRecord {
    pub contact: ContactInfo,
    pub snapshots: Option<SnapshotHashes>,
    pub updated_at: Instant,
}

/// JSON-serializable summary of a discovered cluster node.
#[derive(Clone, Debug, Serialize)]
pub struct PeerSummary {
    pub pubkey: Pubkey,
    pub shred_version: u16,
    pub version: String,
    pub gossip: Option<SocketAddr>,
    pub tpu_quic: Option<SocketAddr>,
    pub tpu_forwards_quic: Option<SocketAddr>,
    pub serve_repair: Option<SocketAddr>,
    pub rpc: Option<SocketAddr>,
    pub rpc_pubsub: Option<SocketAddr>,
    pub tvu: Option<SocketAddr>,
}

/// Thread-safe, lock-free cluster topology table.
#[derive(Clone, Default)]
pub struct ClusterTable {
    peers: Arc<DashMap<Pubkey, PeerRecord>>,
    shred_version: Arc<AtomicU16>,
    observed_slot: Arc<AtomicU64>,
}

impl ClusterTable {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn upsert_contact(&self, contact: ContactInfo) {
        if contact.shred_version != 0 && self.shred_version.load(Ordering::Relaxed) == 0 {
            self.shred_version
                .store(contact.shred_version, Ordering::Relaxed);
        }
        let key = contact.pubkey;
        let now = Instant::now();
        self.peers
            .entry(key)
            .and_modify(|rec| {
                if contact.wallclock >= rec.contact.wallclock {
                    rec.contact = contact.clone();
                    rec.updated_at = now;
                }
            })
            .or_insert_with(|| PeerRecord {
                contact,
                snapshots: None,
                updated_at: now,
            });
    }

    pub fn upsert_snapshots(&self, hashes: SnapshotHashes) {
        let mut max_slot = hashes.full.0;
        for &(slot, _) in &hashes.incremental {
            max_slot = max_slot.max(slot);
        }
        self.record_slot(max_slot);
        if let Some(mut rec) = self.peers.get_mut(&hashes.from) {
            rec.snapshots = Some(hashes);
            rec.updated_at = Instant::now();
        }
    }

    pub fn record_slot(&self, slot: u64) {
        self.observed_slot.fetch_max(slot, Ordering::Relaxed);
    }

    pub fn latest_observed_slot(&self) -> u64 {
        self.observed_slot.load(Ordering::Relaxed)
    }

    pub fn shred_version(&self) -> Option<u16> {
        let v = self.shred_version.load(Ordering::Relaxed);
        (v != 0).then_some(v)
    }

    pub fn set_shred_version(&self, v: u16) {
        if v != 0 {
            self.shred_version.store(v, Ordering::Relaxed);
        }
    }

    pub fn len(&self) -> usize {
        self.peers.len()
    }

    pub fn is_empty(&self) -> bool {
        self.peers.is_empty()
    }

    pub fn get(&self, pubkey: &Pubkey) -> Option<ContactInfo> {
        self.peers.get(pubkey).map(|r| r.contact.clone())
    }

    pub fn tpu_quic(&self, pubkey: &Pubkey) -> Option<SocketAddr> {
        self.peers
            .get(pubkey)
            .and_then(|r| r.contact.socket(SocketKind::TpuQuic))
    }

    pub fn tpu_forwards_quic(&self, pubkey: &Pubkey) -> Option<SocketAddr> {
        self.peers
            .get(pubkey)
            .and_then(|r| r.contact.socket(SocketKind::TpuForwardsQuic))
    }

    pub fn gossip_peers(&self) -> Vec<SocketAddr> {
        self.peers
            .iter()
            .filter_map(|r| r.contact.socket(SocketKind::Gossip))
            .collect()
    }

    pub fn serve_repair_peers(&self) -> Vec<(Pubkey, SocketAddr)> {
        self.peers
            .iter()
            .filter_map(|r| {
                r.contact
                    .socket(SocketKind::ServeRepair)
                    .map(|addr| (*r.key(), addr))
            })
            .collect()
    }

    /// Returns globally routable HTTP RPC endpoints advertised in Gossip, filtering out
    /// loopback, RFC1918 private, link-local (e.g. cloud IMDS), CGNAT, and non-public IPs
    /// to prevent SSRF when `--discover-rpcs` is enabled on public clusters.
    pub fn public_rpc_urls(&self) -> Vec<String> {
        let mut urls: Vec<String> = self
            .peers
            .iter()
            .filter_map(|r| {
                r.contact
                    .socket(SocketKind::Rpc)
                    .filter(|addr| is_public_ip(addr.ip()))
                    .map(|addr| format!("http://{addr}"))
            })
            .collect();
        urls.sort();
        urls.dedup();
        urls
    }

    /// Returns globally routable WebSocket PubSub (`rpc_pubsub`) endpoints advertised in Gossip,
    /// applying the same SSRF public-IP filter as `public_rpc_urls`.
    pub fn public_ws_urls(&self) -> Vec<String> {
        let mut urls: Vec<String> = self
            .peers
            .iter()
            .filter_map(|r| {
                r.contact
                    .socket(SocketKind::RpcPubsub)
                    .filter(|addr| is_public_ip(addr.ip()))
                    .map(|addr| format!("ws://{addr}"))
            })
            .collect();
        urls.sort();
        urls.dedup();
        urls
    }

    pub fn summaries(&self) -> Vec<PeerSummary> {
        let mut out: Vec<PeerSummary> = self
            .peers
            .iter()
            .map(|r| {
                let c = &r.contact;
                PeerSummary {
                    pubkey: c.pubkey,
                    shred_version: c.shred_version,
                    version: format!(
                        "{}.{}.{}",
                        c.version.major, c.version.minor, c.version.patch
                    ),
                    gossip: c.socket(SocketKind::Gossip),
                    tpu_quic: c.socket(SocketKind::TpuQuic),
                    tpu_forwards_quic: c.socket(SocketKind::TpuForwardsQuic),
                    serve_repair: c.socket(SocketKind::ServeRepair),
                    rpc: c.socket(SocketKind::Rpc),
                    rpc_pubsub: c.socket(SocketKind::RpcPubsub),
                    tvu: c.socket(SocketKind::Tvu),
                }
            })
            .collect();
        out.sort_by_key(|p| p.pubkey);
        out
    }

    pub fn prune_stale(&self, max_age: Duration) -> usize {
        let before = self.peers.len();
        self.peers.retain(|_, v| v.updated_at.elapsed() <= max_age);
        before.saturating_sub(self.peers.len())
    }
}

fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            !v4.is_private()
                && !v4.is_loopback()
                && !v4.is_link_local()
                && !v4.is_broadcast()
                && !v4.is_documentation()
                && !v4.is_unspecified()
                && !v4.is_multicast()
                && !(v4.octets()[0] == 100 && (v4.octets()[1] & 0b1100_0000) == 64)
        }
        IpAddr::V6(v6) => {
            if let Some(mapped) = v6.to_ipv4_mapped() {
                return is_public_ip(IpAddr::V4(mapped));
            }
            !v6.is_loopback()
                && !v6.is_unspecified()
                && !v6.is_multicast()
                && (v6.segments()[0] & 0xfe00) != 0xfc00
                && (v6.segments()[0] & 0xffc0) != 0xfe80
        }
    }
}
