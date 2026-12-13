//! Epoch leader schedule tracker and TPU socket resolver (Gossip primary + RPC bootstrap fallback).

use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, RwLock},
};

use serde::Serialize;
use solana_light_p2p::table::ClusterTable;
use solana_light_read::{Commitment, engine::ReadEngine};
use solana_light_wire::{
    gossip::{ContactInfo, SocketKind, Version},
    types::Pubkey,
};

use crate::TpuResult;

#[derive(Clone, Debug, Default)]
struct EpochSchedule {
    epoch: u64,
    first_slot: u64,
    slot_leaders: Vec<Option<Pubkey>>,
}

/// Summary of an upcoming leader and its resolved TPU QUIC endpoint.
#[derive(Clone, Debug, Serialize)]
pub struct LeaderTarget {
    pub pubkey: Pubkey,
    pub tpu_quic: Option<SocketAddr>,
    pub tpu_forwards_quic: Option<SocketAddr>,
}

/// Tracks the current epoch's slot -> leader schedule (1 RPC sync per ~2-day epoch).
#[derive(Clone, Default)]
pub struct LeaderScheduleTracker {
    state: Arc<RwLock<EpochSchedule>>,
}

impl LeaderScheduleTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn load_schedule(
        &self,
        epoch: u64,
        first_slot: u64,
        slots_in_epoch: u64,
        by_leader: &HashMap<Pubkey, Vec<usize>>,
    ) {
        let len = usize::try_from(slots_in_epoch).unwrap_or(0);
        let mut slot_leaders = vec![None; len];
        for (&leader, indices) in by_leader {
            for &idx in indices {
                if idx < slot_leaders.len() {
                    slot_leaders[idx] = Some(leader);
                }
            }
        }
        *self.state.write().expect("schedule lock") = EpochSchedule {
            epoch,
            first_slot,
            slot_leaders,
        };
    }

    pub fn current_epoch(&self) -> Option<u64> {
        let st = self.state.read().expect("schedule lock");
        (!st.slot_leaders.is_empty()).then_some(st.epoch)
    }

    /// Refreshes epoch schedule via `getEpochInfo` + `getLeaderSchedule`, and seeds `ClusterTable`
    /// from `getClusterNodes` when Gossip is unavailable (e.g. behind strict NAT/UDP firewall).
    pub async fn refresh_from_rpc(
        &self,
        read: &ReadEngine,
        table: &ClusterTable,
    ) -> TpuResult<u64> {
        let info = read.get_epoch_info(Commitment::Processed).await?;
        let first_slot = info.absolute_slot.saturating_sub(info.slot_index);

        let needs_schedule = {
            let st = self.state.read().expect("schedule lock");
            st.slot_leaders.is_empty() || st.epoch != info.epoch
        };
        if needs_schedule {
            let sched = read.get_leader_schedule(Some(info.absolute_slot)).await?;
            self.load_schedule(info.epoch, first_slot, info.slots_in_epoch, &sched);
        }

        // Seed ClusterTable from RPC getClusterNodes if gossip has not populated peers yet.
        if table.is_empty()
            && let Ok(nodes) = read.get_cluster_nodes().await
        {
            for n in nodes {
                let version = n
                    .version
                    .as_deref()
                    .and_then(parse_semver_version)
                    .unwrap_or_default();
                let mut ci = ContactInfo::new(n.pubkey, 0, n.shred_version.unwrap_or(0), version);
                if let Some(s) = n.gossip.and_then(|v| v.parse().ok()) {
                    ci.set_socket(SocketKind::Gossip, s);
                }
                if let Some(s) = n.tpu_quic.and_then(|v| v.parse().ok()) {
                    ci.set_socket(SocketKind::TpuQuic, s);
                }
                if let Some(s) = n.tpu_forwards_quic.and_then(|v| v.parse().ok()) {
                    ci.set_socket(SocketKind::TpuForwardsQuic, s);
                }
                if let Some(s) = n.serve_repair.and_then(|v| v.parse().ok()) {
                    ci.set_socket(SocketKind::ServeRepair, s);
                }
                if let Some(s) = n.rpc.and_then(|v| v.parse().ok()) {
                    ci.set_socket(SocketKind::Rpc, s);
                }
                table.upsert_contact(ci);
            }
        }
        Ok(info.absolute_slot)
    }

    /// Returns up to `fanout` unique consecutive leaders starting at `current_slot`.
    pub fn upcoming_leaders(&self, current_slot: u64, fanout: usize) -> Vec<Pubkey> {
        let st = self.state.read().expect("schedule lock");
        if st.slot_leaders.is_empty() || fanout == 0 {
            return Vec::new();
        }
        let start_idx = current_slot.saturating_sub(st.first_slot) as usize;
        let len = st.slot_leaders.len();
        let mut out = Vec::with_capacity(fanout);

        for offset in 0..(fanout * 8).min(len) {
            let idx = (start_idx + offset) % len;
            if let Some(pk) = st.slot_leaders[idx]
                && !out.contains(&pk)
            {
                out.push(pk);
                if out.len() >= fanout {
                    break;
                }
            }
        }
        out
    }

    /// Resolves upcoming leaders against `ClusterTable` into TPU QUIC targets.
    pub fn resolve_targets(
        &self,
        current_slot: u64,
        fanout: usize,
        table: &ClusterTable,
    ) -> Vec<LeaderTarget> {
        self.upcoming_leaders(current_slot, fanout)
            .into_iter()
            .map(|pubkey| LeaderTarget {
                pubkey,
                tpu_quic: table.tpu_quic(&pubkey),
                tpu_forwards_quic: table.tpu_forwards_quic(&pubkey),
            })
            .collect()
    }
}

fn parse_semver_version(s: &str) -> Option<Version> {
    let mut parts = s.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch_part = parts.next()?.split('-').next()?;
    let patch = patch_part.parse().ok()?;
    Some(Version::new(major, minor, patch))
}
