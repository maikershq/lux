//! Slot-aware SIEVE account cache (byte-weighted, `Arc` zero-copy, local slicing, O(1) WS invalidation).

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use dashmap::DashMap;
use lux_wire::types::Pubkey;
use serde::Serialize;

use crate::{AccountData, Commitment, DataSlice, sieve::SieveCache};

/// Default upper bound on cached account payload bytes (`16 MiB`, protects `~20 MiB` RSS budget).
pub const DEFAULT_CACHE_MAX_BYTES: usize = 16 * 1024 * 1024;
const ENTRY_OVERHEAD_BYTES: usize = 160;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct CacheKey {
    pub pubkey: Pubkey,
    pub slice: Option<DataSlice>,
    pub commitment: Commitment,
}

#[derive(Clone, Debug)]
pub struct CachedAccount {
    pub value: Option<Arc<AccountData>>,
    pub slot: u64,
    pub inserted_at: Instant,
}

/// Atomic counters tracking read-optimization efficiency.
#[derive(Default)]
pub struct ReadMetrics {
    pub cache_hits: AtomicU64,
    pub cache_misses: AtomicU64,
    pub coalesced_requests: AtomicU64,
    pub coalesced_batches: AtomicU64,
    pub ws_slot_updates: AtomicU64,
    pub ws_account_updates: AtomicU64,
    pub hedged_wins: AtomicU64,
    pub hedged_dispatches: AtomicU64,
    pub equivocations_slashed: AtomicU64,
    pub rpc_calls: AtomicU64,
    pub rpc_errors: AtomicU64,
}

#[derive(Clone, Debug, Serialize)]
pub struct ReadMetricsSnapshot {
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub cache_entries: usize,
    pub cache_bytes: u64,
    pub hit_rate: f64,
    pub coalesced_requests: u64,
    pub coalesced_batches: u64,
    pub avg_batch_size: f64,
    pub ws_slot_updates: u64,
    pub ws_account_updates: u64,
    pub hedged_wins: u64,
    pub equivocations_slashed: u64,
    pub rpc_calls: u64,
    pub rpc_errors: u64,
    pub current_slot: u64,
}

impl ReadMetrics {
    pub fn snapshot(
        &self,
        cache_entries: usize,
        cache_bytes: u64,
        current_slot: u64,
    ) -> ReadMetricsSnapshot {
        let hits = self.cache_hits.load(Ordering::Relaxed);
        let misses = self.cache_misses.load(Ordering::Relaxed);
        let total = hits + misses;
        let coal_reqs = self.coalesced_requests.load(Ordering::Relaxed);
        let coal_batches = self.coalesced_batches.load(Ordering::Relaxed);
        ReadMetricsSnapshot {
            cache_hits: hits,
            cache_misses: misses,
            cache_entries,
            cache_bytes,
            hit_rate: if total == 0 {
                0.0
            } else {
                hits as f64 / total as f64
            },
            coalesced_requests: coal_reqs,
            coalesced_batches: coal_batches,
            avg_batch_size: if coal_batches == 0 {
                0.0
            } else {
                coal_reqs as f64 / coal_batches as f64
            },
            ws_slot_updates: self.ws_slot_updates.load(Ordering::Relaxed),
            ws_account_updates: self.ws_account_updates.load(Ordering::Relaxed),
            hedged_wins: self.hedged_wins.load(Ordering::Relaxed),
            equivocations_slashed: self.equivocations_slashed.load(Ordering::Relaxed),
            rpc_calls: self.rpc_calls.load(Ordering::Relaxed),
            rpc_errors: self.rpc_errors.load(Ordering::Relaxed),
            current_slot,
        }
    }
}

/// Lock-free-hit SIEVE slot-aware account cache with TTL, byte budget, local slicing, and O(1) WS index.
#[derive(Clone)]
pub struct AccountCache {
    entries: Arc<SieveCache<CacheKey, CachedAccount>>,
    pubkey_index: Arc<DashMap<Pubkey, Vec<CacheKey>>>,
    ttl: Duration,
    metrics: Arc<ReadMetrics>,
}

impl AccountCache {
    pub fn new(capacity: usize, ttl: Duration, metrics: Arc<ReadMetrics>) -> Self {
        Self::with_max_bytes(capacity, DEFAULT_CACHE_MAX_BYTES, ttl, metrics)
    }

    pub fn with_max_bytes(
        capacity: usize,
        max_bytes: usize,
        ttl: Duration,
        metrics: Arc<ReadMetrics>,
    ) -> Self {
        Self {
            entries: Arc::new(SieveCache::new(capacity, max_bytes)),
            pubkey_index: Arc::new(DashMap::with_capacity(capacity.min(4096))),
            ttl,
            metrics,
        }
    }

    /// Fetches cached account (or slices a cached full account locally with 0 RPC calls).
    pub fn get(&self, key: &CacheKey, min_slot: Option<u64>) -> Option<(Option<AccountData>, u64)> {
        if let Some(hit) = self.get_exact(key, min_slot) {
            self.metrics.cache_hits.fetch_add(1, Ordering::Relaxed);
            return Some(hit);
        }
        // Local slice optimization: serve any `dataSlice` (including `{0, 0}` balances) from a
        // fresh cached full account without touching upstream RPC.
        if let Some(slice) = key.slice {
            let full_key = CacheKey {
                pubkey: key.pubkey,
                slice: None,
                commitment: key.commitment,
            };
            if let Some((full_val, slot)) = self.get_exact_arc(&full_key, min_slot) {
                let sliced = full_val.map(|acc| slice_account(&acc, slice));
                self.metrics.cache_hits.fetch_add(1, Ordering::Relaxed);
                return Some((sliced, slot));
            }
        }
        self.metrics.cache_misses.fetch_add(1, Ordering::Relaxed);
        None
    }

    fn get_exact(
        &self,
        key: &CacheKey,
        min_slot: Option<u64>,
    ) -> Option<(Option<AccountData>, u64)> {
        self.get_exact_arc(key, min_slot)
            .map(|(v, slot)| (v.map(|a| (*a).clone()), slot))
    }

    fn get_exact_arc(
        &self,
        key: &CacheKey,
        min_slot: Option<u64>,
    ) -> Option<(Option<Arc<AccountData>>, u64)> {
        let ttl = self.ttl;
        self.entries
            .get_with(key, |entry| {
                let fresh = entry.inserted_at.elapsed() <= ttl;
                let slot_ok = min_slot.is_none_or(|min| entry.slot >= min);
                if fresh && slot_ok {
                    Some((entry.value.clone(), entry.slot))
                } else {
                    None
                }
            })
            .flatten()
    }

    pub fn upsert(&self, key: CacheKey, value: Option<AccountData>, slot: u64) {
        let now = Instant::now();
        let weight = ENTRY_OVERHEAD_BYTES + value.as_ref().map_or(0, |a| a.data.len());
        let arc_val = value.map(Arc::new);
        let ttl = self.ttl;
        let evicted = self.entries.upsert(
            key,
            CachedAccount {
                value: arc_val,
                slot,
                inserted_at: now,
            },
            weight,
            |existing| slot >= existing.slot || existing.inserted_at.elapsed() > ttl,
        );
        self.index_insert(key);
        for ek in evicted {
            self.index_remove(&ek);
        }
    }

    /// Applies a live WebSocket account notification directly into the cache and invalidates
    /// stale sliced views in O(slices_for_pubkey) instead of scanning all cache shards.
    pub fn upsert_from_ws(
        &self,
        pubkey: Pubkey,
        commitment: Commitment,
        value: Option<AccountData>,
        slot: u64,
    ) {
        let stale_slices: Vec<CacheKey> = self
            .pubkey_index
            .get(&pubkey)
            .map(|keys| keys.iter().copied().filter(|k| k.slice.is_some()).collect())
            .unwrap_or_default();
        for k in stale_slices {
            self.entries.remove(&k);
            self.index_remove(&k);
        }
        let key = CacheKey {
            pubkey,
            slice: None,
            commitment,
        };
        self.upsert(key, value, slot);
        self.metrics
            .ws_account_updates
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn invalidate_pubkey(&self, pubkey: &Pubkey) {
        if let Some((_, keys)) = self.pubkey_index.remove(pubkey) {
            for k in keys {
                self.entries.remove(&k);
            }
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn bytes_used(&self) -> u64 {
        self.entries.bytes_used()
    }

    fn index_insert(&self, key: CacheKey) {
        let mut entry = self.pubkey_index.entry(key.pubkey).or_default();
        if !entry.contains(&key) {
            entry.push(key);
        }
    }

    fn index_remove(&self, key: &CacheKey) {
        let mut remove_bucket = false;
        if let Some(mut entry) = self.pubkey_index.get_mut(&key.pubkey) {
            entry.retain(|k| k != key);
            remove_bucket = entry.is_empty();
        }
        if remove_bucket {
            self.pubkey_index
                .remove_if(&key.pubkey, |_, v| v.is_empty());
        }
    }
}

fn slice_account(acc: &AccountData, slice: DataSlice) -> AccountData {
    let start = slice.offset.min(acc.data.len());
    let end = start.saturating_add(slice.length).min(acc.data.len());
    AccountData {
        lamports: acc.lamports,
        owner: acc.owner,
        executable: acc.executable,
        rent_epoch: acc.rent_epoch,
        space: acc.space,
        data: acc.data[start..end].to_vec(),
    }
}
