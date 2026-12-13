//! Slot-aware bounded account cache and atomic read-plane metrics.

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use dashmap::DashMap;
use serde::Serialize;
use solana_light_wire::types::Pubkey;

use crate::{AccountData, Commitment, DataSlice};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct CacheKey {
    pub pubkey: Pubkey,
    pub slice: Option<DataSlice>,
    pub commitment: Commitment,
}

#[derive(Clone, Debug)]
pub struct CachedAccount {
    pub value: Option<AccountData>,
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
    pub rpc_calls: AtomicU64,
    pub rpc_errors: AtomicU64,
}

#[derive(Clone, Debug, Serialize)]
pub struct ReadMetricsSnapshot {
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub cache_entries: usize,
    pub hit_rate: f64,
    pub coalesced_requests: u64,
    pub coalesced_batches: u64,
    pub avg_batch_size: f64,
    pub ws_slot_updates: u64,
    pub ws_account_updates: u64,
    pub hedged_wins: u64,
    pub rpc_calls: u64,
    pub rpc_errors: u64,
    pub current_slot: u64,
}

/// Lock-free slot-aware account cache with TTL and bounded capacity.
#[derive(Clone)]
pub struct AccountCache {
    entries: Arc<DashMap<CacheKey, CachedAccount>>,
    capacity: usize,
    ttl: Duration,
    metrics: Arc<ReadMetrics>,
}

impl AccountCache {
    pub fn new(capacity: usize, ttl: Duration, metrics: Arc<ReadMetrics>) -> Self {
        Self {
            entries: Arc::new(DashMap::with_capacity(capacity.min(4096))),
            capacity: capacity.max(64),
            ttl,
            metrics,
        }
    }

    pub fn get(&self, key: &CacheKey, min_slot: Option<u64>) -> Option<(Option<AccountData>, u64)> {
        if let Some(entry) = self.entries.get(key) {
            let fresh = entry.inserted_at.elapsed() <= self.ttl;
            let slot_ok = min_slot.is_none_or(|min| entry.slot >= min);
            if fresh && slot_ok {
                self.metrics.cache_hits.fetch_add(1, Ordering::Relaxed);
                return Some((entry.value.clone(), entry.slot));
            }
        }
        self.metrics.cache_misses.fetch_add(1, Ordering::Relaxed);
        None
    }

    pub fn upsert(&self, key: CacheKey, value: Option<AccountData>, slot: u64) {
        if self.entries.len() >= self.capacity {
            self.evict_stale_or_oldest();
        }
        let now = Instant::now();
        self.entries
            .entry(key)
            .and_modify(|existing| {
                if slot >= existing.slot || existing.inserted_at.elapsed() > self.ttl {
                    existing.value = value.clone();
                    existing.slot = slot;
                    existing.inserted_at = now;
                }
            })
            .or_insert(CachedAccount {
                value,
                slot,
                inserted_at: now,
            });
    }

    /// Applies a live WebSocket account notification directly into the cache and invalidates stale slices.
    pub fn upsert_from_ws(
        &self,
        pubkey: Pubkey,
        commitment: Commitment,
        value: Option<AccountData>,
        slot: u64,
    ) {
        self.entries
            .retain(|k, _| !(k.pubkey == pubkey && k.slice.is_some()));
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
        self.entries.retain(|k, _| k.pubkey != *pubkey);
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn evict_stale_or_oldest(&self) {
        let ttl = self.ttl;
        self.entries.retain(|_, v| v.inserted_at.elapsed() <= ttl);
        if self.entries.len() < self.capacity {
            return;
        }
        // Drop roughly 1/8th of entries when still full to keep eviction amortized O(1).
        let to_drop = (self.capacity / 8).max(1);
        let keys: Vec<CacheKey> = self
            .entries
            .iter()
            .take(to_drop)
            .map(|r| *r.key())
            .collect();
        for k in keys {
            self.entries.remove(&k);
        }
    }
}
