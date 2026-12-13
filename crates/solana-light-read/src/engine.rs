//! High-level ReadEngine combining cache, coalescer, hedged RPC router, WS invalidator, and shred blockhash hook.

use std::{
    collections::HashMap,
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use solana_light_wire::types::{Hash, Pubkey, Signature};

pub use crate::rpc_meta::{EpochInfo, RpcClusterNode, VatActiveSetRankMap};
use crate::{
    AccountData, Commitment, DataSlice, ReadError, ReadOptions, ReadResult,
    cache::{AccountCache, CacheKey, ReadMetrics, ReadMetricsSnapshot},
    coalescer::{AccountCoalescer, MAX_MULTIPLE_ACCOUNTS_BATCH, fetch_multiple_accounts_raw},
    router::{EndpointSnapshot, HedgedRpcRouter},
    rpc_meta::{
        fetch_cluster_nodes, fetch_epoch_info, fetch_leader_schedule, fetch_signature_statuses,
        fetch_signature_statuses_with_options, fetch_vat_active_set_rank_map,
    },
    ws::WsInvalidator,
};

#[derive(Clone, Debug)]
pub struct ReadConfig {
    pub rpc_urls: Vec<String>,
    pub ws_url: Option<String>,
    pub cache_capacity: usize,
    pub cache_ttl: Duration,
    pub coalesce_window: Duration,
    pub rpc_timeout: Duration,
    pub hedge_after: Duration,
    pub blockhash_ttl: Duration,
    pub default_commitment: Commitment,
    /// Number of agreeing independent RPC endpoints required for account reads (`1` = hedged single, `>=2` = anti-spoof quorum).
    pub quorum: usize,
}

impl Default for ReadConfig {
    fn default() -> Self {
        Self {
            rpc_urls: Vec::new(),
            ws_url: None,
            cache_capacity: 16_384,
            cache_ttl: Duration::from_secs(2),
            coalesce_window: Duration::from_millis(2),
            rpc_timeout: Duration::from_secs(6),
            hedge_after: Duration::from_millis(35),
            blockhash_ttl: Duration::from_secs(2),
            default_commitment: Commitment::Confirmed,
            quorum: 1,
        }
    }
}

#[derive(Clone, Debug)]
struct CachedBlockhash {
    blockhash: Hash,
    last_valid_block_height: u64,
    slot: u64,
    updated_at: Instant,
}

/// Unified read-optimized Solana client engine (cheaply cloneable via `Arc`).
#[derive(Clone)]
pub struct ReadEngine {
    router: HedgedRpcRouter,
    cache: AccountCache,
    coalescer: AccountCoalescer,
    ws: Arc<RwLock<Option<WsInvalidator>>>,
    default_commitment: Commitment,
    quorum: usize,
    current_slot: Arc<AtomicU64>,
    blockhash_cache: Arc<RwLock<Option<CachedBlockhash>>>,
    blockhash_ttl: Duration,
    metrics: Arc<ReadMetrics>,
}

impl ReadEngine {
    pub fn new(config: ReadConfig) -> ReadResult<Self> {
        let quorum = config.quorum.max(1);
        let metrics = Arc::new(ReadMetrics::default());
        let router = HedgedRpcRouter::new(
            config.rpc_urls,
            config.rpc_timeout,
            config.hedge_after,
            metrics.clone(),
        )?;
        let cache = AccountCache::new(config.cache_capacity, config.cache_ttl, metrics.clone());
        let coalescer = AccountCoalescer::spawn(
            router.clone(),
            cache.clone(),
            metrics.clone(),
            config.coalesce_window,
            quorum,
        );
        let current_slot = Arc::new(AtomicU64::new(0));
        let ws = config.ws_url.map(|url| {
            WsInvalidator::spawn(
                url,
                config.default_commitment,
                cache.clone(),
                current_slot.clone(),
                metrics.clone(),
            )
        });

        Ok(Self {
            router,
            cache,
            coalescer,
            ws: Arc::new(RwLock::new(ws)),
            default_commitment: config.default_commitment,
            quorum,
            current_slot,
            blockhash_cache: Arc::new(RwLock::new(None)),
            blockhash_ttl: config.blockhash_ttl,
            metrics,
        })
    }

    pub fn add_rpc_endpoints(&self, urls: &[String]) {
        self.router.add_endpoints(urls);
    }

    pub fn add_verified_rpc_endpoints(&self, peers: &[(String, f64)]) {
        self.router.add_verified_endpoints(peers);
    }

    pub fn endpoint_count(&self) -> usize {
        self.router.endpoint_count()
    }

    pub const fn quorum(&self) -> usize {
        self.quorum
    }

    pub fn has_ws(&self) -> bool {
        self.ws.read().expect("ws lock").is_some()
    }

    /// Dynamically attaches a WebSocket PubSub invalidator (e.g. discovered from Gossip in `--p2p-pool` mode).
    pub fn attach_ws(&self, ws_url: String) {
        let mut guard = self.ws.write().expect("ws lock");
        if guard.is_none() && !ws_url.is_empty() {
            *guard = Some(WsInvalidator::spawn(
                ws_url,
                self.default_commitment,
                self.cache.clone(),
                self.current_slot.clone(),
                self.metrics.clone(),
            ));
        }
    }

    pub fn watch_account(&self, pubkey: Pubkey) {
        if let Some(ws) = self.ws.read().expect("ws lock").as_ref() {
            ws.watch_account(pubkey);
        }
    }

    /// Feeds a zero-RPC PoH blockhash decoded directly from P2P shreds.
    pub fn update_blockhash_from_shred(&self, blockhash: Hash, slot: u64) {
        self.current_slot.fetch_max(slot, Ordering::Relaxed);
        let mut guard = self.blockhash_cache.write().expect("bh lock");
        let should_update = guard.as_ref().is_none_or(|c| slot >= c.slot);
        if should_update {
            *guard = Some(CachedBlockhash {
                blockhash,
                last_valid_block_height: 0,
                slot,
                updated_at: Instant::now(),
            });
        }
    }

    pub async fn get_account(
        &self,
        pubkey: Pubkey,
        opts: ReadOptions,
    ) -> ReadResult<(Option<AccountData>, u64)> {
        let key = CacheKey {
            pubkey,
            slice: opts.data_slice,
            commitment: opts.commitment,
        };
        if !opts.bypass_cache
            && let Some(hit) = self.cache.get(&key, opts.min_context_slot)
        {
            return Ok(hit);
        }
        let (acc, slot) = self.coalescer.fetch(pubkey, opts).await?;
        self.current_slot.fetch_max(slot, Ordering::Relaxed);
        Ok((acc, slot))
    }

    /// Reads N accounts: serves cache hits locally and batches only misses into 100-key `base64+zstd` calls.
    pub async fn get_multiple_accounts(
        &self,
        pubkeys: &[Pubkey],
        opts: ReadOptions,
    ) -> ReadResult<(Vec<Option<AccountData>>, u64)> {
        let mut results: Vec<Option<Option<AccountData>>> = vec![None; pubkeys.len()];
        let mut misses: Vec<(usize, Pubkey)> = Vec::new();
        let mut max_slot = 0u64;

        for (i, &pk) in pubkeys.iter().enumerate() {
            let key = CacheKey {
                pubkey: pk,
                slice: opts.data_slice,
                commitment: opts.commitment,
            };
            if !opts.bypass_cache
                && let Some((val, slot)) = self.cache.get(&key, opts.min_context_slot)
            {
                max_slot = max_slot.max(slot);
                results[i] = Some(val);
            } else {
                misses.push((i, pk));
            }
        }

        for chunk in misses.chunks(MAX_MULTIPLE_ACCOUNTS_BATCH) {
            let chunk_keys: Vec<Pubkey> = chunk.iter().map(|&(_, pk)| pk).collect();
            let (fetched, slot) =
                fetch_multiple_accounts_raw(&self.router, &chunk_keys, opts, self.quorum).await?;
            max_slot = max_slot.max(slot);
            self.current_slot.fetch_max(slot, Ordering::Relaxed);
            for ((orig_idx, pk), acc) in chunk.iter().zip(fetched) {
                self.cache.upsert(
                    CacheKey {
                        pubkey: *pk,
                        slice: opts.data_slice,
                        commitment: opts.commitment,
                    },
                    acc.clone(),
                    slot,
                );
                results[*orig_idx] = Some(acc);
            }
        }

        Ok((results.into_iter().map(Option::unwrap).collect(), max_slot))
    }

    /// Ultra-light balance read using `dataSlice { offset: 0, length: 0 }` (0 data bytes over wire).
    pub async fn get_balance(
        &self,
        pubkey: Pubkey,
        commitment: Commitment,
    ) -> ReadResult<(u64, u64)> {
        let opts = ReadOptions {
            commitment,
            data_slice: Some(DataSlice {
                offset: 0,
                length: 0,
            }),
            ..ReadOptions::default()
        };
        let (acc, slot) = self.get_account(pubkey, opts).await?;
        Ok((acc.map_or(0, |a| a.lamports), slot))
    }

    pub async fn get_slot(&self, commitment: Commitment) -> ReadResult<u64> {
        let ws_slot = self.current_slot.load(Ordering::Relaxed);
        if self.has_ws() && ws_slot > 0 && self.metrics.ws_slot_updates.load(Ordering::Relaxed) > 0
        {
            return Ok(ws_slot);
        }
        let val = self
            .router
            .call("getSlot", json!([{ "commitment": commitment.as_str() }]))
            .await?;
        let slot = val
            .as_u64()
            .ok_or_else(|| ReadError::Decode("invalid getSlot result".into()))?;
        self.current_slot.fetch_max(slot, Ordering::Relaxed);
        Ok(slot)
    }

    pub async fn get_latest_blockhash(
        &self,
        commitment: Commitment,
    ) -> ReadResult<(Hash, u64, u64)> {
        if let Some(cached) = self.blockhash_cache.read().expect("bh lock").clone()
            && cached.updated_at.elapsed() <= self.blockhash_ttl
        {
            return Ok((
                cached.blockhash,
                cached.last_valid_block_height,
                cached.slot,
            ));
        }
        let val = self
            .router
            .call(
                "getLatestBlockhash",
                json!([{ "commitment": commitment.as_str() }]),
            )
            .await?;
        let slot = val
            .pointer("/context/slot")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let bh_str = val
            .pointer("/value/blockhash")
            .and_then(Value::as_str)
            .ok_or_else(|| ReadError::Decode("missing blockhash".into()))?;
        let bh: Hash = bh_str
            .parse()
            .map_err(|e| ReadError::Decode(format!("invalid blockhash: {e}")))?;
        let height = val
            .pointer("/value/lastValidBlockHeight")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        self.current_slot.fetch_max(slot, Ordering::Relaxed);
        *self.blockhash_cache.write().expect("bh lock") = Some(CachedBlockhash {
            blockhash: bh,
            last_valid_block_height: height,
            slot,
            updated_at: Instant::now(),
        });
        Ok((bh, height, slot))
    }

    pub async fn get_epoch_info(&self, commitment: Commitment) -> ReadResult<EpochInfo> {
        fetch_epoch_info(&self.router, commitment).await
    }

    pub async fn get_leader_schedule(
        &self,
        slot: Option<u64>,
    ) -> ReadResult<HashMap<Pubkey, Vec<usize>>> {
        fetch_leader_schedule(&self.router, slot).await
    }

    pub async fn get_cluster_nodes(&self) -> ReadResult<Vec<RpcClusterNode>> {
        fetch_cluster_nodes(&self.router).await
    }

    pub async fn get_signature_statuses(
        &self,
        signatures: &[Signature],
    ) -> ReadResult<Vec<Option<Value>>> {
        fetch_signature_statuses(&self.router, signatures).await
    }

    pub async fn get_signature_statuses_with_options(
        &self,
        signatures: &[Signature],
        commitment: Option<Commitment>,
        min_context_slot: Option<u64>,
    ) -> ReadResult<Vec<Option<Value>>> {
        fetch_signature_statuses_with_options(
            &self.router,
            signatures,
            commitment,
            min_context_slot,
        )
        .await
    }

    pub async fn get_vat_active_set_rank_map(&self, slot: u64) -> ReadResult<VatActiveSetRankMap> {
        fetch_vat_active_set_rank_map(&self.router, slot).await
    }

    pub async fn raw_json_rpc(&self, method: &str, params: Value) -> ReadResult<Value> {
        self.router.call(method, params).await
    }

    pub fn endpoints(&self) -> Vec<EndpointSnapshot> {
        self.router.endpoint_snapshots()
    }

    pub fn metrics(&self) -> ReadMetricsSnapshot {
        let hits = self.metrics.cache_hits.load(Ordering::Relaxed);
        let misses = self.metrics.cache_misses.load(Ordering::Relaxed);
        let total = hits + misses;
        let coal_reqs = self.metrics.coalesced_requests.load(Ordering::Relaxed);
        let coal_batches = self.metrics.coalesced_batches.load(Ordering::Relaxed);
        ReadMetricsSnapshot {
            cache_hits: hits,
            cache_misses: misses,
            cache_entries: self.cache.len(),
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
            ws_slot_updates: self.metrics.ws_slot_updates.load(Ordering::Relaxed),
            ws_account_updates: self.metrics.ws_account_updates.load(Ordering::Relaxed),
            hedged_wins: self.metrics.hedged_wins.load(Ordering::Relaxed),
            rpc_calls: self.metrics.rpc_calls.load(Ordering::Relaxed),
            rpc_errors: self.metrics.rpc_errors.load(Ordering::Relaxed),
            current_slot: self.current_slot.load(Ordering::Relaxed),
        }
    }

    pub fn shutdown(&self) {
        if let Some(ws) = self.ws.read().expect("ws lock").as_ref() {
            ws.shutdown();
        }
    }
}
