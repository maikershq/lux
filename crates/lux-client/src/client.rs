//! Unified `LuxClient` composing Gossip, ServeRepair shreds, ReadEngine, and LeaderWriter.

use std::{
    collections::HashSet,
    net::SocketAddr,
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};

use lux_p2p::{
    gossip::{GossipConfig, GossipSpy},
    repair::{ReassembledBlock, RepairClient},
    table::{ClusterTable, PeerSummary},
};
use lux_read::{
    AccountData, Commitment, ReadOptions, cache::ReadMetricsSnapshot, engine::ReadEngine,
    router::EndpointSnapshot,
};
use lux_tpu::{
    schedule::LeaderTarget,
    writer::{LeaderWriter, SendReport},
};
use lux_wire::{
    bls::{CertVerificationReport, EpochBlsKeyset, FinalityCertVerifier},
    tx::{TxV1Config, build_system_transfer, build_v1_system_transfer},
    types::{Hash, Keypair, Pubkey},
};
use serde::Serialize;
use serde_json::Value;
use tokio::sync::watch;
use tracing::{debug, warn};

use crate::{
    ClientError, ClientResult,
    config::LuxConfig,
    pool::{bootstrap_p2p_pool, probe_and_seed_pool},
};

/// Live operational telemetry snapshot for CLI and HTTP `/health` endpoints.
#[derive(Clone, Debug, Serialize)]
pub struct HealthSnapshot {
    pub gossip_enabled: bool,
    pub p2p_pool: bool,
    pub quorum: usize,
    pub ws_connected: bool,
    pub peers: usize,
    pub shred_version: Option<u16>,
    pub active_quic_connections: usize,
    pub tpu_identity: Pubkey,
    pub read_metrics: ReadMetricsSnapshot,
    pub rpc_endpoints: Vec<EndpointSnapshot>,
}

type CachedBlsKeyset = Arc<RwLock<Option<(u64, Arc<EpochBlsKeyset>)>>>;

/// Super-light Solana client optimized for fast data reads with direct current-leader TPU QUIC writes.
#[derive(Clone)]
pub struct LuxClient {
    read: ReadEngine,
    table: ClusterTable,
    writer: LeaderWriter,
    gossip: Arc<Mutex<Option<GossipSpy>>>,
    bls_keyset: CachedBlsKeyset,
    gossip_enabled: bool,
    p2p_pool: bool,
    shutdown_tx: watch::Sender<bool>,
}

impl LuxClient {
    pub async fn connect(config: LuxConfig) -> ClientResult<Self> {
        let mut read_cfg = config.read.clone();
        read_cfg.rpc_urls = config.rpc_urls.clone();
        read_cfg.ws_url = config.ws_url.clone();
        let read = ReadEngine::new(read_cfg)?;

        let mut gossip_spy: Option<GossipSpy> = None;
        let table = if config.enable_gossip {
            let entrypoints = config.resolve_gossip_entrypoints().await?;
            if entrypoints.is_empty() {
                warn!(
                    "gossip enabled but no entrypoints resolved; falling back to RPC cluster nodes"
                );
                ClusterTable::new()
            } else {
                match GossipSpy::spawn(GossipConfig {
                    entrypoints,
                    shred_version: config.shred_version,
                    pull_interval: config.gossip_pull_interval,
                    ..GossipConfig::default()
                })
                .await
                {
                    Ok(spy) => {
                        let t = spy.table().clone();
                        gossip_spy = Some(spy);
                        t
                    }
                    Err(err) => {
                        warn!(%err, "failed to bind UDP gossip socket; falling back to RPC cluster nodes");
                        ClusterTable::new()
                    }
                }
            }
        } else {
            ClusterTable::new()
        };

        let mut probed_rpcs: HashSet<String> = HashSet::new();
        if config.p2p_pool {
            bootstrap_p2p_pool(&read, &table, &mut probed_rpcs, &config).await;
        }

        let writer = LeaderWriter::new(read.clone(), table.clone(), config.tpu.clone())?;
        // Best-effort initial leader schedule & cluster-node sync (non-fatal if offline).
        if let Err(err) = writer.refresh_schedule().await {
            debug!(%err, "initial leader schedule refresh deferred");
        }

        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let bg_read = read.clone();
        let bg_table = table.clone();
        let bg_writer = writer.clone();
        let discover_rpcs = config.discover_gossip_rpcs;
        let bg_p2p_pool = config.p2p_pool;

        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(15));
            let mut prewarm_tick = tokio::time::interval(Duration::from_millis(1200));
            let mut cycle = 0u32;
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    _ = prewarm_tick.tick() => {
                        bg_writer.prewarm_upcoming();
                    }
                    _ = tick.tick() => {
                        cycle = cycle.wrapping_add(1);
                        if cycle.is_multiple_of(6) {
                            probed_rpcs.clear();
                        }
                        if discover_rpcs || bg_p2p_pool {
                            probe_and_seed_pool(&bg_read, &bg_table, &mut probed_rpcs).await;
                        }
                        let _ = bg_writer.refresh_schedule().await;
                    }
                }
            }
        });

        Ok(Self {
            read,
            table,
            writer,
            gossip: Arc::new(Mutex::new(gossip_spy)),
            bls_keyset: Arc::new(RwLock::new(None)),
            gossip_enabled: config.enable_gossip,
            p2p_pool: config.p2p_pool,
            shutdown_tx,
        })
    }

    pub fn read_engine(&self) -> &ReadEngine {
        &self.read
    }

    pub fn cluster_table(&self) -> &ClusterTable {
        &self.table
    }

    pub fn leader_writer(&self) -> &LeaderWriter {
        &self.writer
    }

    pub async fn wait_for_gossip_peers(
        &self,
        min_peers: usize,
        timeout: Duration,
    ) -> ClientResult<usize> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let count = self.table.len();
            if count >= min_peers {
                return Ok(count);
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(ClientError::P2p(lux_p2p::P2pError::Timeout(format!(
                    "gossip peers ({count}/{min_peers})"
                ))));
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    }

    // --- Optimized Read Plane ---

    pub async fn get_account(
        &self,
        pubkey: Pubkey,
        opts: ReadOptions,
    ) -> ClientResult<(Option<AccountData>, u64)> {
        Ok(self.read.get_account(pubkey, opts).await?)
    }

    pub async fn get_multiple_accounts(
        &self,
        pubkeys: &[Pubkey],
        opts: ReadOptions,
    ) -> ClientResult<(Vec<Option<AccountData>>, u64)> {
        Ok(self.read.get_multiple_accounts(pubkeys, opts).await?)
    }

    pub async fn get_balance(
        &self,
        pubkey: Pubkey,
        commitment: Commitment,
    ) -> ClientResult<(u64, u64)> {
        Ok(self.read.get_balance(pubkey, commitment).await?)
    }

    pub async fn get_slot(&self, commitment: Commitment) -> ClientResult<u64> {
        Ok(self.read.get_slot(commitment).await?)
    }

    pub async fn get_latest_blockhash(
        &self,
        commitment: Commitment,
    ) -> ClientResult<(Hash, u64, u64)> {
        Ok(self.read.get_latest_blockhash(commitment).await?)
    }

    pub fn watch_account(&self, pubkey: Pubkey) {
        self.read.watch_account(pubkey);
    }

    pub async fn raw_json_rpc(&self, method: &str, params: Value) -> ClientResult<Value> {
        Ok(self.read.raw_json_rpc(method, params).await?)
    }

    // --- P2P Topology & Shreds ---

    pub fn peers(&self) -> Vec<PeerSummary> {
        self.table.summaries()
    }

    pub fn tpu_quic_of(&self, pubkey: &Pubkey) -> Option<SocketAddr> {
        self.table.tpu_quic(pubkey)
    }

    /// Fetches and decodes raw Merkle shreds of `slot` via multi-peer UDP `ServeRepair`
    /// (and feeds its PoH blockhash into ReadEngine).
    pub async fn fetch_slot_block(
        &self,
        slot: u64,
        timeout: Duration,
    ) -> ClientResult<ReassembledBlock> {
        let peers = self.table.serve_repair_peers();
        if peers.is_empty() {
            return Err(ClientError::P2p(lux_p2p::P2pError::NoPeers(
                "serve_repair".into(),
            )));
        }
        let repair = RepairClient::bind_ephemeral().await?;
        let block = repair.fetch_slot_block_multi(&peers, slot, timeout).await?;
        if let Some(bh) = block.blockhash {
            self.read.update_blockhash_from_shred(bh, slot);
        }
        Ok(block)
    }

    /// Cryptographically verifies the Alpenglow BLS12-381 `BlockFinalizationCert` embedded in
    /// `block`'s `BlockFooterV1`, reusing an epoch-cached pre-validated `EpochBlsKeyset` when available.
    pub async fn verify_block_finalization_cert(
        &self,
        block: &ReassembledBlock,
    ) -> ClientResult<Option<CertVerificationReport>> {
        let Some(ref cert) = block.final_cert else {
            return Ok(None);
        };
        let shred_version = self
            .table
            .shred_version()
            .ok_or_else(|| ClientError::Config("unknown cluster shred_version".into()))?;
        let cached = self
            .bls_keyset
            .read()
            .expect("bls keyset lock")
            .as_ref()
            .and_then(|(cached_epoch, ks)| {
                let cur_epoch = self.writer.schedule().current_epoch();
                if cur_epoch.is_none_or(|e| e == *cached_epoch) {
                    Some(ks.clone())
                } else {
                    None
                }
            });
        if let Some(ks) = cached
            && let Ok(report) = ks.verify_cert(cert, shred_version)
        {
            return Ok(Some(report));
        }

        let rank_map = self.read.get_vat_active_set_rank_map(cert.slot).await?;
        let ks = Arc::new(EpochBlsKeyset::new(
            rank_map.epoch,
            rank_map.total_stake,
            &rank_map.validators,
        )?);
        let report = ks.verify_cert(cert, shred_version)?;
        *self.bls_keyset.write().expect("bls keyset lock") = Some((rank_map.epoch, ks));
        Ok(Some(report))
    }

    // --- Direct Current-Leader Write Plane ---

    pub async fn upcoming_leaders(&self, fanout: usize) -> ClientResult<(u64, Vec<LeaderTarget>)> {
        Ok(self.writer.upcoming_leaders(fanout).await?)
    }

    pub async fn send_transaction(&self, raw_tx_bytes: &[u8]) -> ClientResult<SendReport> {
        Ok(self.writer.send_transaction(raw_tx_bytes).await?)
    }

    pub async fn send_and_confirm(
        &self,
        raw_tx_bytes: &[u8],
        timeout: Duration,
    ) -> ClientResult<SendReport> {
        Ok(self.writer.send_and_confirm(raw_tx_bytes, timeout).await?)
    }

    /// Builds, signs, and sends a Legacy native SOL transfer directly to the current leader over mTLS QUIC.
    pub async fn transfer_sol(
        &self,
        payer: &Keypair,
        recipient: Pubkey,
        lamports: u64,
        confirm_timeout: Duration,
    ) -> ClientResult<SendReport> {
        let (blockhash, _, _) = self.get_latest_blockhash(Commitment::Confirmed).await?;
        let raw_tx = build_system_transfer(payer, &recipient, lamports, blockhash);
        self.send_and_confirm(&raw_tx, confirm_timeout).await
    }

    /// Builds, signs, and sends an Agave v4.5 / `SIMD-0385` Transaction V1 (`0x81`) native SOL
    /// transfer with inline priority fee and compute unit config directly to the current leader.
    pub async fn transfer_sol_v1(
        &self,
        payer: &Keypair,
        recipient: Pubkey,
        lamports: u64,
        tx_config: TxV1Config,
        confirm_timeout: Duration,
    ) -> ClientResult<SendReport> {
        let (blockhash, _, _) = self.get_latest_blockhash(Commitment::Confirmed).await?;
        let raw_tx = build_v1_system_transfer(payer, &recipient, lamports, blockhash, tx_config);
        self.send_and_confirm(&raw_tx, confirm_timeout).await
    }

    pub fn health_snapshot(&self) -> HealthSnapshot {
        HealthSnapshot {
            gossip_enabled: self.gossip_enabled,
            p2p_pool: self.p2p_pool,
            quorum: self.read.quorum(),
            ws_connected: self.read.has_ws(),
            peers: self.table.len(),
            shred_version: self.table.shred_version(),
            active_quic_connections: self.writer.pool().active_connections(),
            tpu_identity: self.writer.pool().identity_pubkey(),
            read_metrics: self.read.metrics(),
            rpc_endpoints: self.read.endpoints(),
        }
    }

    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
        self.read.shutdown();
        if let Some(spy) = self.gossip.lock().expect("gossip lock").take() {
            spy.shutdown();
        }
    }
}
