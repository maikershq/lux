//! Unified `SolanaLightClient` composing Gossip, ServeRepair shreds, ReadEngine, and LeaderWriter.

use std::{
    collections::HashSet,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use serde::Serialize;
use serde_json::Value;
use solana_light_p2p::{
    gossip::{GossipConfig, GossipSpy},
    repair::{ReassembledBlock, RepairClient},
    table::{ClusterTable, PeerSummary},
};
use solana_light_read::{
    AccountData, Commitment, ReadOptions,
    cache::ReadMetricsSnapshot,
    discovery::{ProbeConfig, probe_reachable_ws, probe_rpc_candidates},
    engine::ReadEngine,
    router::EndpointSnapshot,
};
use solana_light_tpu::{
    schedule::LeaderTarget,
    writer::{LeaderWriter, SendReport},
};
use solana_light_wire::{
    tx::build_system_transfer,
    types::{Hash, Keypair, Pubkey},
};
use tokio::sync::watch;
use tracing::{debug, info, warn};

use crate::{ClientError, ClientResult, config::LightClientConfig};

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

/// Super-light Solana client optimized for fast data reads with direct current-leader TPU QUIC writes.
#[derive(Clone)]
pub struct SolanaLightClient {
    read: ReadEngine,
    table: ClusterTable,
    writer: LeaderWriter,
    gossip: Arc<Mutex<Option<GossipSpy>>>,
    gossip_enabled: bool,
    p2p_pool: bool,
    shutdown_tx: watch::Sender<bool>,
}

impl SolanaLightClient {
    pub async fn connect(config: LightClientConfig) -> ClientResult<Self> {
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
            let mut cycle = 0u32;
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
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
                return Err(ClientError::P2p(solana_light_p2p::P2pError::Timeout(
                    format!("gossip peers ({count}/{min_peers})"),
                )));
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
            return Err(ClientError::P2p(solana_light_p2p::P2pError::NoPeers(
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

    /// Builds, signs, and sends a native SOL transfer directly to the current leader over mTLS QUIC.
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

async fn bootstrap_p2p_pool(
    read: &ReadEngine,
    table: &ClusterTable,
    probed: &mut HashSet<String>,
    config: &LightClientConfig,
) {
    let target_peers = config.read.quorum.max(3);
    let min_peers = config.read.quorum.max(1);
    let start = Instant::now();
    let deadline = start + config.p2p_bootstrap_timeout;

    while Instant::now() < deadline {
        probe_and_seed_pool(read, table, probed).await;
        let count = read.endpoint_count();
        if count >= target_peers
            || (count >= min_peers && start.elapsed() >= Duration::from_secs(5))
        {
            info!(verified_rpcs = count, peers = table.len(), "p2p-pool ready");
            return;
        }
        tokio::time::sleep(Duration::from_millis(600)).await;
    }
    info!(
        verified_rpcs = read.endpoint_count(),
        peers = table.len(),
        "p2p-pool bootstrap finished"
    );
}

async fn probe_and_seed_pool(
    read: &ReadEngine,
    table: &ClusterTable,
    probed: &mut HashSet<String>,
) {
    let new_candidates: Vec<String> = table
        .public_rpc_urls()
        .into_iter()
        .filter(|u| probed.insert(u.clone()))
        .collect();
    if !new_candidates.is_empty() {
        let verified = probe_rpc_candidates(&new_candidates, &ProbeConfig::default()).await;
        if !verified.is_empty() {
            let seeded: Vec<(String, f64)> = verified
                .iter()
                .map(|p| (p.url.clone(), p.latency_ms))
                .collect();
            read.add_verified_rpc_endpoints(&seeded);
            debug!(added = seeded.len(), "seeded verified gossip RPC peers");
        }
    }
    if !read.has_ws() {
        let mut ws_candidates = table.public_ws_urls();
        if ws_candidates.is_empty() {
            // Many open validators advertise `rpc` (e.g. :8899) while running PubSub on port+1 (:8900).
            for ep in read.endpoints() {
                if let Some(host_port) = ep.url.strip_prefix("http://")
                    && let Ok(sock) = host_port.parse::<SocketAddr>()
                {
                    ws_candidates.push(format!(
                        "ws://{}:{}",
                        sock.ip(),
                        sock.port().saturating_add(1)
                    ));
                }
            }
        }
        if let Some(ws_url) = probe_reachable_ws(&ws_candidates, Duration::from_millis(1200)).await
        {
            read.attach_ws(ws_url);
        }
    }
}
