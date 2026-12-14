//! Direct current-leader transaction writer with leader-rotation fanout and confirmation tracking.

use std::{
    net::SocketAddr,
    time::{Duration, Instant},
};

use base64::Engine as _;
use bytes::Bytes;
use lux_p2p::table::ClusterTable;
use lux_read::{Commitment, engine::ReadEngine};
use lux_wire::{
    tx::{extract_first_signature, max_tx_wire_size},
    types::{Keypair, Signature},
};
use serde::Serialize;
use serde_json::{Value, json};
use tracing::debug;

use crate::{
    TpuError, TpuResult,
    quic::QuicTpuPool,
    schedule::{LeaderScheduleTracker, LeaderTarget},
};

/// Configuration for direct current-leader TPU QUIC transaction writes.
#[derive(Clone, Debug)]
pub struct TpuConfig {
    /// Client identity keypair for mTLS QUIC cert (pass a staked validator keypair for SWQoS).
    pub identity: Option<Keypair>,
    /// Number of consecutive leaders (current + upcoming) to fan out to in parallel.
    pub fanout_leaders: usize,
    /// Also send to `tpu_forwards_quic` sockets when advertised.
    pub send_to_forwards: bool,
    /// Optional fallback to JSON-RPC `sendTransaction(skipPreflight=true)` if QUIC delivery fails.
    pub rpc_fallback: bool,
    pub connect_timeout: Duration,
    pub send_timeout: Duration,
    /// Interval between `getSignatureStatuses` confirmation polls (150 ms tuned for Alpenglow finality).
    pub confirm_poll_interval: Duration,
    /// Interval between leader-rotation QUIC re-sends.
    pub retry_interval: Duration,
}

impl Default for TpuConfig {
    fn default() -> Self {
        Self {
            identity: None,
            fanout_leaders: 4,
            send_to_forwards: true,
            rpc_fallback: false,
            connect_timeout: Duration::from_secs(2),
            send_timeout: Duration::from_secs(2),
            confirm_poll_interval: Duration::from_millis(150),
            retry_interval: Duration::from_millis(400),
        }
    }
}

/// Telemetry returned for each transaction dispatch.
#[derive(Clone, Debug, Serialize)]
pub struct SendReport {
    pub signature: Signature,
    pub slot: u64,
    pub quic_delivered: Vec<SocketAddr>,
    pub quic_failed: Vec<SocketAddr>,
    pub used_rpc_fallback: bool,
    pub confirmed: bool,
    pub confirmed_via_ws: bool,
    pub handshake_ms: u64,
    pub write_ms: u64,
    pub elapsed_ms: u64,
}

/// Direct-to-leader transaction writer.
#[derive(Clone)]
pub struct LeaderWriter {
    read: ReadEngine,
    table: ClusterTable,
    schedule: LeaderScheduleTracker,
    pool: QuicTpuPool,
    config: TpuConfig,
}

impl LeaderWriter {
    pub fn new(read: ReadEngine, table: ClusterTable, config: TpuConfig) -> TpuResult<Self> {
        let identity = config.identity.clone().unwrap_or_else(Keypair::generate);
        let pool = QuicTpuPool::new(identity, config.connect_timeout, config.send_timeout)?;
        Ok(Self {
            read,
            table,
            schedule: LeaderScheduleTracker::new(),
            pool,
            config,
        })
    }

    pub fn schedule(&self) -> &LeaderScheduleTracker {
        &self.schedule
    }

    pub fn pool(&self) -> &QuicTpuPool {
        &self.pool
    }

    pub async fn refresh_schedule(&self) -> TpuResult<u64> {
        let slot = self
            .schedule
            .refresh_from_rpc(&self.read, &self.table)
            .await?;
        let addrs = self.collect_target_addrs(slot, self.config.fanout_leaders + 4);
        self.pool.prewarm(&addrs);
        Ok(slot)
    }

    /// Pre-warms QUIC connections for current + upcoming leaders using the local slot clock (0 HTTP RTT).
    pub fn prewarm_upcoming(&self) {
        let ws_slot = self.read.current_slot_cached();
        if ws_slot > 0 {
            self.schedule.observe_slot(ws_slot);
        }
        let slot = self.schedule.estimated_slot().or_else(|| {
            let s = self.table.latest_observed_slot();
            (s > 0).then_some(s)
        });
        if let Some(slot) = slot {
            let addrs = self.collect_target_addrs(slot, self.config.fanout_leaders + 4);
            self.pool.prewarm(&addrs);
        }
    }

    pub async fn upcoming_leaders(&self, fanout: usize) -> TpuResult<(u64, Vec<LeaderTarget>)> {
        let slot = self.resolve_slot_prefer_local().await;
        if self.schedule.current_epoch().is_none() {
            let _ = self
                .schedule
                .refresh_from_rpc(&self.read, &self.table)
                .await;
        }
        let targets = self.schedule.resolve_targets(slot, fanout, &self.table);
        Ok((slot, targets))
    }

    async fn resolve_slot_prefer_local(&self) -> u64 {
        let ws_slot = self.read.current_slot_cached();
        if ws_slot > 0 {
            self.schedule.observe_slot(ws_slot);
        }
        if let Some(est) = self.schedule.estimated_slot() {
            return est;
        }
        match self.read.get_slot(Commitment::Processed).await {
            Ok(s) => {
                self.schedule.observe_slot(s);
                s
            }
            Err(_) => self.table.latest_observed_slot(),
        }
    }

    fn collect_target_addrs(&self, slot: u64, fanout: usize) -> Vec<SocketAddr> {
        let targets = self.schedule.resolve_targets(slot, fanout, &self.table);
        let mut addrs = Vec::new();
        for t in targets {
            if let Some(a) = t.tpu_quic
                && !addrs.contains(&a)
            {
                addrs.push(a);
            }
            if self.config.send_to_forwards
                && let Some(a) = t.tpu_forwards_quic
                && !addrs.contains(&a)
            {
                addrs.push(a);
            }
        }
        // Fallback: if schedule was empty, try any discovered peer advertising tpu_quic.
        if addrs.is_empty() {
            for p in self
                .table
                .summaries()
                .into_iter()
                .take(self.config.fanout_leaders)
            {
                if let Some(a) = p.tpu_quic
                    && !addrs.contains(&a)
                {
                    addrs.push(a);
                }
            }
        }
        addrs
    }

    /// Dispatches a signed transaction directly to the current and upcoming leaders over mTLS QUIC.
    pub async fn send_transaction(&self, raw_tx_bytes: &[u8]) -> TpuResult<SendReport> {
        if raw_tx_bytes.len() > max_tx_wire_size(raw_tx_bytes) {
            return Err(TpuError::TxTooLarge(raw_tx_bytes.len()));
        }
        let signature = extract_first_signature(raw_tx_bytes)?;

        let start = Instant::now();
        if self.schedule.current_epoch().is_none() || self.table.is_empty() {
            let _ = self.refresh_schedule().await;
        }
        let slot = self.resolve_slot_prefer_local().await;
        let addrs = self.collect_target_addrs(slot, self.config.fanout_leaders);

        let mut quic_delivered = Vec::new();
        let mut quic_failed = Vec::new();
        let mut min_handshake_ms = u64::MAX;
        let mut min_write_ms = u64::MAX;

        let payload = Bytes::copy_from_slice(raw_tx_bytes);
        let mut tasks = Vec::with_capacity(addrs.len());
        for addr in addrs {
            let pool = self.pool.clone();
            let tx_bytes = payload.clone();
            tasks.push(tokio::spawn(async move {
                (addr, pool.send_raw_tx_bytes(addr, tx_bytes).await)
            }));
        }
        for handle in tasks {
            if let Ok((addr, res)) = handle.await {
                match res {
                    Ok(stats) => {
                        quic_delivered.push(addr);
                        min_handshake_ms = min_handshake_ms.min(stats.handshake_ms);
                        min_write_ms = min_write_ms.min(stats.write_ms);
                    }
                    Err(err) => {
                        debug!(%addr, %err, "tpu quic leader send failed");
                        quic_failed.push(addr);
                    }
                }
            }
        }

        let mut used_rpc_fallback = false;
        if quic_delivered.is_empty() && self.config.rpc_fallback {
            let encoded = base64::engine::general_purpose::STANDARD.encode(raw_tx_bytes);
            self.read
                .raw_json_rpc(
                    "sendTransaction",
                    json!([encoded, { "encoding": "base64", "skipPreflight": true, "maxRetries": 0 }]),
                )
                .await?;
            used_rpc_fallback = true;
        } else if quic_delivered.is_empty() {
            return Err(TpuError::NoLeaders);
        }

        Ok(SendReport {
            signature,
            slot,
            quic_delivered,
            quic_failed,
            used_rpc_fallback,
            confirmed: false,
            confirmed_via_ws: false,
            handshake_ms: if min_handshake_ms == u64::MAX {
                0
            } else {
                min_handshake_ms
            },
            write_ms: if min_write_ms == u64::MAX {
                0
            } else {
                min_write_ms
            },
            elapsed_ms: start.elapsed().as_millis() as u64,
        })
    }

    /// Sends directly to current leaders, racing WS `signatureSubscribe` against fast HTTP polling
    /// and leader-rotation re-sends until confirmed or timed out.
    pub async fn send_and_confirm(
        &self,
        raw_tx_bytes: &[u8],
        timeout: Duration,
    ) -> TpuResult<SendReport> {
        let start = Instant::now();
        let deadline = start + timeout;
        let sig = extract_first_signature(raw_tx_bytes)?;
        let mut ws_rx = self.read.subscribe_signature(sig, Commitment::Confirmed);

        let mut last_report = self.send_transaction(raw_tx_bytes).await?;
        let mut last_send = Instant::now();

        while Instant::now() < deadline {
            if let Ok(statuses) = self.read.get_signature_statuses(&[sig]).await
                && let Some(Some(status)) = statuses.first()
            {
                if status.get("err").is_some_and(|e| !e.is_null()) {
                    return Err(TpuError::Quic(format!("tx failed on-chain: {status}")));
                }
                let conf = status
                    .get("confirmationStatus")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if conf == "confirmed" || conf == "finalized" {
                    last_report.confirmed = true;
                    last_report.elapsed_ms = start.elapsed().as_millis() as u64;
                    return Ok(last_report);
                }
            }

            let wait = self
                .config
                .confirm_poll_interval
                .min(deadline.saturating_duration_since(Instant::now()));
            if let Some(rx) = ws_rx.as_mut() {
                tokio::select! {
                    res = rx => {
                        ws_rx = None;
                        match res {
                            Ok(Ok(slot)) => {
                                if slot > 0 {
                                    self.schedule.observe_slot(slot);
                                }
                                last_report.confirmed = true;
                                last_report.confirmed_via_ws = true;
                                last_report.elapsed_ms = start.elapsed().as_millis() as u64;
                                return Ok(last_report);
                            }
                            Ok(Err(err)) => {
                                return Err(TpuError::Quic(format!("tx failed on-chain: {err}")));
                            }
                            Err(_) => {}
                        }
                    }
                    _ = tokio::time::sleep(wait) => {}
                }
            } else {
                tokio::time::sleep(wait).await;
            }

            if last_send.elapsed() >= self.config.retry_interval {
                if let Ok(rep) = self.send_transaction(raw_tx_bytes).await {
                    if !rep.quic_delivered.is_empty() {
                        last_report.quic_delivered = rep.quic_delivered;
                    }
                    last_report.used_rpc_fallback |= rep.used_rpc_fallback;
                }
                last_send = Instant::now();
            }
        }
        Err(TpuError::ConfirmationTimeout(sig.to_string()))
    }
}
