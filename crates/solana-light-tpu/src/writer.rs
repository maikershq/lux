//! Direct current-leader transaction writer with leader-rotation fanout and confirmation tracking.

use std::{
    net::SocketAddr,
    time::{Duration, Instant},
};

use base64::Engine as _;
use serde::Serialize;
use serde_json::{Value, json};
use solana_light_p2p::table::ClusterTable;
use solana_light_read::{Commitment, engine::ReadEngine};
use solana_light_wire::{
    tx::{decode_versioned_tx, max_tx_wire_size},
    types::{Keypair, Signature},
};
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
        let addrs = self.collect_target_addrs(slot);
        self.pool.prewarm(&addrs);
        Ok(slot)
    }

    pub async fn upcoming_leaders(&self, fanout: usize) -> TpuResult<(u64, Vec<LeaderTarget>)> {
        let slot = match self.read.get_slot(Commitment::Processed).await {
            Ok(s) => s,
            Err(_) => self.table.latest_observed_slot(),
        };
        if self.schedule.current_epoch().is_none() {
            let _ = self
                .schedule
                .refresh_from_rpc(&self.read, &self.table)
                .await;
        }
        let targets = self.schedule.resolve_targets(slot, fanout, &self.table);
        Ok((slot, targets))
    }

    fn collect_target_addrs(&self, slot: u64) -> Vec<SocketAddr> {
        let targets = self
            .schedule
            .resolve_targets(slot, self.config.fanout_leaders, &self.table);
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
        let parsed = decode_versioned_tx(raw_tx_bytes)?;
        let signature = *parsed
            .signatures
            .first()
            .ok_or(solana_light_wire::WireError::InvalidSignature)?;

        let start = Instant::now();
        if self.schedule.current_epoch().is_none() || self.table.is_empty() {
            let _ = self.refresh_schedule().await;
        }
        let slot = self
            .read
            .get_slot(Commitment::Processed)
            .await
            .unwrap_or_else(|_| self.table.latest_observed_slot());
        let addrs = self.collect_target_addrs(slot);

        let mut quic_delivered = Vec::new();
        let mut quic_failed = Vec::new();

        let mut tasks = Vec::with_capacity(addrs.len());
        for addr in addrs {
            let pool = self.pool.clone();
            let payload = raw_tx_bytes.to_vec();
            tasks.push(tokio::spawn(async move {
                (addr, pool.send_raw_tx(addr, &payload).await)
            }));
        }
        for handle in tasks {
            if let Ok((addr, res)) = handle.await {
                match res {
                    Ok(()) => quic_delivered.push(addr),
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
            elapsed_ms: start.elapsed().as_millis() as u64,
        })
    }

    /// Sends directly to current leaders and re-sends on leader rotation until confirmed or timed out.
    pub async fn send_and_confirm(
        &self,
        raw_tx_bytes: &[u8],
        timeout: Duration,
    ) -> TpuResult<SendReport> {
        let start = Instant::now();
        let deadline = start + timeout;
        let mut last_report = self.send_transaction(raw_tx_bytes).await?;
        let mut last_send = Instant::now();
        let sig = last_report.signature;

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
            tokio::time::sleep(self.config.confirm_poll_interval).await;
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
