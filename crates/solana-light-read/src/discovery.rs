//! Active capability and tip-freshness prober for Gossip-discovered public RPC and WS peers.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use reqwest::Client;
use serde_json::{Value, json};
use tokio::{net::TcpStream, sync::Semaphore, task::JoinSet};

/// Well-known system accounts queried during capability probing.
const PROBE_ACCOUNTS: [&str; 2] = [
    "11111111111111111111111111111111",
    "SysvarC1ock11111111111111111111111111111111",
];

/// Configuration for probing Gossip-advertised public RPC peers.
#[derive(Clone, Debug)]
pub struct ProbeConfig {
    pub probe_timeout: Duration,
    pub max_concurrent: usize,
    pub max_slot_lag: u64,
}

impl Default for ProbeConfig {
    fn default() -> Self {
        Self {
            probe_timeout: Duration::from_millis(2500),
            max_concurrent: 32,
            max_slot_lag: 32,
        }
    }
}

/// A Gossip-discovered public RPC peer that passed `getMultipleAccounts(base64+zstd)` and tip-slot checks.
#[derive(Clone, Debug)]
pub struct VerifiedRpcPeer {
    pub url: String,
    pub slot: u64,
    pub latency_ms: f64,
}

/// Concurrently probes candidate HTTP RPC endpoints for `base64+zstd` `getMultipleAccounts`
/// support and filters out lagging/forked nodes more than `cfg.max_slot_lag` slots behind tip.
pub async fn probe_rpc_candidates(
    candidates: &[String],
    cfg: &ProbeConfig,
) -> Vec<VerifiedRpcPeer> {
    if candidates.is_empty() {
        return Vec::new();
    }
    let Ok(http) = Client::builder()
        .timeout(cfg.probe_timeout)
        .tcp_nodelay(true)
        .build()
    else {
        return Vec::new();
    };

    let sem = Arc::new(Semaphore::new(cfg.max_concurrent.max(1)));
    let body = Arc::new(json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getMultipleAccounts",
        "params": [
            PROBE_ACCOUNTS,
            { "encoding": "base64+zstd", "commitment": "confirmed" }
        ]
    }));

    let mut join_set = JoinSet::new();
    for url in candidates {
        let url = url.clone();
        let http = http.clone();
        let sem = sem.clone();
        let body = body.clone();
        join_set.spawn(async move {
            let Ok(_permit) = sem.acquire_owned().await else {
                return None;
            };
            probe_one_rpc(&http, &url, &body).await
        });
    }

    let mut responding = Vec::new();
    while let Some(res) = join_set.join_next().await {
        if let Ok(Some(peer)) = res {
            responding.push(peer);
        }
    }
    if responding.is_empty() {
        return Vec::new();
    }

    let tip_slot = responding.iter().map(|p| p.slot).max().unwrap_or(0);
    responding.retain(|p| tip_slot.saturating_sub(p.slot) <= cfg.max_slot_lag);
    responding.sort_by(|a, b| a.latency_ms.total_cmp(&b.latency_ms));
    responding
}

async fn probe_one_rpc(http: &Client, url: &str, body: &Value) -> Option<VerifiedRpcPeer> {
    let start = Instant::now();
    let resp = http.post(url).json(body).send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let parsed: Value = resp.json().await.ok()?;
    if parsed.get("error").is_some() {
        return None;
    }
    let result = parsed.get("result")?;
    let slot = result.pointer("/context/slot").and_then(Value::as_u64)?;
    let arr = result.get("value").and_then(Value::as_array)?;
    if arr.len() != PROBE_ACCOUNTS.len() {
        return None;
    }
    // Require at least the Clock sysvar (index 1) to decode as a populated account object.
    arr[1].get("lamports").and_then(Value::as_u64)?;
    Some(VerifiedRpcPeer {
        url: url.to_string(),
        slot,
        latency_ms: start.elapsed().as_secs_f64() * 1000.0,
    })
}

/// Concurrently checks TCP reachability of candidate `ws://host:port` endpoints and returns
/// the fastest reachable WebSocket URL.
pub async fn probe_reachable_ws(candidates: &[String], timeout: Duration) -> Option<String> {
    if candidates.is_empty() {
        return None;
    }
    let mut join_set = JoinSet::new();
    for url in candidates.iter().take(16) {
        let url = url.clone();
        join_set.spawn(async move {
            let host_port = url
                .strip_prefix("ws://")
                .or_else(|| url.strip_prefix("wss://"))?
                .split('/')
                .next()?;
            tokio::time::timeout(timeout, TcpStream::connect(host_port))
                .await
                .ok()?
                .ok()?;
            Some(url)
        });
    }
    while let Some(res) = join_set.join_next().await {
        if let Ok(Some(url)) = res {
            join_set.abort_all();
            return Some(url);
        }
    }
    None
}
