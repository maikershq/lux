//! EWMA + rolling p90 latency-scored, circuit-broken, budgeted-hedged HTTP/2+zstd JSON-RPC router
//! with pre-serialized `Bytes` payloads and PARP-style quorum equivocation slashing.

use std::{
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use reqwest::{Client, header::CONTENT_TYPE};
use serde_json::{Value, json};
use tokio::task::JoinSet;
use tracing::{debug, warn};

pub use crate::endpoint::EndpointSnapshot;
use crate::{ReadError, ReadResult, cache::ReadMetrics, endpoint::EndpointState};

const SPREAD_MAX_PEERS: usize = 4;
const SPREAD_LATENCY_FACTOR: f64 = 1.5;

/// Multi-endpoint JSON-RPC router with EWMA scoring, adaptive p90 hedging, and equivocation slashing.
#[derive(Clone)]
pub struct HedgedRpcRouter {
    http: Client,
    endpoints: Arc<RwLock<Vec<EndpointState>>>,
    next_id: Arc<AtomicU64>,
    rr_counter: Arc<AtomicU64>,
    hedge_after: Duration,
    metrics: Arc<ReadMetrics>,
}

impl HedgedRpcRouter {
    pub fn new(
        urls: Vec<String>,
        timeout: Duration,
        hedge_after: Duration,
        metrics: Arc<ReadMetrics>,
    ) -> ReadResult<Self> {
        let http = Client::builder()
            .timeout(timeout)
            .pool_max_idle_per_host(16)
            .pool_idle_timeout(Duration::from_secs(60))
            .tcp_nodelay(true)
            .build()?;

        let mut deduped = Vec::new();
        for u in urls {
            if !u.is_empty() && !deduped.contains(&u) {
                deduped.push(u);
            }
        }
        let endpoints = deduped.into_iter().map(EndpointState::new).collect();
        Ok(Self {
            http,
            endpoints: Arc::new(RwLock::new(endpoints)),
            next_id: Arc::new(AtomicU64::new(1)),
            rr_counter: Arc::new(AtomicU64::new(0)),
            hedge_after,
            metrics,
        })
    }

    /// Adds dynamically discovered endpoints (e.g. from Gossip `ContactInfo.rpc`) without duplicates.
    pub fn add_endpoints(&self, urls: &[String]) {
        let mut eps = self.endpoints.write().expect("endpoints lock");
        for u in urls {
            if !u.is_empty() && !eps.iter().any(|e| e.url == *u) {
                eps.push(EndpointState::new(u.clone()));
            }
        }
    }

    /// Adds capability-probed endpoints seeded with their measured probe RTT (ms).
    pub fn add_verified_endpoints(&self, peers: &[(String, f64)]) {
        let mut eps = self.endpoints.write().expect("endpoints lock");
        for (url, rtt_ms) in peers {
            if url.is_empty() {
                continue;
            }
            if let Some(existing) = eps.iter_mut().find(|e| e.url == *url) {
                if existing.total_ok == 0 {
                    existing.ewma_ms = *rtt_ms;
                }
            } else {
                let mut state = EndpointState::new(url.clone());
                state.ewma_ms = *rtt_ms;
                eps.push(state);
            }
        }
    }

    pub fn endpoint_count(&self) -> usize {
        self.endpoints.read().expect("endpoints lock").len()
    }

    pub fn endpoint_snapshots(&self) -> Vec<EndpointSnapshot> {
        let now = Instant::now();
        self.endpoints
            .read()
            .expect("endpoints lock")
            .iter()
            .map(|e| e.snapshot(now))
            .collect()
    }

    /// Quarantines an RPC endpoint caught returning minority conflicting state for the same slot.
    pub fn penalize_equivocation(&self, url: &str) {
        self.metrics
            .equivocations_slashed
            .fetch_add(1, Ordering::Relaxed);
        let mut eps = self.endpoints.write().expect("endpoints lock");
        if let Some(ep) = eps.iter_mut().find(|e| e.url == url) {
            ep.penalize_equivocation();
            warn!(%url, "quarantined rpc endpoint after quorum equivocation");
        }
    }

    fn ranked_urls(&self, spread: bool) -> Vec<String> {
        let now = Instant::now();
        let eps = self.endpoints.read().expect("endpoints lock");
        let mut healthy: Vec<&EndpointState> = eps.iter().filter(|e| e.is_healthy(now)).collect();
        if healthy.is_empty() {
            healthy = eps.iter().collect();
        }
        healthy.sort_by(|a, b| a.ewma_ms.total_cmp(&b.ewma_ms));
        let mut urls: Vec<String> = healthy.iter().map(|e| e.url.clone()).collect();
        if spread && healthy.len() >= 2 {
            let fastest = healthy[0].ewma_ms.max(1.0);
            let pool = healthy
                .iter()
                .take(SPREAD_MAX_PEERS)
                .take_while(|e| e.ewma_ms <= fastest * SPREAD_LATENCY_FACTOR)
                .count();
            if pool >= 2 {
                let shift = (self.rr_counter.fetch_add(1, Ordering::Relaxed) as usize) % pool;
                urls[..pool].rotate_left(shift);
            }
        }
        urls
    }

    fn adaptive_hedge_delay(&self, primary_url: &str) -> Option<Duration> {
        if self.hedge_after.is_zero() {
            return None;
        }
        // Cap hedge amplification to ~10% of total RPC calls (with small initial burst allowance).
        let calls = self.metrics.rpc_calls.load(Ordering::Relaxed);
        let hedges = self.metrics.hedged_dispatches.load(Ordering::Relaxed);
        if hedges.saturating_mul(10) > calls.saturating_add(20) {
            return None;
        }
        let eps = self.endpoints.read().expect("endpoints lock");
        let max_ms = (self.hedge_after.as_millis() as f64 * 3.0).max(250.0);
        let p90 = eps
            .iter()
            .find(|e| e.url == primary_url)
            .and_then(EndpointState::p90_ms);
        let ms = match p90 {
            Some(v) => v.clamp(10.0, max_ms),
            None => self.hedge_after.as_millis() as f64,
        };
        Some(Duration::from_millis(ms.ceil() as u64))
    }

    fn record_ok(&self, url: &str, elapsed: Duration) {
        let ms = elapsed.as_secs_f64() * 1000.0;
        let mut eps = self.endpoints.write().expect("endpoints lock");
        if let Some(ep) = eps.iter_mut().find(|e| e.url == url) {
            ep.record_ok(ms);
        }
    }

    fn record_err(&self, url: &str) {
        self.metrics.rpc_errors.fetch_add(1, Ordering::Relaxed);
        let mut eps = self.endpoints.write().expect("endpoints lock");
        if let Some(ep) = eps.iter_mut().find(|e| e.url == url)
            && ep.record_err()
        {
            debug!(%url, "opened rpc circuit breaker");
        }
    }

    fn encode_request(&self, method: &str, params: Value) -> Bytes {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let raw = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        }))
        .unwrap_or_default();
        Bytes::from(raw)
    }

    async fn send_once(&self, url: &str, body: Bytes) -> ReadResult<Value> {
        self.metrics.rpc_calls.fetch_add(1, Ordering::Relaxed);
        let start = Instant::now();
        let resp = self
            .http
            .post(url)
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await;
        let resp = match resp {
            Ok(r) => r,
            Err(e) => {
                self.record_err(url);
                return Err(ReadError::Http(e));
            }
        };
        if !resp.status().is_success() {
            let status = resp.status().as_u16();
            let retry_after_ms = resp
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.trim().parse::<f64>().ok())
                .filter(|s| s.is_finite() && *s > 0.0)
                .map(|s| ((s * 1000.0).ceil() as u64).clamp(1_000, 60_000));
            self.record_err(url);
            if status == 429 {
                return Err(ReadError::RateLimited {
                    retry_after_ms,
                    message: "HTTP status 429".to_string(),
                });
            }
            return Err(ReadError::Rpc {
                code: i64::from(status),
                message: format!("HTTP status {status}"),
            });
        }
        let parsed: Value = match resp.json().await {
            Ok(v) => v,
            Err(e) => {
                self.record_err(url);
                return Err(ReadError::Http(e));
            }
        };
        if let Some(err) = parsed.get("error") {
            let code = err.get("code").and_then(Value::as_i64).unwrap_or(-1);
            let message = err
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("unknown rpc error")
                .to_string();
            // Do not trip circuit breaker on user param errors (-32602) or disabled methods (-32601,
            // e.g. wide-scan `getProgramAccounts` on minimal Agave v5.0 / open gossip validators).
            if code != -32602 && code != -32601 {
                self.record_err(url);
            }
            if code == -32429 {
                return Err(ReadError::RateLimited {
                    retry_after_ms: Some(5_000),
                    message,
                });
            }
            return Err(ReadError::Rpc { code, message });
        }
        self.record_ok(url, start.elapsed());
        Ok(parsed.get("result").cloned().unwrap_or(Value::Null))
    }

    /// Executes a JSON-RPC call with EWMA load-spreading, adaptive p90 hedging, and failover.
    pub async fn call(&self, method: &str, params: Value) -> ReadResult<Value> {
        let urls = self.ranked_urls(true);
        if urls.is_empty() {
            return Err(ReadError::NoHealthyEndpoints);
        }
        let body = self.encode_request(method, params);

        let mut last_err: Option<ReadError> = None;
        let mut idx = 0;

        while idx < urls.len() {
            let primary_url = urls[idx].clone();
            if idx + 1 < urls.len()
                && let Some(delay) = self.adaptive_hedge_delay(&primary_url)
            {
                let secondary_url = urls[idx + 1].clone();
                let mut primary = Box::pin(self.send_once(&primary_url, body.clone()));
                tokio::select! {
                    res = &mut primary => match res {
                        Ok(v) => return Ok(v),
                        Err(e) => {
                            last_err = Some(e);
                            idx += 1;
                        }
                    },
                    _ = tokio::time::sleep(delay) => {
                        self.metrics.hedged_dispatches.fetch_add(1, Ordering::Relaxed);
                        let secondary = Box::pin(self.send_once(&secondary_url, body.clone()));
                        tokio::select! {
                            res = primary => match res {
                                Ok(v) => return Ok(v),
                                Err(e) => {
                                    last_err = Some(e);
                                    idx += 1;
                                }
                            },
                            res = secondary => match res {
                                Ok(v) => {
                                    self.metrics.hedged_wins.fetch_add(1, Ordering::Relaxed);
                                    return Ok(v);
                                }
                                Err(e) => {
                                    last_err = Some(e);
                                    idx += 2;
                                }
                            }
                        }
                    }
                }
            } else {
                match self.send_once(&primary_url, body.clone()).await {
                    Ok(v) => return Ok(v),
                    Err(e) => {
                        last_err = Some(e);
                        idx += 1;
                    }
                }
            }
        }
        Err(last_err.unwrap_or(ReadError::NoHealthyEndpoints))
    }

    /// Dispatches the same pre-serialized JSON-RPC request concurrently to up to `target_peers`
    /// distinct healthy endpoints for multi-peer quorum verification.
    pub async fn call_many(
        &self,
        method: &str,
        params: Value,
        target_peers: usize,
    ) -> ReadResult<Vec<(String, Value)>> {
        let urls = self.ranked_urls(false);
        if urls.is_empty() {
            return Err(ReadError::NoHealthyEndpoints);
        }
        let body = self.encode_request(method, params);

        let mut join_set = JoinSet::new();
        for url in urls.into_iter().take(target_peers.max(1)) {
            let router = self.clone();
            let req_body = body.clone();
            join_set.spawn(async move {
                let res = router.send_once(&url, req_body).await;
                (url, res)
            });
        }

        let mut successes = Vec::new();
        let mut last_err = None;
        while let Some(joined) = join_set.join_next().await {
            if let Ok((url, res)) = joined {
                match res {
                    Ok(v) => successes.push((url, v)),
                    Err(e) => last_err = Some(e),
                }
            }
        }
        if successes.is_empty() {
            return Err(last_err.unwrap_or(ReadError::NoHealthyEndpoints));
        }
        Ok(successes)
    }
}
