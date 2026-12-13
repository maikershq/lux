//! EWMA latency-scored, circuit-broken, hedged HTTP/2+zstd JSON-RPC router.

use std::{
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use reqwest::Client;
use serde::Serialize;
use serde_json::{Value, json};
use tokio::task::JoinSet;
use tracing::debug;

use crate::{ReadError, ReadResult, cache::ReadMetrics};

const EWMA_ALPHA: f64 = 0.25;
const CIRCUIT_BREAKER_THRESHOLD: u32 = 3;
const CIRCUIT_BREAKER_COOLDOWN: Duration = Duration::from_secs(15);
const SPREAD_MAX_PEERS: usize = 4;
const SPREAD_LATENCY_FACTOR: f64 = 1.5;

#[derive(Clone, Debug)]
struct EndpointState {
    url: String,
    ewma_ms: f64,
    consecutive_errors: u32,
    open_until: Option<Instant>,
    total_ok: u64,
    total_err: u64,
}

impl EndpointState {
    fn new(url: String) -> Self {
        Self {
            url,
            ewma_ms: 50.0,
            consecutive_errors: 0,
            open_until: None,
            total_ok: 0,
            total_err: 0,
        }
    }

    fn is_healthy(&self, now: Instant) -> bool {
        self.open_until.is_none_or(|until| now >= until)
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct EndpointSnapshot {
    pub url: String,
    pub ewma_ms: f64,
    pub healthy: bool,
    pub total_ok: u64,
    pub total_err: u64,
}

/// Multi-endpoint JSON-RPC router with EWMA scoring, circuit breaker, and tail-latency hedging.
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
            .map(|e| EndpointSnapshot {
                url: e.url.clone(),
                ewma_ms: (e.ewma_ms * 100.0).round() / 100.0,
                healthy: e.is_healthy(now),
                total_ok: e.total_ok,
                total_err: e.total_err,
            })
            .collect()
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

    fn record_ok(&self, url: &str, elapsed: Duration) {
        let ms = elapsed.as_secs_f64() * 1000.0;
        let mut eps = self.endpoints.write().expect("endpoints lock");
        if let Some(ep) = eps.iter_mut().find(|e| e.url == url) {
            ep.ewma_ms = if ep.total_ok == 0 {
                ms
            } else {
                EWMA_ALPHA * ms + (1.0 - EWMA_ALPHA) * ep.ewma_ms
            };
            ep.consecutive_errors = 0;
            ep.open_until = None;
            ep.total_ok += 1;
        }
    }

    fn record_err(&self, url: &str) {
        self.metrics.rpc_errors.fetch_add(1, Ordering::Relaxed);
        let mut eps = self.endpoints.write().expect("endpoints lock");
        if let Some(ep) = eps.iter_mut().find(|e| e.url == url) {
            ep.total_err += 1;
            ep.consecutive_errors += 1;
            ep.ewma_ms = (ep.ewma_ms * 1.5).min(10_000.0);
            if ep.consecutive_errors >= CIRCUIT_BREAKER_THRESHOLD {
                ep.open_until = Some(Instant::now() + CIRCUIT_BREAKER_COOLDOWN);
                debug!(%url, "opened rpc circuit breaker");
            }
        }
    }

    async fn send_once(&self, url: &str, body: &Value) -> ReadResult<Value> {
        self.metrics.rpc_calls.fetch_add(1, Ordering::Relaxed);
        let start = Instant::now();
        let resp = self.http.post(url).json(body).send().await;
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
            // Transport/overload errors trip breaker; pure user errors (-32602) do not.
            if code != -32602 {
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

    /// Executes a JSON-RPC call with EWMA load-spreading, tail hedging, and automatic failover.
    pub async fn call(&self, method: &str, params: Value) -> ReadResult<Value> {
        let urls = self.ranked_urls(true);
        if urls.is_empty() {
            return Err(ReadError::NoHealthyEndpoints);
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let body = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });

        let mut last_err: Option<ReadError> = None;
        let mut idx = 0;

        while idx < urls.len() {
            let primary_url = urls[idx].clone();
            if idx + 1 < urls.len() && !self.hedge_after.is_zero() {
                let secondary_url = urls[idx + 1].clone();
                let mut primary = Box::pin(self.send_once(&primary_url, &body));
                tokio::select! {
                    res = &mut primary => match res {
                        Ok(v) => return Ok(v),
                        Err(e) => {
                            last_err = Some(e);
                            idx += 1;
                        }
                    },
                    _ = tokio::time::sleep(self.hedge_after) => {
                        let secondary = Box::pin(self.send_once(&secondary_url, &body));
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
                match self.send_once(&primary_url, &body).await {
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

    /// Dispatches the same JSON-RPC request concurrently to up to `target_peers` distinct healthy
    /// endpoints for multi-peer quorum verification.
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
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let body = Arc::new(json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        }));

        let mut join_set = JoinSet::new();
        for url in urls.into_iter().take(target_peers.max(1)) {
            let router = self.clone();
            let body = body.clone();
            join_set.spawn(async move {
                let res = router.send_once(&url, &body).await;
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
