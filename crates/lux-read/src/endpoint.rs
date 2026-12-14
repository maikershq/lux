//! Per-endpoint EWMA + rolling p90 latency ring, circuit breaker, and equivocation quarantine state.

use std::time::{Duration, Instant};

use serde::Serialize;

pub(crate) const EWMA_ALPHA: f64 = 0.25;
pub(crate) const CIRCUIT_BREAKER_THRESHOLD: u32 = 3;
pub(crate) const CIRCUIT_BREAKER_COOLDOWN: Duration = Duration::from_secs(15);
pub(crate) const EQUIVOCATION_QUARANTINE: Duration = Duration::from_secs(60);
const LATENCY_RING_LEN: usize = 16;

#[derive(Clone, Debug)]
pub(crate) struct EndpointState {
    pub url: String,
    pub ewma_ms: f64,
    lat_ring: [f64; LATENCY_RING_LEN],
    lat_len: usize,
    lat_cursor: usize,
    pub consecutive_errors: u32,
    pub open_until: Option<Instant>,
    pub total_ok: u64,
    pub total_err: u64,
}

impl EndpointState {
    pub fn new(url: String) -> Self {
        Self {
            url,
            ewma_ms: 50.0,
            lat_ring: [0.0; LATENCY_RING_LEN],
            lat_len: 0,
            lat_cursor: 0,
            consecutive_errors: 0,
            open_until: None,
            total_ok: 0,
            total_err: 0,
        }
    }

    pub fn is_healthy(&self, now: Instant) -> bool {
        self.open_until.is_none_or(|until| now >= until)
    }

    pub fn record_ok(&mut self, ms: f64) {
        self.ewma_ms = if self.total_ok == 0 {
            ms
        } else {
            EWMA_ALPHA * ms + (1.0 - EWMA_ALPHA) * self.ewma_ms
        };
        self.lat_ring[self.lat_cursor] = ms;
        self.lat_cursor = (self.lat_cursor + 1) % LATENCY_RING_LEN;
        if self.lat_len < LATENCY_RING_LEN {
            self.lat_len += 1;
        }
        self.consecutive_errors = 0;
        self.open_until = None;
        self.total_ok += 1;
    }

    pub fn record_err(&mut self) -> bool {
        self.total_err += 1;
        self.consecutive_errors += 1;
        self.ewma_ms = (self.ewma_ms * 1.5).min(10_000.0);
        if self.consecutive_errors >= CIRCUIT_BREAKER_THRESHOLD {
            self.open_until = Some(Instant::now() + CIRCUIT_BREAKER_COOLDOWN);
            return true;
        }
        false
    }

    pub fn penalize_equivocation(&mut self) {
        self.total_err += 1;
        self.consecutive_errors = CIRCUIT_BREAKER_THRESHOLD;
        self.ewma_ms = (self.ewma_ms * 4.0).min(10_000.0);
        self.open_until = Some(Instant::now() + EQUIVOCATION_QUARANTINE);
    }

    pub fn p90_ms(&self) -> Option<f64> {
        if self.lat_len < 4 {
            return None;
        }
        let mut buf = [0.0; LATENCY_RING_LEN];
        buf[..self.lat_len].copy_from_slice(&self.lat_ring[..self.lat_len]);
        let slice = &mut buf[..self.lat_len];
        slice.sort_by(f64::total_cmp);
        let idx = ((self.lat_len * 9) / 10).min(self.lat_len - 1);
        Some(slice[idx])
    }

    pub fn snapshot(&self, now: Instant) -> EndpointSnapshot {
        EndpointSnapshot {
            url: self.url.clone(),
            ewma_ms: (self.ewma_ms * 100.0).round() / 100.0,
            healthy: self.is_healthy(now),
            total_ok: self.total_ok,
            total_err: self.total_err,
        }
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
