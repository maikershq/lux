//! Multi-RPC endpoint pool with per-endpoint cooldowns, Retry-After support,
//! and AIMD inter-request pacing. Never holds a lock across async suspension.
use std::{
    io,
    sync::Mutex,
    time::{Duration, Instant},
};

use reqwest::Url;

const MAX_ENDPOINTS: usize = 8;
const MAX_COOLDOWN: Duration = Duration::from_secs(30);
const MAX_SPACING_MS: u64 = 4_000;
const BASE_THROTTLE_MS: u64 = 500;
const BASE_TRANSIENT_MS: u64 = 250;

pub fn parse_urls(input: &str) -> Result<Vec<Url>, &'static str> {
    let mut urls = Vec::new();
    for raw in input.split(',') {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let url = Url::parse(trimmed).map_err(|_| "invalid RPC URL")?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err("expected HTTP(S) RPC");
        }
        if !urls.contains(&url) {
            urls.push(url);
        }
        if urls.len() > MAX_ENDPOINTS {
            return Err("too many RPC URLs");
        }
    }
    if urls.is_empty() {
        return Err("invalid RPC URL");
    }
    Ok(urls)
}

pub fn parse_retry_after(header: Option<&str>) -> Option<Duration> {
    let secs: u64 = header?.trim().parse().ok()?;
    Some(Duration::from_secs(secs.clamp(1, 60)))
}

struct Endpoint {
    url: Url,
    ready_at: Option<Instant>,
    strikes: u32,
}

struct State {
    endpoints: Vec<Endpoint>,
    cursor: usize,
    base_spacing_ms: u64,
    spacing_ms: u64,
    next_slot: Option<Instant>,
}

pub struct RpcPool {
    state: Mutex<State>,
    len: usize,
}

impl RpcPool {
    pub fn new(urls: Vec<Url>, base_spacing_ms: u64) -> Self {
        let len = urls.len();
        let endpoints = urls
            .into_iter()
            .map(|url| Endpoint {
                url,
                ready_at: None,
                strikes: 0,
            })
            .collect();
        Self {
            state: Mutex::new(State {
                endpoints,
                cursor: 0,
                base_spacing_ms,
                spacing_ms: base_spacing_ms,
                next_slot: None,
            }),
            len,
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn set_base_spacing_ms(&self, ms: u64) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        s.base_spacing_ms = ms;
        if s.spacing_ms < ms {
            s.spacing_ms = ms;
        }
    }

    /// Select the next ready endpoint (or the one with the shortest remaining cooldown)
    /// and compute the wait duration needed before issuing the request.
    pub fn acquire(&self) -> (usize, Url, Duration) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let n = s.endpoints.len();
        let mut best_idx = s.cursor % n;
        let mut best_wait = Duration::MAX;

        for step in 0..n {
            let idx = (s.cursor + step) % n;
            let wait = s.endpoints[idx]
                .ready_at
                .map_or(Duration::ZERO, |t| t.saturating_duration_since(now));
            if wait < best_wait {
                best_wait = wait;
                best_idx = idx;
                if wait.is_zero() {
                    break;
                }
            }
        }
        s.cursor = (best_idx + 1) % n;
        let pacing_wait = s
            .next_slot
            .map_or(Duration::ZERO, |t| t.saturating_duration_since(now));
        let wait = best_wait.max(pacing_wait);
        if s.spacing_ms > 0 {
            s.next_slot = Some(now + wait + Duration::from_millis(s.spacing_ms));
        }
        (best_idx, s.endpoints[best_idx].url.clone(), wait)
    }

    pub fn on_success(&self, idx: usize) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(ep) = s.endpoints.get_mut(idx) {
            ep.strikes = 0;
            ep.ready_at = None;
        }
        let decayed = (s.spacing_ms * 3) / 4;
        s.spacing_ms = decayed.max(s.base_spacing_ms);
    }

    pub fn on_throttle(&self, idx: usize, retry_after: Option<Duration>) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let strikes = if let Some(ep) = s.endpoints.get_mut(idx) {
            ep.strikes = ep.strikes.saturating_add(1).min(8);
            let exp_ms = BASE_THROTTLE_MS.saturating_mul(1u64 << (ep.strikes - 1));
            let jitter = ((idx as u64) * 97 + u64::from(ep.strikes) * 53) % 250;
            let backoff = retry_after
                .unwrap_or_else(|| Duration::from_millis(exp_ms + jitter))
                .min(MAX_COOLDOWN);
            ep.ready_at = Some(now + backoff);
            ep.strikes
        } else {
            1
        };
        if s.endpoints.len() == 1 || strikes >= 2 {
            let next = s.spacing_ms.saturating_mul(2).clamp(250, MAX_SPACING_MS);
            s.spacing_ms = next;
        }
    }

    pub fn on_transient(&self, idx: usize) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        if let Some(ep) = s.endpoints.get_mut(idx) {
            ep.strikes = ep.strikes.saturating_add(1).min(6);
            let exp_ms = BASE_TRANSIENT_MS.saturating_mul(1u64 << (ep.strikes - 1));
            let backoff = Duration::from_millis(exp_ms).min(Duration::from_secs(8));
            ep.ready_at = Some(now + backoff);
        }
    }
}

/// Sleep in short slices while polling a permit check so revoked permits abort quickly.
pub async fn sleep_checked(
    mut remaining: Duration,
    check: &(dyn Fn() -> io::Result<()> + Sync),
) -> io::Result<()> {
    while !remaining.is_zero() {
        check()?;
        let step = remaining.min(Duration::from_millis(200));
        tokio::time::sleep(step).await;
        remaining = remaining.saturating_sub(step);
    }
    check()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_comma_separated_urls_and_rejects_invalid() {
        let urls =
            parse_urls("https://a.example, http://b.example/rpc, https://a.example").unwrap();
        assert_eq!(urls.len(), 2);
        assert!(parse_urls("").is_err());
        assert!(parse_urls("ftp://a.example").is_err());
        assert!(parse_urls("https://a.example,not-a-url").is_err());
        let nine = (0..9)
            .map(|i| format!("https://r{i}.example"))
            .collect::<Vec<_>>()
            .join(",");
        assert!(parse_urls(&nine).is_err());
    }

    #[test]
    fn parses_retry_after_and_clamps() {
        assert_eq!(parse_retry_after(Some("3")), Some(Duration::from_secs(3)));
        assert_eq!(parse_retry_after(Some("0")), Some(Duration::from_secs(1)));
        assert_eq!(
            parse_retry_after(Some("999")),
            Some(Duration::from_secs(60))
        );
        assert_eq!(parse_retry_after(Some("bad")), None);
        assert_eq!(parse_retry_after(None), None);
    }

    #[test]
    fn rotates_away_from_cooled_endpoint_and_decays_spacing() {
        let urls = parse_urls("https://a.example,https://b.example").unwrap();
        let pool = RpcPool::new(urls, 0);
        let (i0, _, w0) = pool.acquire();
        assert_eq!(i0, 0);
        assert!(w0.is_zero());
        pool.on_throttle(0, Some(Duration::from_secs(5)));
        let (i1, u1, w1) = pool.acquire();
        assert_eq!(i1, 1);
        assert_eq!(u1.host_str(), Some("b.example"));
        assert!(w1.is_zero());
        pool.on_throttle(1, Some(Duration::from_secs(2)));
        let (i2, _, w2) = pool.acquire();
        assert_eq!(i2, 1);
        assert!(w2 > Duration::ZERO && w2 <= Duration::from_secs(2));
        pool.on_success(1);
        let (i3, _, w3) = pool.acquire();
        assert_eq!(i3, 1);
        assert!(w3.is_zero());
    }

    #[tokio::test]
    async fn sleep_checked_aborts_on_revoked_permit() {
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let err = sleep_checked(Duration::from_secs(5), &|| {
            if calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed) >= 1 {
                Err(io::Error::other("revoked"))
            } else {
                Ok(())
            }
        })
        .await;
        assert!(err.is_err());
    }

    async fn mock_rpc<F, Fut>(handler: F) -> String
    where
        F: Fn() -> Fut + Clone + Send + Sync + 'static,
        Fut: std::future::Future<Output = (axum::http::StatusCode, String)> + Send + 'static,
    {
        let app = axum::Router::new().route("/", axum::routing::post(handler));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn source_fails_over_and_retries_429_and_503() {
        use axum::http::StatusCode;
        use serde_json::json;
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        let p_hits = Arc::new(AtomicUsize::new(0));
        let p = p_hits.clone();
        let u1 = mock_rpc(move || {
            let p = p.clone();
            async move {
                p.fetch_add(1, Ordering::Relaxed);
                (StatusCode::TOO_MANY_REQUESTS, String::new())
            }
        })
        .await;
        let u2 = mock_rpc(|| async {
            (
                StatusCode::OK,
                json!({"jsonrpc":"2.0","id":1,"result":[100,101]}).to_string(),
            )
        })
        .await;
        let s = crate::source::Source::new(&format!("{u1},{u2}")).unwrap();
        let slots: Vec<u64> = s.call("getBlocksWithLimit", json!([]), 4096).await.unwrap();
        assert_eq!(slots, [100, 101]);
        assert_eq!(p_hits.load(Ordering::Relaxed), 1);

        let r_hits = Arc::new(AtomicUsize::new(0));
        let r = r_hits.clone();
        let u3 = mock_rpc(move || {
            let r = r.clone();
            async move {
                match r.fetch_add(1, Ordering::Relaxed) {
                    0 => (StatusCode::SERVICE_UNAVAILABLE, String::new()),
                    1 => (
                        StatusCode::OK,
                        json!({"jsonrpc":"2.0","id":1,"error":{"code":-32429}}).to_string(),
                    ),
                    _ => (
                        StatusCode::OK,
                        json!({"jsonrpc":"2.0","id":1,"result":42}).to_string(),
                    ),
                }
            }
        })
        .await;
        let s2 = crate::source::Source::new(&u3).unwrap().with_retries(4);
        assert_eq!(
            s2.call::<u64>("getSlot", json!([]), 4096).await.unwrap(),
            42
        );
        assert_eq!(r_hits.load(Ordering::Relaxed), 3);
    }
}
