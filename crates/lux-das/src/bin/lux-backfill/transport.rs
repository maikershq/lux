//! Bounded HTTPS range reader with shared token-bucket pacing and transient retry.
//! Rejects missing or substituted ranges.
use reqwest::{
    Client, StatusCode,
    header::{CONTENT_RANGE, RANGE, RETRY_AFTER},
};
use std::{
    io::{Error, Result},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::time::{sleep, timeout};

const MAX_RETRIES: usize = 12;
const POOL_CLIENTS: usize = 12;
const CHUNK_STALL_TIMEOUT: Duration = Duration::from_secs(20);
const HEDGE_AFTER: Duration = Duration::from_millis(2500);
const HEDGE_MIN_BYTES: usize = 4 << 20;
const BAN_MARGIN_SECS: u64 = 15;

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub fn parse_pause_hint(body: &str) -> Option<Duration> {
    let lower = body.to_ascii_lowercase();
    let idx = lower.find("paused for ")?;
    let mut parts = lower[idx + "paused for ".len()..].split_whitespace();
    let n: u64 = parts.next()?.parse().ok()?;
    let unit = parts
        .next()?
        .trim_matches(|c: char| !c.is_ascii_alphabetic());
    if unit.starts_with("min") {
        Some(Duration::from_secs(n.clamp(1, 180) * 60))
    } else if unit.starts_with("sec") {
        Some(Duration::from_secs(n.clamp(1, 3600)))
    } else if unit.starts_with("hour") || unit == "hr" || unit == "hrs" {
        Some(Duration::from_secs(n.clamp(1, 3) * 3600))
    } else {
        None
    }
}

struct BanGate {
    until_ms: AtomicU64,
}

impl BanGate {
    fn new() -> Self {
        Self {
            until_ms: AtomicU64::new(0),
        }
    }

    fn note_pause(&self, wait: Duration) {
        let secs = wait
            .as_secs()
            .clamp(1, 3600)
            .saturating_add(BAN_MARGIN_SECS);
        let target = now_ms().saturating_add(secs * 1000);
        let _ = self.until_ms.fetch_max(target, Ordering::Relaxed);
    }

    fn remaining(&self) -> Duration {
        let until = self.until_ms.load(Ordering::Relaxed);
        let rem = until.saturating_sub(now_ms());
        Duration::from_millis(rem)
    }
}

pub fn matches_range(s: &str, start: u64, bytes: usize) -> bool {
    let Some((ends, size)) = s.split_once('/') else {
        return false;
    };
    let Some(end) = start
        .checked_add(bytes as u64)
        .and_then(|n| n.checked_sub(1))
    else {
        return false;
    };
    ends == format!("bytes {start}-{end}") && size.parse::<u64>().is_ok_and(|n| n > end)
}

struct Pacer {
    rate: u64,
    next_at: Mutex<Instant>,
}

impl Pacer {
    fn new(rate: u64) -> Self {
        Self {
            rate,
            next_at: Mutex::new(Instant::now()),
        }
    }

    fn reserve(&self, bytes: usize) -> Duration {
        if self.rate == 0 || bytes == 0 {
            return Duration::ZERO;
        }
        let cost = Duration::from_secs_f64(bytes as f64 / self.rate as f64);
        let now = Instant::now();
        let mut next = self.next_at.lock().unwrap_or_else(|e| e.into_inner());
        let base = if *next > now { *next } else { now };
        *next = base + cost;
        base.saturating_duration_since(now)
    }
}

struct Inner {
    clients: Vec<Client>,
    next_client: AtomicUsize,
    ban: BanGate,
    permit: Option<PathBuf>,
    pacer: Pacer,
    rate: u64,
}

#[derive(Clone)]
pub struct Reader {
    inner: Arc<Inner>,
}

impl Reader {
    pub fn new(permit: Option<PathBuf>, rate: u64) -> Result<Self> {
        let mut clients = Vec::with_capacity(POOL_CLIENTS);
        for _ in 0..POOL_CLIENTS {
            let client = Client::builder()
                .user_agent("lux-backfill/0.1 (https://github.com/maikershq/lux)")
                .redirect(reqwest::redirect::Policy::none())
                .no_gzip()
                .no_zstd()
                .tcp_nodelay(true)
                .http2_adaptive_window(true)
                .http2_initial_stream_window_size(4 * 1024 * 1024)
                .http2_initial_connection_window_size(16 * 1024 * 1024)
                .pool_max_idle_per_host(8)
                .connect_timeout(Duration::from_secs(8))
                .timeout(Duration::from_secs(45))
                .build()
                .map_err(|_| Error::other("archive HTTP client"))?;
            clients.push(client);
        }
        Ok(Self {
            inner: Arc::new(Inner {
                clients,
                next_client: AtomicUsize::new(0),
                ban: BanGate::new(),
                permit,
                pacer: Pacer::new(rate),
                rate,
            }),
        })
    }

    pub fn client(&self) -> &Client {
        &self.inner.clients[0]
    }

    fn pick_client(&self) -> &Client {
        let idx = self.inner.next_client.fetch_add(1, Ordering::Relaxed);
        &self.inner.clients[idx % self.inner.clients.len()]
    }

    pub fn rate(&self) -> u64 {
        self.inner.rate
    }

    pub fn check(&self) -> Result<()> {
        if let Some(p) = &self.inner.permit {
            let recent = p
                .metadata()
                .and_then(|m| m.modified())
                .ok()
                .and_then(|m| m.elapsed().ok())
                .is_some_and(|t| t < Duration::from_secs(15));
            if !recent {
                return Err(Error::other("no fresh backfill permit"));
            }
        }
        Ok(())
    }

    async fn sleep_checked(&self, mut dur: Duration) -> Result<()> {
        while !dur.is_zero() {
            self.check()?;
            let step = dur.min(Duration::from_millis(200));
            sleep(step).await;
            dur = dur.saturating_sub(step);
        }
        self.check()
    }

    pub async fn read(&self, epoch: u64, index: bool, start: u64, n: usize) -> Result<Vec<u8>> {
        self.check()?;
        if !(1..=96 * 1024 * 1024).contains(&n) {
            return Err(Error::other("oversize archive request"));
        }
        let suffix = if index { "-slot-ranges.raw" } else { ".car" };
        let url = format!("https://files.old-faithful.net/{epoch}/epoch-{epoch}{suffix}");
        let range_hdr = format!("bytes={start}-{}", start + n as u64 - 1);

        let mut attempt = 0usize;
        loop {
            self.check()?;
            let ban_rem = self.inner.ban.remaining();
            if !ban_rem.is_zero() {
                self.sleep_checked(ban_rem).await?;
            }
            let res = if n >= HEDGE_MIN_BYTES && attempt == 0 {
                self.read_hedged(&url, &range_hdr, start, n).await
            } else {
                self.read_once(&url, &range_hdr, start, n).await
            };
            match res {
                Ok(body) => return Ok(body),
                Err((transient, retry_after, err)) => {
                    if !transient || attempt >= MAX_RETRIES {
                        return Err(err);
                    }
                    attempt += 1;
                    let base_ms = 400u64.saturating_mul(1u64 << (attempt - 1)).min(15_000);
                    let jitter = (start ^ (attempt as u64 * 97)) % 250;
                    let wait = retry_after.unwrap_or(Duration::from_millis(base_ms + jitter));
                    self.sleep_checked(wait).await?;
                }
            }
        }
    }

    async fn read_hedged(
        &self,
        url: &str,
        range_hdr: &str,
        start: u64,
        n: usize,
    ) -> std::result::Result<Vec<u8>, (bool, Option<Duration>, Error)> {
        let primary = self.read_once(url, range_hdr, start, n);
        tokio::pin!(primary);
        tokio::select! {
            res = &mut primary => res,
            _ = sleep(HEDGE_AFTER) => {
                if !self.inner.ban.remaining().is_zero() {
                    return primary.await;
                }
                let hedge = self.read_once(url, range_hdr, start, n);
                tokio::pin!(hedge);
                tokio::select! {
                    r1 = &mut primary => match r1 {
                        Ok(b) => Ok(b),
                        Err(_) => hedge.await,
                    },
                    r2 = &mut hedge => match r2 {
                        Ok(b) => Ok(b),
                        Err(_) => primary.await,
                    },
                }
            }
        }
    }

    async fn read_once(
        &self,
        url: &str,
        range_hdr: &str,
        start: u64,
        n: usize,
    ) -> std::result::Result<Vec<u8>, (bool, Option<Duration>, Error)> {
        let response = self
            .pick_client()
            .get(url)
            .header(RANGE, range_hdr)
            .send()
            .await
            .map_err(|_| (true, None, Error::other("archive connection failed")))?;
        let status = response.status();
        let retry_after = response
            .headers()
            .get(RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok())
            .map(|s| Duration::from_secs(s.clamp(1, 3600)));
        if status == StatusCode::TOO_MANY_REQUESTS
            || status.is_server_error()
            || matches!(status.as_u16(), 520..=529)
        {
            let mut wait = retry_after;
            if status == StatusCode::TOO_MANY_REQUESTS {
                if let Ok(Ok(body)) = timeout(Duration::from_secs(2), response.text()).await
                    && let Some(hint) = parse_pause_hint(&body)
                {
                    wait = Some(wait.map_or(hint, |w| w.max(hint)));
                    self.inner.ban.note_pause(hint);
                } else if let Some(w) = wait
                    && w >= Duration::from_secs(30)
                {
                    self.inner.ban.note_pause(w);
                }
            }
            return Err((true, wait, Error::other(format!("archive HTTP {status}"))));
        }
        let full_ok =
            status == StatusCode::OK && start == 0 && response.content_length() == Some(n as u64);
        let partial_ok = status == StatusCode::PARTIAL_CONTENT
            && response
                .headers()
                .get(CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|s| matches_range(s, start, n));
        if !full_ok && !partial_ok {
            return Err((
                false,
                None,
                Error::other(format!("expected exact archive range, got {status}")),
            ));
        }
        let mut response = response;
        let mut body = Vec::with_capacity(n);
        loop {
            let next = timeout(CHUNK_STALL_TIMEOUT, response.chunk())
                .await
                .map_err(|_| (true, None, Error::other("archive chunk stalled")))?
                .map_err(|_| (true, None, Error::other("archive read failed")))?;
            let Some(bytes) = next else {
                break;
            };
            if bytes.len() > n - body.len() {
                return Err((false, None, Error::other("unexpected bytes")));
            }
            let len = bytes.len();
            body.extend(bytes);
            let wait = self.inner.pacer.reserve(len);
            if wait > Duration::from_millis(16) {
                self.sleep_checked(wait)
                    .await
                    .map_err(|e| (false, None, e))?;
            } else {
                self.check().map_err(|e| (false, None, e))?;
            }
        }
        if body.len() != n {
            return Err((true, None, Error::other("short archive range")));
        }
        Ok(body)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_cdn_pause_hints_and_tracks_ban_gate() {
        assert_eq!(
            parse_pause_hint("Rate limit exceeded; this IP is paused for 15 minutes."),
            Some(Duration::from_secs(900))
        );
        assert_eq!(
            parse_pause_hint("Paused for 45 seconds"),
            Some(Duration::from_secs(45))
        );
        assert_eq!(
            parse_pause_hint("paused for 2 hours due to abuse"),
            Some(Duration::from_secs(7200))
        );
        assert_eq!(parse_pause_hint("too_many_requests"), None);
        let gate = BanGate::new();
        assert!(gate.remaining().is_zero());
        gate.note_pause(Duration::from_secs(1));
        assert!(gate.remaining() >= Duration::from_secs(10));
    }
}
