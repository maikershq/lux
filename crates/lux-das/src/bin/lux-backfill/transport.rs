//! Bounded HTTPS range reader. Reject missing or substituted ranges.
use reqwest::{
    Client, StatusCode,
    header::{CONTENT_RANGE, RANGE},
};
use std::{
    io::{Error, Result},
    path::PathBuf,
    time::{Duration, Instant},
};
use tokio::time::sleep;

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

pub struct Reader {
    pub(super) client: Client,
    permit: Option<PathBuf>,
    pub(super) rate: u64,
}

impl Reader {
    pub fn new(permit: Option<PathBuf>, rate: u64) -> Result<Self> {
        let client = Client::builder()
            .user_agent("lux-backfill/0.1 (https://github.com/maikershq/lux)")
            .redirect(reqwest::redirect::Policy::none())
            .no_gzip()
            .no_zstd()
            .connect_timeout(Duration::from_secs(8))
            .timeout(Duration::from_secs(120))
            .build()
            .map_err(|_| Error::other("archive HTTP client"))?;
        Ok(Self {
            client,
            permit,
            rate,
        })
    }
    pub fn check(&self) -> Result<()> {
        if let Some(p) = &self.permit {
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
    pub async fn read(&self, epoch: u64, index: bool, start: u64, n: usize) -> Result<Vec<u8>> {
        self.check()?;
        if !(1..=32 * 1024 * 1024).contains(&n) {
            return Err(Error::other("oversize archive request"));
        }
        let suffix = if index { "-slot-ranges.raw" } else { ".car" };
        let url = format!("https://files.old-faithful.net/{epoch}/epoch-{epoch}{suffix}");
        let mut response = self
            .client
            .get(url)
            .header(RANGE, format!("bytes={start}-{}", start + n as u64 - 1))
            .send()
            .await
            .map_err(|_| Error::other("archive connection failed"))?;
        if response.status() != StatusCode::PARTIAL_CONTENT
            || !response
                .headers()
                .get(CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|s| matches_range(s, start, n))
        {
            return Err(Error::other(format!(
                "expected exact archive range, got {}",
                response.status()
            )));
        }
        let mut body = Vec::with_capacity(n);
        let begin = Instant::now();
        while let Some(bytes) = response
            .chunk()
            .await
            .map_err(|_| Error::other("archive read failed"))?
        {
            if bytes.len() > n - body.len() {
                return Err(Error::other("unexpected bytes"));
            }
            body.extend(bytes);
            if self.rate > 0 {
                let target = Duration::from_secs_f64(body.len() as f64 / self.rate as f64);
                if target > begin.elapsed() + Duration::from_millis(32) {
                    sleep(target.saturating_sub(begin.elapsed())).await;
                }
            }
            self.check()?;
        }
        if body.len() != n {
            return Err(Error::other("short archive range"));
        }
        Ok(body)
    }
}
