//! Bounded transport for finalized account reads and optional DAS witnesses.
//! Supports comma-separated multi-RPC pools with AIMD pacing and Retry-After backoff.
//! Never echo upstream URLs or RPC error bodies.
use std::{io, time::Duration};

use lux_wire::types::Pubkey;
use reqwest::{Client, redirect};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};

use crate::{
    Error, Filter,
    core::{self, Account, PROGRAM, Record},
    rpc_pool::{RpcPool, parse_retry_after, parse_urls, sleep_checked},
};

const MAX_DISCOVERY: usize = 8 * 1024 * 1024;
pub(crate) const MAX_PAGE: usize = 512 * 1024;

pub struct Source {
    http: Client,
    pool: RpcPool,
    max_retries: usize,
}

#[derive(Deserialize)]
pub struct Context {
    pub slot: u64,
}

#[derive(Deserialize)]
pub struct Answer<T> {
    pub context: Context,
    pub value: Vec<T>,
}

#[derive(Deserialize)]
struct RpcError {
    code: i64,
}

#[derive(Deserialize)]
struct Response<T> {
    jsonrpc: String,
    id: Option<u64>,
    result: Option<T>,
    error: Option<RpcError>,
}

#[derive(Deserialize)]
struct Header {
    owner: String,
    executable: bool,
}

#[derive(Deserialize)]
struct Hit {
    #[serde(deserialize_with = "parse_key")]
    pubkey: Pubkey,
    account: Header,
}

fn parse_key<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Pubkey, D::Error> {
    let key = <&str>::deserialize(d)?;
    if key.len() > 44 {
        return Err(serde::de::Error::custom("oversized public key"));
    }
    key.parse().map_err(serde::de::Error::custom)
}

pub(crate) fn throttled(reply: &Value) -> bool {
    reply
        .as_array()
        .map_or(std::slice::from_ref(reply), Vec::as_slice)
        .iter()
        .any(|row| matches!(row["error"]["code"].as_i64(), Some(429 | -32429)))
}

enum AttemptError {
    Throttled(Option<Duration>),
    Transient,
    Fatal(Error),
}

impl Source {
    pub fn new(urls: &str) -> Result<Self, &'static str> {
        let parsed = parse_urls(urls)?;
        let default_retries = parsed.len().saturating_sub(1);
        let http = Client::builder()
            .redirect(redirect::Policy::none())
            .timeout(Duration::from_secs(15))
            .build()
            .map_err(|_| "cannot create RPC client")?;
        Ok(Self {
            http,
            pool: RpcPool::new(parsed, 0),
            max_retries: default_retries,
        })
    }

    /// Enable adaptive retry/backoff (for backfill, census, and signature discovery).
    pub fn with_retries(mut self, attempts: usize) -> Self {
        self.max_retries = attempts.max(self.pool.len().saturating_sub(1));
        self
    }

    /// Set minimum baseline inter-request spacing in milliseconds.
    pub fn with_pacing_ms(self, ms: u64) -> Self {
        self.pool.set_base_spacing_ms(ms);
        self
    }

    pub(crate) async fn read<T: DeserializeOwned>(
        &self,
        method: &str,
        params: Value,
        cap: usize,
    ) -> Result<Answer<T>, Error> {
        let answer: Answer<T> = self.call(method, params, cap).await?;
        if answer.context.slot == 0 {
            return Err(Error::Malformed);
        }
        Ok(answer)
    }

    pub(crate) async fn call<T: DeserializeOwned>(
        &self,
        method: &str,
        params: Value,
        cap: usize,
    ) -> Result<T, Error> {
        self.call_checked(method, params, cap, &|| Ok(())).await
    }

    pub(crate) async fn call_checked<T: DeserializeOwned>(
        &self,
        method: &str,
        params: Value,
        cap: usize,
        check: &(dyn Fn() -> io::Result<()> + Sync),
    ) -> Result<T, Error> {
        let request = json!({"jsonrpc":"2.0","id":1,"method":method,"params":params});
        let mut attempt = 0;
        loop {
            check().map_err(|_| Error::Upstream)?;
            let (idx, url, wait) = self.pool.acquire();
            if !wait.is_zero() && sleep_checked(wait, check).await.is_err() {
                return Err(Error::Upstream);
            }
            match self.post_once::<Response<T>>(&url, &request, cap).await {
                Ok(response) => {
                    if response
                        .error
                        .as_ref()
                        .is_some_and(|e| matches!(e.code, 429 | -32429))
                    {
                        self.pool.on_throttle(idx, None);
                        if attempt < self.max_retries {
                            attempt += 1;
                            continue;
                        }
                        return Err(Error::Busy);
                    }
                    self.pool.on_success(idx);
                    if response.jsonrpc != "2.0" || response.id != Some(1) {
                        return Err(Error::Malformed);
                    }
                    if let Some(err) = response.error {
                        return Err(match err.code {
                            _ if response.result.is_some() => Error::Malformed,
                            -32016 => Error::Behind,
                            _ => Error::Upstream,
                        });
                    }
                    return response.result.ok_or(Error::Malformed);
                }
                Err(AttemptError::Throttled(retry_after)) => {
                    self.pool.on_throttle(idx, retry_after);
                    if attempt < self.max_retries {
                        attempt += 1;
                        continue;
                    }
                    return Err(Error::Busy);
                }
                Err(AttemptError::Transient) => {
                    self.pool.on_transient(idx);
                    if attempt < self.max_retries {
                        attempt += 1;
                        continue;
                    }
                    return Err(Error::Upstream);
                }
                Err(AttemptError::Fatal(e)) => return Err(e),
            }
        }
    }

    pub(crate) async fn post<T: DeserializeOwned>(
        &self,
        request: &Value,
        cap: usize,
    ) -> Result<T, Error> {
        let mut attempt = 0;
        loop {
            let (idx, url, wait) = self.pool.acquire();
            if !wait.is_zero() {
                tokio::time::sleep(wait).await;
            }
            match self.post_once::<T>(&url, request, cap).await {
                Ok(val) => {
                    self.pool.on_success(idx);
                    return Ok(val);
                }
                Err(AttemptError::Throttled(retry_after)) => {
                    self.pool.on_throttle(idx, retry_after);
                    if attempt < self.max_retries {
                        attempt += 1;
                        continue;
                    }
                    return Err(Error::Busy);
                }
                Err(AttemptError::Transient) => {
                    self.pool.on_transient(idx);
                    if attempt < self.max_retries {
                        attempt += 1;
                        continue;
                    }
                    return Err(Error::Upstream);
                }
                Err(AttemptError::Fatal(e)) => return Err(e),
            }
        }
    }

    async fn post_once<T: DeserializeOwned>(
        &self,
        url: &reqwest::Url,
        request: &Value,
        cap: usize,
    ) -> Result<T, AttemptError> {
        let mut res = self
            .http
            .post(url.clone())
            .json(request)
            .send()
            .await
            .map_err(|_| AttemptError::Transient)?;
        let status = res.status().as_u16();
        let retry_after = parse_retry_after(
            res.headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
        );
        if status == 429 {
            return Err(AttemptError::Throttled(retry_after));
        }
        if matches!(status, 502 | 503 | 504 | 520..=529) {
            return Err(AttemptError::Transient);
        }
        let bad_request = status == 400;
        if !res.status().is_success() && !bad_request {
            return Err(AttemptError::Fatal(Error::Upstream));
        }
        let mut body = Vec::new();
        while let Some(bytes) = res.chunk().await.map_err(|_| AttemptError::Transient)? {
            if bytes.len() > cap - body.len() {
                return Err(AttemptError::Fatal(Error::TooLarge));
            }
            body.extend_from_slice(&bytes);
        }
        if bad_request {
            // Some providers use HTTP 400 for both unsupported batches and rate limits.
            if serde_json::from_slice(&body).as_ref().is_ok_and(throttled) {
                return Err(AttemptError::Throttled(retry_after));
            }
            return Err(AttemptError::Fatal(if request.is_array() {
                Error::Method
            } else {
                Error::Upstream
            }));
        }
        serde_json::from_slice(&body).map_err(|_| AttemptError::Fatal(Error::Malformed))
    }

    pub(crate) async fn discover(&self, filter: Filter) -> Result<(Box<[Pubkey]>, u64), Error> {
        let mut filters = vec![json!({"memcmp":{"offset":0,"bytes":"2"}})];
        if let Some(owner) = filter.owner {
            filters.push(json!({"memcmp":{"offset":1,"bytes":owner}}));
        }
        if let Some(collection) = filter.collection {
            filters.push(json!({"memcmp":{"offset":33,"bytes":"3"}}));
            filters.push(json!({"memcmp":{"offset":34,"bytes":collection}}));
        }
        let result: Answer<Hit> = self
            .read(
                "getProgramAccounts",
                json!([PROGRAM,{
                    "commitment":"finalized","encoding":"base64","withContext":true,
                    "filters":filters, "dataSlice":{"offset":0,"length":0}
                }]),
                MAX_DISCOVERY,
            )
            .await?;
        if result.value.len() > 32_768 {
            return Err(Error::TooLarge);
        }
        let mut ids = Vec::with_capacity(result.value.len());
        for hit in result.value {
            if hit.account.executable || hit.account.owner != PROGRAM {
                return Err(Error::Malformed);
            }
            ids.push(hit.pubkey);
        }
        ids.sort_unstable();
        if ids.windows(2).any(|p| p[0] == p[1]) {
            return Err(Error::Malformed);
        }
        Ok((ids.into_boxed_slice(), result.context.slot))
    }

    pub(crate) async fn accounts(
        &self,
        chunk: &[Pubkey],
        floor: u64,
        offset: usize,
        length: usize,
    ) -> Result<(Vec<Option<Account>>, u64), Error> {
        if chunk.is_empty() || chunk.len() > 100 {
            return Err(Error::Params);
        }
        let fetch = || {
            self.read(
                "getMultipleAccounts",
                json!([chunk,{
                    "encoding":"base64","commitment":"finalized","minContextSlot":floor,
                    "dataSlice":{"offset":offset,"length":length}
                }]),
                MAX_PAGE,
            )
        };
        // Load-balanced RPCs can route hydration to a replica one slot behind discovery.
        let result: Answer<Option<Account>> = match fetch().await {
            Err(Error::Behind) if floor > 0 => {
                tokio::time::sleep(Duration::from_millis(450)).await;
                fetch().await?
            }
            other => other?,
        };
        if result.value.len() != chunk.len() || result.context.slot < floor {
            return Err(Error::Malformed);
        }
        Ok((result.value, result.context.slot))
    }

    pub(crate) async fn hydrate(
        &self,
        ids: &[Pubkey],
        floor: u64,
    ) -> Result<Vec<Option<Record>>, Error> {
        let mut rows = Vec::with_capacity(ids.len());
        for chunk in ids.chunks(100) {
            let (values, _) = self.accounts(chunk, floor, 0, core::PREFIX).await?;
            for (&id, account) in chunk.iter().zip(values) {
                rows.push(core::decode(id, account)?);
            }
        }
        Ok(rows)
    }
}
