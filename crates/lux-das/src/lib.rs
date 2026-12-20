//! A read-only, on-demand subset of DAS for Core, Token Metadata and Bubblegum.
#[cfg(feature = "archive")]
pub mod archive;
mod catalog;
mod collection;
#[cfg(test)]
mod compact_tests;
mod core;
mod events;
mod history;
mod import;
mod index;
mod legacy;
mod local;
mod metadata;
mod mint;
mod mixed;
mod packed;
mod proof;
mod record;
mod replay_page;
mod rpc_pool;
#[cfg(test)]
mod scale;
pub mod source;
mod store;
mod tiles;

use std::{sync::Arc, time::Duration};

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, State},
    http::StatusCode,
    routing::{get, post},
};
use lux_wire::types::Pubkey;
use serde_json::{Value, json};
use tokio::sync::Semaphore;

use crate::{index::Index, source::Source};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Filter {
    owner: Option<Pubkey>,
    collection: Option<Pubkey>,
}

#[derive(Debug)]
enum Error {
    Incomplete,
    Storage,
    Proof,
    Witness,
    Invalid,
    Params,
    Method,
    Unsupported,
    Upstream,
    Behind,
    Malformed,
    Changed,
    TooLarge,
    Busy,
}

impl Error {
    fn details(&self) -> (i64, &'static str) {
        match self {
            Self::Incomplete => (-32008, "local tree history incomplete or unavailable"),
            Self::Storage => (-32009, "local tree storage error"),
            Self::Proof => (-32006, "invalid or stale asset proof"),
            Self::Witness => (-32007, "DAS witness endpoint required"),
            Self::Invalid => (-32600, "invalid JSON-RPC request"),
            Self::Params => (-32602, "invalid or unsupported parameters"),
            Self::Method => (-32601, "method outside Lux DAS coverage"),
            Self::Unsupported => (-32004, "missing or unsupported asset"),
            Self::Upstream => (-32001, "Solana RPC unavailable or query refused"),
            Self::Behind => (-32016, "RPC has not reached the discovery slot"),
            Self::Malformed => (-32002, "invalid or truncated RPC data"),
            Self::Changed => (-32003, "membership changed or incomplete discovery, retry"),
            Self::TooLarge => (-32005, "response exceeds local capacity"),
            Self::Busy => (-32429, "service or Solana RPC busy"),
        }
    }
}

struct Service {
    source: Source,
    local: Option<local::Local>,
    witness: Option<Source>,
    index: Index,
    permits: Semaphore,
}

pub fn router(rpc: &str) -> Result<Router, &'static str> {
    router_with_witness(rpc, None)
}

pub fn router_with_witness(rpc: &str, witness: Option<&str>) -> Result<Router, &'static str> {
    build(rpc, witness, None, Duration::ZERO)
}

pub fn router_local(
    rpc: &str,
    path: &str,
    trees: Vec<Pubkey>,
    interval: Duration,
    delay: Duration,
) -> Result<Router, &'static str> {
    if interval.is_zero() {
        return Err("sync interval cannot be zero");
    }
    let index =
        local::Local::new(path, trees, delay).map_err(|_| "invalid trees or index database")?;
    build(rpc, None, Some(index), interval)
}

/// Discover both compression programs and schedule local replay.
pub fn router_chain(
    rpc: &str,
    path: &str,
    interval: Duration,
    delay: Duration,
    max_bytes: Option<u64>,
) -> Result<Router, &'static str> {
    router_chain_batched(rpc, path, interval, delay, max_bytes, 1)
}

/// Enable up to eight archival transactions per request. A rejected batch switches to singles.
pub fn router_chain_batched(
    rpc: &str,
    path: &str,
    interval: Duration,
    delay: Duration,
    max_bytes: Option<u64>,
    batch: usize,
) -> Result<Router, &'static str> {
    if !(1..=8).contains(&batch) {
        return Err("history batch must be between 1 and 8");
    }
    if interval.is_zero() {
        return Err("sync interval cannot be zero");
    }
    let local = local::Local::chain(path, delay, max_bytes, batch)
        .map_err(|_| "invalid index database or size limit")?;
    build(rpc, None, Some(local), interval)
}

/// Offline mode requires exclusive access to the index. Imported events stay unpublished.
pub async fn import_chain(
    rpc: &str,
    path: &str,
    max_bytes: Option<u64>,
    input: impl std::io::BufRead,
) -> Result<Value, &'static str> {
    let source = Source::new(rpc)?;
    let run = async {
        let snap = catalog::Census::read(&source, [0, 0]).await?;
        let mut db = store::Store::full(path, max_bytes)?;
        db.reconcile(&snap)?;
        let mut summary = import::load(input, &snap.entries, &mut db)?;
        summary["catalog"] = db.chain_stats()?;
        Ok::<_, Error>(summary)
    };
    run.await.map_err(|e| e.details().1)
}

fn build(
    rpc: &str,
    witness: Option<&str>,
    local: Option<local::Local>,
    interval: Duration,
) -> Result<Router, &'static str> {
    let state = Arc::new(Service {
        local,
        source: Source::new(rpc)?,
        witness: witness.map(Source::new).transpose()?,
        index: Index::default(),
        permits: Semaphore::new(4),
    });
    if state.local.is_some() {
        local::Local::start(&state, interval)
    }
    Ok(Router::new()
        .route("/", post(handle))
        .route("/health", get(health))
        .layer(DefaultBodyLimit::max(16 * 1024))
        .with_state(state))
}

async fn health(State(s): State<Arc<Service>>) -> Json<Value> {
    Json(
        json!({"status":"ok","scope":["MplCoreAsset","MplCoreCollection","TokenMetadata","BubblegumV1","BubblegumV2"],"witness":s.witness.is_some(),
        "local":s.local.as_ref().map(|l|l.stats().unwrap_or_else(|_|json!({"error":"storage"}))),"cache":s.index.stats().await}),
    )
}

async fn handle(
    State(s): State<Arc<Service>>,
    Json(req): Json<Value>,
) -> (StatusCode, Json<Value>) {
    let id = req
        .get("id")
        .filter(|v| v.is_number() || v.is_string())
        .cloned()
        .unwrap_or(Value::Null);
    let response = match s.permits.try_acquire() {
        Ok(_permit) => tokio::time::timeout(Duration::from_secs(20), s.dispatch(&req))
            .await
            .unwrap_or(Err(Error::Upstream)),
        Err(_) => Err(Error::Busy),
    };
    match response {
        Ok(result) => (
            StatusCode::OK,
            Json(json!({"jsonrpc":"2.0","id":id,"result":result})),
        ),
        Err(e) => {
            let (code, message) = e.details();
            let status = if matches!(e, Error::Busy) {
                StatusCode::TOO_MANY_REQUESTS
            } else {
                StatusCode::OK
            };
            (
                status,
                Json(json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})),
            )
        }
    }
}

fn key(v: &Value) -> Result<Pubkey, Error> {
    v.as_str()
        .filter(|s| s.len() <= 44)
        .and_then(|s| s.parse().ok())
        .ok_or(Error::Params)
}

fn pda(program: &str, seeds: &[&[u8]]) -> Result<Pubkey, Error> {
    use solana_address::Address;
    let program: Pubkey = program.parse().map_err(|_| Error::Malformed)?;
    Address::try_find_program_address(seeds, &Address::new_from_array(program.0))
        .map(|(x, _)| Pubkey(x.to_bytes()))
        .ok_or(Error::Malformed)
}

impl Service {
    async fn dispatch(&self, req: &Value) -> Result<Value, Error> {
        if req["jsonrpc"] != "2.0" || !(req["id"].is_number() || req["id"].is_string()) {
            return Err(Error::Invalid);
        }
        let method = req["method"].as_str().ok_or(Error::Invalid)?;
        let params = &req["params"];
        let obj = params.as_object().ok_or(Error::Params)?;
        let allow = |names: &[&str]| {
            if obj.keys().all(|k| names.contains(&k.as_str())) {
                Ok(())
            } else {
                Err(Error::Params)
            }
        };
        let mut filter = Filter {
            owner: None,
            collection: None,
        };
        match method {
            "verifyAssetProof" => {
                allow(&["asset", "proof"])?;
                let id = key(&params["asset"]["id"])?;
                let path = proof::Path::parse(id, &params["asset"], &params["proof"])?;
                let slot = proof::anchor(&self.source, std::slice::from_ref(&path)).await?;
                return Ok(json!({"verified":true,"scope":"leaf","id":id,"slot":slot,
                    "root":path.root,"owner":path.asset["ownership"]["owner"]}));
            }
            "getAsset" | "getAssetProof" => {
                allow(&["id"])?;
                let id = key(&params["id"])?;
                if method == "getAssetProof" {
                    return self.proofs(&[id], false).await;
                }
                return self
                    .resolve(&[id], None)
                    .await?
                    .pop()
                    .filter(|v| !v.is_null())
                    .ok_or(Error::Unsupported);
            }
            "getAssetBatch" | "getAssetProofBatch" => {
                allow(&["ids"])?;
                let proofs = method == "getAssetProofBatch";
                let max = if proofs { mixed::LIMIT } else { 100 };
                let ids = params["ids"]
                    .as_array()
                    .filter(|a| (1..=max).contains(&a.len()))
                    .ok_or(Error::Params)?;
                let keys = ids.iter().map(key).collect::<Result<Vec<_>, _>>()?;
                if proofs {
                    return self.proofs(&keys, true).await;
                }
                return Ok(Value::Array(self.resolve(&keys, None).await?));
            }
            "getAssetsByOwner" => {
                allow(&["ownerAddress", "page", "limit", "scope"])?;
                filter.owner = Some(key(&params["ownerAddress"])?);
            }
            "getAssetsByGroup" => {
                allow(&["groupKey", "groupValue", "page", "limit", "scope"])?;
                if params["groupKey"] != "collection" {
                    return Err(Error::Params);
                }
                filter.collection = Some(key(&params["groupValue"])?);
            }
            "searchAssets" => {
                allow(&[
                    "grouping",
                    "compressed",
                    "ownerAddress",
                    "page",
                    "limit",
                    "scope",
                ])?;
                filter.owner = params.get("ownerAddress").map(key).transpose()?;
                if let Some(pair) = params.get("grouping") {
                    if pair.as_array().is_none_or(|p| p.len() != 2) || pair[0] != "collection" {
                        return Err(Error::Params);
                    }
                    filter.collection = Some(key(&pair[1])?);
                }
                if filter.owner.is_none() && filter.collection.is_none() {
                    return Err(Error::Params);
                }
            }
            _ => return Err(Error::Method),
        }
        let number = |field: &str, default: u32, max: u32| match params.get(field) {
            None => Ok(default),
            Some(v) => v
                .as_u64()
                .filter(|&n| n > 0 && n <= u64::from(max))
                .map(|n| n as u32)
                .ok_or(Error::Params),
        };
        let page = number("page", 1, u32::MAX)?;
        if params
            .get("scope")
            .is_some_and(|s| s != "all" && s != "core" && s != "compressed")
            || params
                .get("compressed")
                .is_some_and(|v| !v.is_boolean() || params["scope"] == "core")
        {
            return Err(Error::Params);
        }
        if params["scope"] == "compressed"
            || (params["compressed"] == true
                && params.get("scope").is_none()
                && self.local.is_some())
        {
            if params["compressed"] == false {
                return Err(Error::Params);
            }
            let limit = number("limit", 10, mixed::LIMIT as u32)?;
            return self
                .local
                .as_ref()
                .ok_or(Error::Incomplete)?
                .page(&self.source, filter, page, limit)
                .await;
        }
        if params["scope"] == "all" || params.get("compressed").is_some() {
            let limit = number("limit", 10, mixed::LIMIT as u32)?;
            return self.mixed_page(method, params, filter, page, limit).await;
        }
        let limit = number("limit", 50, 100)?;
        self.index.page(&self.source, filter, page, limit).await
    }
}
