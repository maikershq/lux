//! A read-only, on-demand subset of DAS for uncompressed Metaplex Core accounts.
mod core;
mod index;
mod source;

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

use crate::{core::Record, index::Index, source::Source};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Filter {
    owner: Option<Pubkey>,
    collection: Option<Pubkey>,
}

#[derive(Debug)]
enum Error {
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
            Self::Invalid => (-32600, "invalid JSON-RPC request"),
            Self::Params => (-32602, "invalid or unsupported parameters"),
            Self::Method => (-32601, "method outside Core DAS coverage"),
            Self::Unsupported => (-32004, "missing or unsupported Core account"),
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
    index: Index,
    permits: Semaphore,
}

pub fn router(rpc: &str) -> Result<Router, &'static str> {
    let state = Arc::new(Service {
        source: Source::new(rpc)?,
        index: Index::default(),
        permits: Semaphore::new(4),
    });
    Ok(Router::new()
        .route("/", post(handle))
        .route("/health", get(health))
        .layer(DefaultBodyLimit::max(16 * 1024))
        .with_state(state))
}

async fn health(State(s): State<Arc<Service>>) -> Json<Value> {
    Json(
        json!({"status":"ok","scope":["MplCoreAsset","MplCoreCollection"],
        "cache":s.index.stats().await}),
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
            "getAsset" => {
                allow(&["id"])?;
                let id = key(&params["id"])?;
                let record = self
                    .source
                    .hydrate(&[id], 0)
                    .await?
                    .pop()
                    .flatten()
                    .ok_or(Error::Unsupported)?;
                return Ok(record.json());
            }
            "getAssetBatch" => {
                allow(&["ids"])?;
                let ids = params["ids"]
                    .as_array()
                    .filter(|a| (1..=100).contains(&a.len()))
                    .ok_or(Error::Params)?;
                let keys = ids.iter().map(key).collect::<Result<Vec<_>, _>>()?;
                let rows = self.source.hydrate(&keys, 0).await?;
                return Ok(Value::Array(
                    rows.into_iter()
                        .map(|r| r.map_or(Value::Null, Record::json))
                        .collect(),
                ));
            }
            "getAssetsByOwner" => {
                allow(&["ownerAddress", "page", "limit"])?;
                filter.owner = Some(key(&params["ownerAddress"])?);
            }
            "getAssetsByGroup" => {
                allow(&["groupKey", "groupValue", "page", "limit"])?;
                if params["groupKey"] != "collection" {
                    return Err(Error::Params);
                }
                filter.collection = Some(key(&params["groupValue"])?);
            }
            "searchAssets" => {
                allow(&["grouping", "ownerAddress", "page", "limit"])?;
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
        let limit = number("limit", 50, 100)?;
        self.index.page(&self.source, filter, page, limit).await
    }
}
