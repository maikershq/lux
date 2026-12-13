//! Drop-in local HTTP + Solana JSON-RPC proxy daemon backed by `SolanaLightClient`.

use std::{net::SocketAddr, time::Duration};

use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, HeaderValue, StatusCode},
    routing::{get, post},
};
use base64::Engine as _;
use serde::Deserialize;
use serde_json::{Value, json};
use solana_light_client::{Commitment, DataSlice, Pubkey, ReadOptions, SolanaLightClient};
use tokio::net::TcpListener;
use tracing::info;

use crate::rpc_proxy::{account_to_rpc_json, dispatch_rpc};

#[derive(Deserialize)]
pub struct AccountQuery {
    pub offset: Option<usize>,
    pub length: Option<usize>,
    pub commitment: Option<Commitment>,
}

#[derive(Deserialize)]
pub struct LeadersQuery {
    pub fanout: Option<usize>,
}

#[derive(Deserialize)]
pub struct SendBody {
    #[serde(rename = "txBase64")]
    pub tx_base64: String,
    #[serde(default)]
    pub confirm: bool,
    #[serde(default = "default_timeout_secs")]
    pub timeout_secs: u64,
}

const fn default_timeout_secs() -> u64 {
    15
}

/// Builds the axum router exposing both REST endpoints and a drop-in JSON-RPC proxy on `POST /`.
pub fn build_router(client: SolanaLightClient) -> Router {
    Router::new()
        .route("/", post(handle_json_rpc))
        .route("/health", get(handle_health))
        .route("/metrics", get(handle_metrics))
        .route("/v1/peers", get(handle_peers))
        .route("/v1/leaders", get(handle_leaders))
        .route("/v1/accounts/{pubkey}", get(handle_get_account))
        .route("/v1/send", post(handle_send))
        .with_state(client)
}

pub async fn serve(client: SolanaLightClient, bind: SocketAddr) -> Result<(), std::io::Error> {
    let app = build_router(client.clone());
    let listener = TcpListener::bind(bind).await?;
    info!(%bind, "solana-light daemon listening");
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = tokio::signal::ctrl_c().await;
            client.shutdown();
        })
        .await
}

async fn handle_health(State(client): State<SolanaLightClient>) -> Json<Value> {
    Json(serde_json::to_value(client.health_snapshot()).unwrap_or_else(|_| json!({})))
}

async fn handle_metrics(State(client): State<SolanaLightClient>) -> Json<Value> {
    Json(serde_json::to_value(client.read_engine().metrics()).unwrap_or_else(|_| json!({})))
}

async fn handle_peers(State(client): State<SolanaLightClient>) -> Json<Value> {
    let peers = client.peers();
    Json(json!({ "count": peers.len(), "peers": peers }))
}

async fn handle_leaders(
    State(client): State<SolanaLightClient>,
    Query(q): Query<LeadersQuery>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let fanout = q.fanout.unwrap_or(4).clamp(1, 32);
    let (slot, leaders) = client
        .upcoming_leaders(fanout)
        .await
        .map_err(|e| err_json(StatusCode::BAD_GATEWAY, e.to_string()))?;
    Ok(Json(json!({ "slot": slot, "leaders": leaders })))
}

async fn handle_get_account(
    State(client): State<SolanaLightClient>,
    Path(pubkey_str): Path<String>,
    Query(q): Query<AccountQuery>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let pubkey: Pubkey = pubkey_str
        .parse()
        .map_err(|e| err_json(StatusCode::BAD_REQUEST, format!("invalid pubkey: {e}")))?;
    let slice = match (q.offset, q.length) {
        (Some(offset), Some(length)) => Some(DataSlice { offset, length }),
        _ => None,
    };
    let opts = ReadOptions {
        commitment: q.commitment.unwrap_or_default(),
        data_slice: slice,
        ..ReadOptions::default()
    };
    let (acc, slot) = client
        .get_account(pubkey, opts)
        .await
        .map_err(|e| err_json(StatusCode::BAD_GATEWAY, e.to_string()))?;
    Ok(Json(json!({
        "slot": slot,
        "pubkey": pubkey.to_string(),
        "account": acc.as_ref().map(account_to_rpc_json),
    })))
}

async fn handle_send(
    State(client): State<SolanaLightClient>,
    Json(body): Json<SendBody>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let raw = base64::engine::general_purpose::STANDARD
        .decode(body.tx_base64.trim())
        .map_err(|e| err_json(StatusCode::BAD_REQUEST, format!("invalid base64: {e}")))?;
    let report = if body.confirm {
        client
            .send_and_confirm(&raw, Duration::from_secs(body.timeout_secs))
            .await
    } else {
        client.send_transaction(&raw).await
    }
    .map_err(|e| err_json(StatusCode::BAD_GATEWAY, e.to_string()))?;
    Ok(Json(
        serde_json::to_value(report).unwrap_or_else(|_| json!({})),
    ))
}

async fn handle_json_rpc(
    State(client): State<SolanaLightClient>,
    Json(req): Json<Value>,
) -> (StatusCode, HeaderMap, Json<Value>) {
    let id = req.get("id").cloned().unwrap_or(json!(1));
    let Some(method) = req.get("method").and_then(Value::as_str) else {
        return (
            StatusCode::OK,
            HeaderMap::new(),
            rpc_err(id, -32600, "missing method"),
        );
    };
    let params = req.get("params").cloned().unwrap_or_else(|| json!([]));

    match dispatch_rpc(&client, method, params).await {
        Ok(result) => (
            StatusCode::OK,
            HeaderMap::new(),
            Json(json!({ "jsonrpc": "2.0", "id": id, "result": result })),
        ),
        Err(f) => {
            let mut headers = HeaderMap::new();
            if let Some(ms) = f.retry_after_ms {
                let secs = ms.div_ceil(1000).max(1);
                if let Ok(val) = HeaderValue::from_str(&secs.to_string()) {
                    headers.insert("retry-after", val);
                }
            }
            (f.http_status, headers, rpc_err(id, f.code, f.message))
        }
    }
}

fn err_json(status: StatusCode, message: String) -> (StatusCode, Json<Value>) {
    (status, Json(json!({ "error": message })))
}

fn rpc_err(id: Value, code: i64, msg: impl Into<String>) -> Json<Value> {
    Json(json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": msg.into() }
    }))
}
