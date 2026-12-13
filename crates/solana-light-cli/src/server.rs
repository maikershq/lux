//! Drop-in local HTTP + Solana JSON-RPC proxy daemon backed by `SolanaLightClient`.

use std::{net::SocketAddr, time::Duration};

use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    routing::{get, post},
};
use base64::Engine as _;
use serde::Deserialize;
use serde_json::{Value, json};
use solana_light_client::{
    AccountData, Commitment, DataSlice, Pubkey, ReadOptions, SolanaLightClient,
};
use tokio::net::TcpListener;
use tracing::info;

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
) -> Json<Value> {
    let id = req.get("id").cloned().unwrap_or(json!(1));
    let Some(method) = req.get("method").and_then(Value::as_str) else {
        return rpc_err(id, -32600, "missing method");
    };
    let params = req.get("params").cloned().unwrap_or_else(|| json!([]));

    match dispatch_rpc(&client, method, params).await {
        Ok(result) => Json(json!({ "jsonrpc": "2.0", "id": id, "result": result })),
        Err((code, msg)) => rpc_err(id, code, msg),
    }
}

async fn dispatch_rpc(
    client: &SolanaLightClient,
    method: &str,
    params: Value,
) -> Result<Value, (i64, String)> {
    match method {
        "getAccountInfo" => {
            let pk_str = params
                .get(0)
                .and_then(Value::as_str)
                .ok_or((-32602, "missing pubkey".into()))?;
            let pk: Pubkey = pk_str
                .parse()
                .map_err(|e| (-32602, format!("invalid pubkey: {e}")))?;
            let opts = parse_read_opts(params.get(1));
            let (acc, slot) = client
                .get_account(pk, opts)
                .await
                .map_err(|e| (-32000, e.to_string()))?;
            Ok(json!({
                "context": { "slot": slot },
                "value": acc.as_ref().map(account_to_rpc_json),
            }))
        }
        "getMultipleAccounts" => {
            let arr = params
                .get(0)
                .and_then(Value::as_array)
                .ok_or((-32602, "missing pubkey array".into()))?;
            let mut pks = Vec::with_capacity(arr.len());
            for v in arr {
                let s = v
                    .as_str()
                    .ok_or((-32602, "pubkey entry must be string".into()))?;
                pks.push(
                    s.parse()
                        .map_err(|e| (-32602, format!("invalid pubkey: {e}")))?,
                );
            }
            let opts = parse_read_opts(params.get(1));
            let (accs, slot) = client
                .get_multiple_accounts(&pks, opts)
                .await
                .map_err(|e| (-32000, e.to_string()))?;
            let vals: Vec<Value> = accs
                .iter()
                .map(|a| a.as_ref().map(account_to_rpc_json).unwrap_or(Value::Null))
                .collect();
            Ok(json!({ "context": { "slot": slot }, "value": vals }))
        }
        "getBalance" => {
            let pk_str = params
                .get(0)
                .and_then(Value::as_str)
                .ok_or((-32602, "missing pubkey".into()))?;
            let pk: Pubkey = pk_str
                .parse()
                .map_err(|e| (-32602, format!("invalid pubkey: {e}")))?;
            let commitment = parse_read_opts(params.get(1)).commitment;
            let (lamports, slot) = client
                .get_balance(pk, commitment)
                .await
                .map_err(|e| (-32000, e.to_string()))?;
            Ok(json!({ "context": { "slot": slot }, "value": lamports }))
        }
        "getSlot" => {
            let commitment = parse_read_opts(params.get(0)).commitment;
            let slot = client
                .get_slot(commitment)
                .await
                .map_err(|e| (-32000, e.to_string()))?;
            Ok(json!(slot))
        }
        "getLatestBlockhash" => {
            let commitment = parse_read_opts(params.get(0)).commitment;
            let (bh, height, slot) = client
                .get_latest_blockhash(commitment)
                .await
                .map_err(|e| (-32000, e.to_string()))?;
            Ok(json!({
                "context": { "slot": slot },
                "value": { "blockhash": bh.to_string(), "lastValidBlockHeight": height }
            }))
        }
        "sendTransaction" => {
            let encoded = params
                .get(0)
                .and_then(Value::as_str)
                .ok_or((-32602, "missing base64 transaction".into()))?;
            let encoding = params
                .get(1)
                .and_then(|c| c.get("encoding"))
                .and_then(Value::as_str)
                .unwrap_or("base58");
            let raw = if encoding == "base64" {
                base64::engine::general_purpose::STANDARD
                    .decode(encoded)
                    .map_err(|e| (-32602, format!("invalid base64: {e}")))?
            } else {
                bs58::decode(encoded)
                    .into_vec()
                    .map_err(|e| (-32602, format!("invalid base58 tx: {e}")))?
            };
            let report = client
                .send_transaction(&raw)
                .await
                .map_err(|e| (-32002, e.to_string()))?;
            Ok(json!(report.signature.to_string()))
        }
        other => client
            .raw_json_rpc(other, params)
            .await
            .map_err(|e| (-32000, e.to_string())),
    }
}

fn parse_read_opts(cfg: Option<&Value>) -> ReadOptions {
    let Some(cfg) = cfg else {
        return ReadOptions::default();
    };
    let commitment = match cfg.get("commitment").and_then(Value::as_str) {
        Some("processed") => Commitment::Processed,
        Some("finalized") => Commitment::Finalized,
        _ => Commitment::Confirmed,
    };
    let data_slice = cfg.get("dataSlice").and_then(|s| {
        Some(DataSlice {
            offset: s.get("offset")?.as_u64()? as usize,
            length: s.get("length")?.as_u64()? as usize,
        })
    });
    let min_context_slot = cfg.get("minContextSlot").and_then(Value::as_u64);
    ReadOptions {
        commitment,
        data_slice,
        min_context_slot,
        bypass_cache: false,
    }
}

fn account_to_rpc_json(acc: &AccountData) -> Value {
    let b64 = base64::engine::general_purpose::STANDARD.encode(&acc.data);
    json!({
        "lamports": acc.lamports,
        "owner": acc.owner.to_string(),
        "executable": acc.executable,
        "rentEpoch": acc.rent_epoch,
        "space": acc.space,
        "data": [b64, "base64"],
    })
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
