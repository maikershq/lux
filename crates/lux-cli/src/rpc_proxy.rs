//! JSON-RPC method dispatch for `lux serve`, including local SPL `jsonParsed` decoding,
//! `getTokenSupply` acceleration, and HTTP `429` / JSON-RPC `-32429` rate-limit passthrough.

use std::collections::HashMap;

use axum::http::StatusCode;
use base64::Engine as _;
use lux_client::{
    AccountData, ClientError, Commitment, DataSlice, LuxClient, Pubkey, ReadError, ReadOptions,
};
use serde_json::{Value, json};

use crate::json_parsed::{
    LocalParsed, decode_spl_mint, token_account_to_parsed_json, token_amount_json, try_parse_local,
};

pub struct RpcFailure {
    pub http_status: StatusCode,
    pub code: i64,
    pub message: String,
    pub retry_after_ms: Option<u64>,
}

impl RpcFailure {
    pub fn bad_params(msg: impl Into<String>) -> Self {
        Self {
            http_status: StatusCode::OK,
            code: -32602,
            message: msg.into(),
            retry_after_ms: None,
        }
    }

    pub fn from_client(err: ClientError) -> Self {
        match err {
            ClientError::Read(ReadError::RateLimited {
                retry_after_ms,
                message,
            }) => Self {
                http_status: StatusCode::TOO_MANY_REQUESTS,
                code: -32429,
                message,
                retry_after_ms: Some(retry_after_ms.unwrap_or(5_000)),
            },
            ClientError::Read(ReadError::Rpc { code, message }) => Self {
                http_status: StatusCode::OK,
                code,
                message,
                retry_after_ms: None,
            },
            other => Self {
                http_status: StatusCode::OK,
                code: -32000,
                message: other.to_string(),
                retry_after_ms: None,
            },
        }
    }
}

pub fn account_to_rpc_json(acc: &AccountData) -> Value {
    account_to_rpc_json_encoded(acc, "base64")
}

pub fn account_to_rpc_json_encoded(acc: &AccountData, encoding: &str) -> Value {
    let data = match encoding {
        "base64+zstd" => match zstd::bulk::compress(&acc.data, 1) {
            Ok(compressed) => {
                let b64 = base64::engine::general_purpose::STANDARD.encode(compressed);
                json!([b64, "base64+zstd"])
            }
            Err(_) => {
                let b64 = base64::engine::general_purpose::STANDARD.encode(&acc.data);
                json!([b64, "base64"])
            }
        },
        "base58" if acc.data.len() <= 128 => {
            json!([bs58::encode(&acc.data).into_string(), "base58"])
        }
        _ => {
            let b64 = base64::engine::general_purpose::STANDARD.encode(&acc.data);
            json!([b64, "base64"])
        }
    };
    json!({
        "lamports": acc.lamports,
        "owner": acc.owner.to_string(),
        "executable": acc.executable,
        "rentEpoch": acc.rent_epoch,
        "space": acc.space,
        "data": data,
    })
}

pub fn parse_read_opts(cfg: Option<&Value>) -> ReadOptions {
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

fn requested_encoding(cfg: Option<&Value>) -> &str {
    cfg.and_then(|c| c.get("encoding"))
        .and_then(Value::as_str)
        .unwrap_or("base64")
}

fn is_json_parsed(cfg: Option<&Value>) -> bool {
    requested_encoding(cfg) == "jsonParsed"
}

async fn render_parsed_accounts(
    client: &LuxClient,
    accounts: &[Option<AccountData>],
    commitment: Commitment,
) -> Option<Vec<Value>> {
    let mut mint_decimals: HashMap<Pubkey, u8> = HashMap::new();
    let mut missing_mints: Vec<Pubkey> = Vec::new();
    let mut stages: Vec<Option<LocalParsed>> = Vec::with_capacity(accounts.len());

    for opt in accounts {
        let Some(acc) = opt else {
            stages.push(None);
            continue;
        };
        let parsed = try_parse_local(acc);
        match &parsed {
            LocalParsed::FallbackUpstream => return None,
            LocalParsed::NeedsMintDecimals(tok) => {
                if !mint_decimals.contains_key(&tok.mint) && !missing_mints.contains(&tok.mint) {
                    missing_mints.push(tok.mint);
                }
            }
            LocalParsed::Decoded(_) => {}
        }
        stages.push(Some(parsed));
    }

    if !missing_mints.is_empty() {
        let opts = ReadOptions {
            commitment,
            ..ReadOptions::default()
        };
        let (mint_accs, _) = client
            .get_multiple_accounts(&missing_mints, opts)
            .await
            .ok()?;
        for (mint_pk, acc) in missing_mints.into_iter().zip(mint_accs) {
            let decoded = acc.as_ref().and_then(decode_spl_mint)?;
            mint_decimals.insert(mint_pk, decoded.decimals);
        }
    }

    let mut out = Vec::with_capacity(accounts.len());
    for (opt, stage) in accounts.iter().zip(stages) {
        match (opt, stage) {
            (None, _) | (_, None) => out.push(Value::Null),
            (_, Some(LocalParsed::Decoded(v))) => out.push(v),
            (Some(acc), Some(LocalParsed::NeedsMintDecimals(tok))) => {
                let dec = *mint_decimals.get(&tok.mint)?;
                out.push(token_account_to_parsed_json(acc, &tok, dec));
            }
            (_, Some(LocalParsed::FallbackUpstream)) => return None,
        }
    }
    Some(out)
}

pub async fn dispatch_rpc(
    client: &LuxClient,
    method: &str,
    params: Value,
) -> Result<Value, RpcFailure> {
    match method {
        "getAccountInfo" => handle_account_info(client, params).await,
        "getMultipleAccounts" => handle_multiple_accounts(client, params).await,
        "getTokenSupply" => handle_token_supply(client, params).await,
        "getBalance" => {
            let pk = parse_pubkey(params.get(0), "missing pubkey")?;
            let commitment = parse_read_opts(params.get(1)).commitment;
            let (lamports, slot) = client
                .get_balance(pk, commitment)
                .await
                .map_err(RpcFailure::from_client)?;
            Ok(json!({ "context": { "slot": slot }, "value": lamports }))
        }
        "getSlot" => {
            let commitment = parse_read_opts(params.get(0)).commitment;
            let slot = client
                .get_slot(commitment)
                .await
                .map_err(RpcFailure::from_client)?;
            Ok(json!(slot))
        }
        "getLatestBlockhash" => {
            let commitment = parse_read_opts(params.get(0)).commitment;
            let (bh, height, slot) = client
                .get_latest_blockhash(commitment)
                .await
                .map_err(RpcFailure::from_client)?;
            Ok(json!({
                "context": { "slot": slot },
                "value": { "blockhash": bh.to_string(), "lastValidBlockHeight": height }
            }))
        }
        "sendTransaction" => handle_send_tx(client, params).await,
        other => client
            .raw_json_rpc(other, params)
            .await
            .map_err(RpcFailure::from_client),
    }
}

fn parse_pubkey(val: Option<&Value>, missing: &str) -> Result<Pubkey, RpcFailure> {
    let s = val
        .and_then(Value::as_str)
        .ok_or_else(|| RpcFailure::bad_params(missing))?;
    s.parse()
        .map_err(|e| RpcFailure::bad_params(format!("invalid pubkey: {e}")))
}

async fn handle_account_info(client: &LuxClient, params: Value) -> Result<Value, RpcFailure> {
    let pk = parse_pubkey(params.get(0), "missing pubkey")?;
    let opts = parse_read_opts(params.get(1));
    let wants_parsed = is_json_parsed(params.get(1));
    let (acc, slot) = client
        .get_account(pk, opts)
        .await
        .map_err(RpcFailure::from_client)?;
    if wants_parsed {
        if let Some(mut rendered) =
            render_parsed_accounts(client, std::slice::from_ref(&acc), opts.commitment).await
        {
            return Ok(json!({
                "context": { "slot": slot },
                "value": rendered.pop().unwrap_or(Value::Null),
            }));
        }
        return client
            .raw_json_rpc("getAccountInfo", params)
            .await
            .map_err(RpcFailure::from_client);
    }
    let encoding = requested_encoding(params.get(1));
    Ok(json!({
        "context": { "slot": slot },
        "value": acc.as_ref().map(|a| account_to_rpc_json_encoded(a, encoding)),
    }))
}

async fn handle_multiple_accounts(client: &LuxClient, params: Value) -> Result<Value, RpcFailure> {
    let arr = params
        .get(0)
        .and_then(Value::as_array)
        .ok_or_else(|| RpcFailure::bad_params("missing pubkey array"))?;
    let mut pks = Vec::with_capacity(arr.len());
    for v in arr {
        pks.push(parse_pubkey(Some(v), "pubkey entry must be string")?);
    }
    let opts = parse_read_opts(params.get(1));
    let wants_parsed = is_json_parsed(params.get(1));
    let (accs, slot) = client
        .get_multiple_accounts(&pks, opts)
        .await
        .map_err(RpcFailure::from_client)?;
    if wants_parsed {
        if let Some(vals) = render_parsed_accounts(client, &accs, opts.commitment).await {
            return Ok(json!({ "context": { "slot": slot }, "value": vals }));
        }
        return client
            .raw_json_rpc("getMultipleAccounts", params)
            .await
            .map_err(RpcFailure::from_client);
    }
    let encoding = requested_encoding(params.get(1));
    let vals: Vec<Value> = accs
        .iter()
        .map(|a| {
            a.as_ref()
                .map(|acc| account_to_rpc_json_encoded(acc, encoding))
                .unwrap_or(Value::Null)
        })
        .collect();
    Ok(json!({ "context": { "slot": slot }, "value": vals }))
}

async fn handle_token_supply(client: &LuxClient, params: Value) -> Result<Value, RpcFailure> {
    let pk = parse_pubkey(params.get(0), "missing mint pubkey")?;
    let opts = parse_read_opts(params.get(1));
    let (acc, slot) = client
        .get_account(pk, opts)
        .await
        .map_err(RpcFailure::from_client)?;
    if let Some(mint) = acc.as_ref().and_then(decode_spl_mint) {
        return Ok(json!({
            "context": { "slot": slot },
            "value": token_amount_json(mint.supply, mint.decimals),
        }));
    }
    client
        .raw_json_rpc("getTokenSupply", params)
        .await
        .map_err(RpcFailure::from_client)
}

async fn handle_send_tx(client: &LuxClient, params: Value) -> Result<Value, RpcFailure> {
    let encoded = params
        .get(0)
        .and_then(Value::as_str)
        .ok_or_else(|| RpcFailure::bad_params("missing base64 transaction"))?;
    let encoding = params
        .get(1)
        .and_then(|c| c.get("encoding"))
        .and_then(Value::as_str)
        .unwrap_or("base58");
    let raw = if encoding == "base64" {
        base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .map_err(|e| RpcFailure::bad_params(format!("invalid base64: {e}")))?
    } else {
        bs58::decode(encoded)
            .into_vec()
            .map_err(|e| RpcFailure::bad_params(format!("invalid base58 tx: {e}")))?
    };
    let report = client
        .send_transaction(&raw)
        .await
        .map_err(RpcFailure::from_client)?;
    Ok(json!(report.signature.to_string()))
}
