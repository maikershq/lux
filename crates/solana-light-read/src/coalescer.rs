//! Micro-batch request coalescer merging concurrent `getAccountInfo` calls into `base64+zstd` `getMultipleAccounts`.

use std::{
    collections::HashMap,
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};

use base64::Engine as _;
use serde_json::{Value, json};
use solana_light_wire::types::Pubkey;
use tokio::sync::{mpsc, oneshot};

use crate::{
    AccountData, Commitment, DataSlice, ReadError, ReadOptions, ReadResult,
    cache::{AccountCache, CacheKey, ReadMetrics},
    router::HedgedRpcRouter,
};

pub const MAX_MULTIPLE_ACCOUNTS_BATCH: usize = 100;

struct CoalesceReq {
    pubkey: Pubkey,
    opts: ReadOptions,
    reply: oneshot::Sender<ReadResult<(Option<AccountData>, u64)>>,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct BatchGroupKey {
    slice: Option<DataSlice>,
    commitment: Commitment,
}

/// Handle for submitting single-account reads into the background micro-batch coalescer.
#[derive(Clone)]
pub struct AccountCoalescer {
    tx: mpsc::Sender<CoalesceReq>,
}

impl AccountCoalescer {
    pub fn spawn(
        router: HedgedRpcRouter,
        cache: AccountCache,
        metrics: Arc<ReadMetrics>,
        window: Duration,
    ) -> Self {
        let (tx, rx) = mpsc::channel(2048);
        tokio::spawn(run_coalescer(rx, router, cache, metrics, window));
        Self { tx }
    }

    pub async fn fetch(
        &self,
        pubkey: Pubkey,
        opts: ReadOptions,
    ) -> ReadResult<(Option<AccountData>, u64)> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(CoalesceReq {
                pubkey,
                opts,
                reply: reply_tx,
            })
            .await
            .map_err(|_| ReadError::Closed)?;
        reply_rx.await.map_err(|_| ReadError::Closed)?
    }
}

async fn run_coalescer(
    mut rx: mpsc::Receiver<CoalesceReq>,
    router: HedgedRpcRouter,
    cache: AccountCache,
    metrics: Arc<ReadMetrics>,
    window: Duration,
) {
    while let Some(first) = rx.recv().await {
        let mut batch = vec![first];
        let deadline = Instant::now() + window;

        while batch.len() < MAX_MULTIPLE_ACCOUNTS_BATCH {
            let remain = deadline.saturating_duration_since(Instant::now());
            if remain.is_zero() {
                break;
            }
            match tokio::time::timeout(remain, rx.recv()).await {
                Ok(Some(item)) => batch.push(item),
                Ok(None) | Err(_) => break,
            }
        }

        // Partition batch by (data_slice, commitment) so every group maps to one RPC call.
        let mut groups: HashMap<BatchGroupKey, Vec<CoalesceReq>> = HashMap::new();
        for req in batch {
            let gk = BatchGroupKey {
                slice: req.opts.data_slice,
                commitment: req.opts.commitment,
            };
            groups.entry(gk).or_default().push(req);
        }

        for (gk, reqs) in groups {
            let router = router.clone();
            let cache = cache.clone();
            let metrics = metrics.clone();
            tokio::spawn(async move {
                dispatch_group(router, cache, metrics, gk, reqs).await;
            });
        }
    }
}

async fn dispatch_group(
    router: HedgedRpcRouter,
    cache: AccountCache,
    metrics: Arc<ReadMetrics>,
    gk: BatchGroupKey,
    reqs: Vec<CoalesceReq>,
) {
    metrics
        .coalesced_requests
        .fetch_add(reqs.len() as u64, Ordering::Relaxed);
    metrics.coalesced_batches.fetch_add(1, Ordering::Relaxed);

    // Deduplicate identical pubkeys inside the same micro-batch.
    let mut unique_keys: Vec<Pubkey> = Vec::with_capacity(reqs.len());
    let mut key_to_idx: HashMap<Pubkey, usize> = HashMap::with_capacity(reqs.len());
    for req in &reqs {
        key_to_idx.entry(req.pubkey).or_insert_with(|| {
            let idx = unique_keys.len();
            unique_keys.push(req.pubkey);
            idx
        });
    }

    let opts = ReadOptions {
        commitment: gk.commitment,
        data_slice: gk.slice,
        ..ReadOptions::default()
    };

    match fetch_multiple_accounts_raw(&router, &unique_keys, opts).await {
        Ok((accounts, slot)) => {
            for (pk, acc) in unique_keys.iter().zip(accounts.iter()) {
                cache.upsert(
                    CacheKey {
                        pubkey: *pk,
                        slice: gk.slice,
                        commitment: gk.commitment,
                    },
                    acc.clone(),
                    slot,
                );
            }
            for req in reqs {
                let idx = key_to_idx[&req.pubkey];
                let _ = req.reply.send(Ok((accounts[idx].clone(), slot)));
            }
        }
        Err(err) => {
            let msg = err.to_string();
            for req in reqs {
                let _ = req.reply.send(Err(ReadError::Decode(msg.clone())));
            }
        }
    }
}

/// Executes a compressed (`base64+zstd`) `getMultipleAccounts` RPC call with optional `dataSlice`.
pub async fn fetch_multiple_accounts_raw(
    router: &HedgedRpcRouter,
    pubkeys: &[Pubkey],
    opts: ReadOptions,
) -> ReadResult<(Vec<Option<AccountData>>, u64)> {
    if pubkeys.is_empty() {
        return Ok((Vec::new(), 0));
    }
    let keys_json: Vec<String> = pubkeys.iter().map(ToString::to_string).collect();
    let mut cfg = json!({
        "encoding": "base64+zstd",
        "commitment": opts.commitment.as_str(),
    });
    if let Some(slice) = opts.data_slice {
        cfg["dataSlice"] = json!({ "offset": slice.offset, "length": slice.length });
    }
    if let Some(min_slot) = opts.min_context_slot {
        cfg["minContextSlot"] = json!(min_slot);
    }

    let res = router
        .call("getMultipleAccounts", json!([keys_json, cfg]))
        .await?;
    let slot = res
        .pointer("/context/slot")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let values = res
        .get("value")
        .and_then(Value::as_array)
        .ok_or_else(|| ReadError::Decode("missing getMultipleAccounts value array".into()))?;
    if values.len() != pubkeys.len() {
        return Err(ReadError::Decode(format!(
            "expected {} account entries, got {}",
            pubkeys.len(),
            values.len()
        )));
    }

    let mut out = Vec::with_capacity(values.len());
    for item in values {
        out.push(parse_rpc_account(item)?);
    }
    Ok((out, slot))
}

/// Decodes a Solana JSON-RPC account object (`base64+zstd` or `base64`).
pub fn parse_rpc_account(val: &Value) -> ReadResult<Option<AccountData>> {
    if val.is_null() {
        return Ok(None);
    }
    let lamports = val
        .get("lamports")
        .and_then(Value::as_u64)
        .ok_or_else(|| ReadError::Decode("missing lamports".into()))?;
    let owner_str = val
        .get("owner")
        .and_then(Value::as_str)
        .ok_or_else(|| ReadError::Decode("missing owner".into()))?;
    let owner: Pubkey = owner_str
        .parse()
        .map_err(|e| ReadError::Decode(format!("invalid owner pubkey: {e}")))?;
    let executable = val
        .get("executable")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let rent_epoch = val.get("rentEpoch").and_then(Value::as_u64).unwrap_or(0);
    let space = val.get("space").and_then(Value::as_u64).unwrap_or(0);

    let data = match val.get("data").and_then(Value::as_array) {
        Some(arr) if arr.len() >= 2 => {
            let encoded = arr[0].as_str().unwrap_or("");
            let enc_kind = arr[1].as_str().unwrap_or("base64");
            let raw = base64::engine::general_purpose::STANDARD
                .decode(encoded)
                .map_err(|e| ReadError::Decode(format!("base64 decode: {e}")))?;
            if enc_kind == "base64+zstd" && !raw.is_empty() {
                zstd::stream::decode_all(raw.as_slice())
                    .map_err(|e| ReadError::Decode(format!("zstd decode: {e}")))?
            } else {
                raw
            }
        }
        _ => Vec::new(),
    };

    Ok(Some(AccountData {
        lamports,
        owner,
        executable,
        rent_epoch,
        space: if space == 0 { data.len() as u64 } else { space },
        data,
    }))
}
