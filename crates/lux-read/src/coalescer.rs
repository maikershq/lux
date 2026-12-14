//! Micro-batch request coalescer merging concurrent `getAccountInfo` calls into `base64+zstd` `getMultipleAccounts`.

use std::{
    collections::HashMap,
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};

use base64::Engine as _;
use lux_wire::types::Pubkey;
use serde_json::{Value, json};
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
        quorum: usize,
    ) -> Self {
        let (tx, rx) = mpsc::channel(2048);
        tokio::spawn(run_coalescer(
            rx,
            router,
            cache,
            metrics,
            window,
            quorum.max(1),
        ));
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
    quorum: usize,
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
                dispatch_group(router, cache, metrics, gk, reqs, quorum).await;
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
    quorum: usize,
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

    match fetch_multiple_accounts_raw(&router, &unique_keys, opts, quorum).await {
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
            for req in reqs {
                let _ = req.reply.send(Err(clone_read_err(&err)));
            }
        }
    }
}

fn clone_read_err(err: &ReadError) -> ReadError {
    match err {
        ReadError::Rpc { code, message } => ReadError::Rpc {
            code: *code,
            message: message.clone(),
        },
        ReadError::NoHealthyEndpoints => ReadError::NoHealthyEndpoints,
        ReadError::InsufficientQuorumPeers {
            required,
            available,
        } => ReadError::InsufficientQuorumPeers {
            required: *required,
            available: *available,
        },
        ReadError::QuorumMismatch {
            required,
            respondents,
        } => ReadError::QuorumMismatch {
            required: *required,
            respondents: *respondents,
        },
        ReadError::Closed => ReadError::Closed,
        other => ReadError::Decode(other.to_string()),
    }
}

/// Executes a compressed (`base64+zstd`) `getMultipleAccounts` RPC call with optional `dataSlice`
/// and optional multi-endpoint anti-spoof quorum verification (`quorum >= 2`).
pub async fn fetch_multiple_accounts_raw(
    router: &HedgedRpcRouter,
    pubkeys: &[Pubkey],
    opts: ReadOptions,
    quorum: usize,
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

    if quorum <= 1 {
        let res = router
            .call("getMultipleAccounts", json!([keys_json, cfg]))
            .await?;
        return decode_multiple_accounts_response(&res, pubkeys.len());
    }

    let target = quorum.saturating_add(1);
    let responses = router
        .call_many("getMultipleAccounts", json!([keys_json, cfg]), target)
        .await?;
    let mut decoded_batches = Vec::with_capacity(responses.len());
    for (url, val) in responses {
        if let Ok((accs, slot)) = decode_multiple_accounts_response(&val, pubkeys.len()) {
            decoded_batches.push((url, accs, slot));
        }
    }
    let respondents = decoded_batches.len();
    if respondents < quorum {
        return Err(ReadError::InsufficientQuorumPeers {
            required: quorum,
            available: respondents,
        });
    }

    // Group responses by normalized account state (ignoring rent_epoch drift across slots).
    type NormKey = Vec<Option<(u64, Pubkey, bool, Vec<u8>)>>;
    let mut tally: HashMap<NormKey, (usize, u64, Vec<Option<AccountData>>)> = HashMap::new();
    let mut peer_records: Vec<(String, u64, NormKey)> = Vec::with_capacity(decoded_batches.len());
    for (url, accs, slot) in decoded_batches {
        let key: NormKey = accs
            .iter()
            .map(|a| {
                a.as_ref()
                    .map(|x| (x.lamports, x.owner, x.executable, x.data.clone()))
            })
            .collect();
        peer_records.push((url, slot, key.clone()));
        let entry = tally.entry(key).or_insert_with(|| (0, slot, accs.clone()));
        entry.0 += 1;
        if slot > entry.1 {
            entry.1 = slot;
            entry.2 = accs;
        }
    }

    let winner = tally
        .into_iter()
        .filter(|(_, (count, _, _))| *count >= quorum)
        .max_by_key(|(_, (count, slot, _))| (*count, *slot));

    let Some((winning_key, (_, winning_slot, winning_accs))) = winner else {
        return Err(ReadError::QuorumMismatch {
            required: quorum,
            respondents,
        });
    };

    // PARP-style accountability: slash any dissenting peer returning conflicting data at the same slot.
    for (url, slot, key) in peer_records {
        if key != winning_key && slot == winning_slot {
            router.penalize_equivocation(&url);
        }
    }

    Ok((winning_accs, winning_slot))
}

fn decode_multiple_accounts_response(
    res: &Value,
    expected_len: usize,
) -> ReadResult<(Vec<Option<AccountData>>, u64)> {
    let slot = res
        .pointer("/context/slot")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let values = res
        .get("value")
        .and_then(Value::as_array)
        .ok_or_else(|| ReadError::Decode("missing getMultipleAccounts value array".into()))?;
    if values.len() != expected_len {
        return Err(ReadError::Decode(format!(
            "expected {expected_len} account entries, got {}",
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
