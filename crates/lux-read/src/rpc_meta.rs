//! Cluster metadata RPC helpers (`getEpochInfo`, `getLeaderSchedule`, `getClusterNodes`, `getSignatureStatuses`).

use std::collections::HashMap;

use lux_wire::{
    bls::BlsValidatorEntry,
    types::{Pubkey, Signature},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{Commitment, ReadError, ReadResult, router::HedgedRpcRouter};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EpochInfo {
    pub absolute_slot: u64,
    pub epoch: u64,
    pub slot_index: u64,
    pub slots_in_epoch: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RpcClusterNode {
    pub pubkey: Pubkey,
    pub gossip: Option<String>,
    pub tpu_quic: Option<String>,
    pub tpu_forwards_quic: Option<String>,
    pub serve_repair: Option<String>,
    pub rpc: Option<String>,
    pub shred_version: Option<u16>,
    pub version: Option<String>,
}

pub async fn fetch_epoch_info(
    router: &HedgedRpcRouter,
    commitment: Commitment,
) -> ReadResult<EpochInfo> {
    let val = router
        .call(
            "getEpochInfo",
            json!([{ "commitment": commitment.as_str() }]),
        )
        .await?;
    Ok(EpochInfo {
        absolute_slot: val["absoluteSlot"].as_u64().unwrap_or(0),
        epoch: val["epoch"].as_u64().unwrap_or(0),
        slot_index: val["slotIndex"].as_u64().unwrap_or(0),
        slots_in_epoch: val["slotsInEpoch"].as_u64().unwrap_or(432_000),
    })
}

pub async fn fetch_leader_schedule(
    router: &HedgedRpcRouter,
    slot: Option<u64>,
) -> ReadResult<HashMap<Pubkey, Vec<usize>>> {
    let params = match slot {
        Some(s) => json!([s]),
        None => json!([]),
    };
    let val = router.call("getLeaderSchedule", params).await?;
    let obj = val
        .as_object()
        .ok_or_else(|| ReadError::Decode("null or invalid getLeaderSchedule".into()))?;
    let mut out = HashMap::with_capacity(obj.len());
    for (k, v) in obj {
        let Ok(pk) = k.parse::<Pubkey>() else {
            continue;
        };
        let slots: Vec<usize> = v
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_u64)
                    .map(|n| n as usize)
                    .collect()
            })
            .unwrap_or_default();
        out.insert(pk, slots);
    }
    Ok(out)
}

pub async fn fetch_cluster_nodes(router: &HedgedRpcRouter) -> ReadResult<Vec<RpcClusterNode>> {
    let val = router.call("getClusterNodes", json!([])).await?;
    let arr = val
        .as_array()
        .ok_or_else(|| ReadError::Decode("invalid getClusterNodes".into()))?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(pk_str) = item.get("pubkey").and_then(Value::as_str) else {
            continue;
        };
        let Ok(pubkey) = pk_str.parse::<Pubkey>() else {
            continue;
        };
        out.push(RpcClusterNode {
            pubkey,
            gossip: item.get("gossip").and_then(Value::as_str).map(String::from),
            tpu_quic: item
                .get("tpuQuic")
                .and_then(Value::as_str)
                .map(String::from),
            tpu_forwards_quic: item
                .get("tpuForwardsQuic")
                .and_then(Value::as_str)
                .map(String::from),
            serve_repair: item
                .get("serveRepair")
                .and_then(Value::as_str)
                .map(String::from),
            rpc: item.get("rpc").and_then(Value::as_str).map(String::from),
            shred_version: item
                .get("shredVersion")
                .and_then(Value::as_u64)
                .map(|v| v as u16),
            version: item
                .get("version")
                .and_then(Value::as_str)
                .map(String::from),
        });
    }
    Ok(out)
}

/// Agave v4.5 `getVatActiveSetRankMap` response containing epoch validator BLS12-381 keys & stakes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VatActiveSetRankMap {
    pub epoch: u64,
    pub total_stake: u64,
    pub validators: Vec<BlsValidatorEntry>,
}

pub async fn fetch_vat_active_set_rank_map(
    router: &HedgedRpcRouter,
    slot: u64,
) -> ReadResult<VatActiveSetRankMap> {
    fetch_vat_active_set_rank_map_quorum(router, slot, 1).await
}

/// Fetches `getVatActiveSetRankMap` with optional multi-peer quorum verification (`quorum >= 2`)
/// to prevent a single malicious RPC from spoofing validator BLS public keys.
pub async fn fetch_vat_active_set_rank_map_quorum(
    router: &HedgedRpcRouter,
    slot: u64,
    quorum: usize,
) -> ReadResult<VatActiveSetRankMap> {
    if quorum <= 1 {
        let res = router.call("getVatActiveSetRankMap", json!([slot])).await?;
        return parse_vat_rank_map(&res, slot);
    }

    let target = quorum.saturating_add(1);
    let responses = router
        .call_many("getVatActiveSetRankMap", json!([slot]), target)
        .await?;
    let mut parsed = Vec::with_capacity(responses.len());
    for (url, res) in responses {
        if let Ok(map) = parse_vat_rank_map(&res, slot) {
            parsed.push((url, map));
        }
    }
    let respondents = parsed.len();
    if respondents < quorum {
        return Err(ReadError::InsufficientQuorumPeers {
            required: quorum,
            available: respondents,
        });
    }

    let mut best_idx: Option<usize> = None;
    let mut best_count = 0usize;
    for i in 0..parsed.len() {
        let count = parsed.iter().filter(|(_, m)| *m == parsed[i].1).count();
        if count > best_count {
            best_count = count;
            best_idx = Some(i);
        }
    }
    let Some(win_i) = best_idx.filter(|_| best_count >= quorum) else {
        return Err(ReadError::QuorumMismatch {
            required: quorum,
            respondents,
        });
    };
    let winning = parsed[win_i].1.clone();
    for (url, map) in &parsed {
        if *map != winning {
            router.penalize_equivocation(url);
        }
    }
    Ok(winning)
}

fn parse_vat_rank_map(res: &Value, slot: u64) -> ReadResult<VatActiveSetRankMap> {
    let val = res
        .get("value")
        .filter(|v| !v.is_null())
        .ok_or_else(|| ReadError::Decode(format!("no VAT rank map for slot {slot}")))?;
    let epoch = val
        .get("epoch")
        .and_then(Value::as_u64)
        .ok_or_else(|| ReadError::Decode("missing rank map epoch".into()))?;
    let total_stake = val
        .get("totalStake")
        .and_then(Value::as_u64)
        .ok_or_else(|| ReadError::Decode("missing rank map totalStake".into()))?;
    let arr = val
        .get("validators")
        .and_then(Value::as_array)
        .ok_or_else(|| ReadError::Decode("missing rank map validators".into()))?;

    let mut validators = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(rank) = item.get("rank").and_then(Value::as_u64) else {
            continue;
        };
        let Some(stake) = item.get("stake").and_then(Value::as_u64) else {
            continue;
        };
        let Some(bls_b58) = item.get("blsPubkeyCompressed").and_then(Value::as_str) else {
            continue;
        };
        let Ok(raw) = bs58::decode(bls_b58).into_vec() else {
            continue;
        };
        let Ok(bls_pubkey_compressed): Result<[u8; 48], _> = raw.try_into() else {
            continue;
        };
        validators.push(BlsValidatorEntry {
            rank: rank as usize,
            stake,
            bls_pubkey_compressed,
        });
    }
    Ok(VatActiveSetRankMap {
        epoch,
        total_stake,
        validators,
    })
}

pub async fn fetch_signature_statuses(
    router: &HedgedRpcRouter,
    signatures: &[Signature],
) -> ReadResult<Vec<Option<Value>>> {
    fetch_signature_statuses_with_options(router, signatures, None, None).await
}

/// Agave v4.4+ `getSignatureStatuses` supporting optional `commitment` and `minContextSlot`.
pub async fn fetch_signature_statuses_with_options(
    router: &HedgedRpcRouter,
    signatures: &[Signature],
    commitment: Option<Commitment>,
    min_context_slot: Option<u64>,
) -> ReadResult<Vec<Option<Value>>> {
    let sigs: Vec<String> = signatures.iter().map(ToString::to_string).collect();
    let mut cfg = json!({ "searchTransactionHistory": true });
    if let Some(c) = commitment {
        cfg["commitment"] = json!(c.as_str());
    }
    if let Some(slot) = min_context_slot {
        cfg["minContextSlot"] = json!(slot);
    }
    let val = router
        .call("getSignatureStatuses", json!([sigs, cfg]))
        .await?;
    let arr = val
        .get("value")
        .and_then(Value::as_array)
        .ok_or_else(|| ReadError::Decode("invalid getSignatureStatuses".into()))?;
    Ok(arr
        .iter()
        .map(|v| (!v.is_null()).then(|| v.clone()))
        .collect())
}
