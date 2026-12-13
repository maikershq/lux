//! Cluster metadata RPC helpers (`getEpochInfo`, `getLeaderSchedule`, `getClusterNodes`, `getSignatureStatuses`).

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use solana_light_wire::types::{Pubkey, Signature};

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

pub async fn fetch_signature_statuses(
    router: &HedgedRpcRouter,
    signatures: &[Signature],
) -> ReadResult<Vec<Option<Value>>> {
    let sigs: Vec<String> = signatures.iter().map(ToString::to_string).collect();
    let val = router
        .call(
            "getSignatureStatuses",
            json!([sigs, { "searchTransactionHistory": true }]),
        )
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
