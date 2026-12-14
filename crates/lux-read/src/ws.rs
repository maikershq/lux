//! Background WebSocket PubSub invalidator (`slotSubscribe` + `accountSubscribe` with `base64+zstd`).

use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use lux_wire::types::{Pubkey, Signature};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, trace};

use crate::{
    Commitment,
    cache::{AccountCache, ReadMetrics},
    coalescer::parse_rpc_account,
};

struct SigSubReq {
    sig: Signature,
    commitment: Commitment,
    notify: oneshot::Sender<Result<u64, String>>,
}

/// Handle for managing live WebSocket slot tracking, account invalidation, and signature confirmation.
#[derive(Clone)]
pub struct WsInvalidator {
    watch_tx: mpsc::UnboundedSender<Pubkey>,
    sig_tx: mpsc::UnboundedSender<SigSubReq>,
    shutdown_tx: watch::Sender<bool>,
}

impl WsInvalidator {
    pub fn spawn(
        ws_url: String,
        commitment: Commitment,
        cache: AccountCache,
        current_slot: Arc<AtomicU64>,
        metrics: Arc<ReadMetrics>,
    ) -> Self {
        let (watch_tx, watch_rx) = mpsc::unbounded_channel();
        let (sig_tx, sig_rx) = mpsc::unbounded_channel();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        tokio::spawn(run_ws_loop(
            ws_url,
            commitment,
            cache,
            current_slot,
            metrics,
            watch_rx,
            sig_rx,
            shutdown_rx,
        ));
        Self {
            watch_tx,
            sig_tx,
            shutdown_tx,
        }
    }

    pub fn watch_account(&self, pubkey: Pubkey) {
        let _ = self.watch_tx.send(pubkey);
    }

    /// Subscribes to `signatureNotification` for `sig` at `commitment`; returns `Ok(slot)` or `Err(tx_err)`.
    pub fn subscribe_signature(
        &self,
        sig: Signature,
        commitment: Commitment,
    ) -> oneshot::Receiver<Result<u64, String>> {
        let (tx, rx) = oneshot::channel();
        let _ = self.sig_tx.send(SigSubReq {
            sig,
            commitment,
            notify: tx,
        });
        rx
    }

    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_ws_loop(
    ws_url: String,
    commitment: Commitment,
    cache: AccountCache,
    current_slot: Arc<AtomicU64>,
    metrics: Arc<ReadMetrics>,
    mut watch_rx: mpsc::UnboundedReceiver<Pubkey>,
    mut sig_rx: mpsc::UnboundedReceiver<SigSubReq>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut watched: HashSet<Pubkey> = HashSet::new();
    let mut backoff = Duration::from_millis(250);

    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        while let Ok(pk) = watch_rx.try_recv() {
            watched.insert(pk);
        }

        let Ok((ws_stream, _)) = connect_async(&ws_url).await else {
            debug!(%ws_url, ?backoff, "ws connect failed; backing off");
            tokio::select! {
                _ = shutdown_rx.changed() => break,
                _ = tokio::time::sleep(backoff) => {}
            }
            backoff = (backoff * 2).min(Duration::from_secs(10));
            continue;
        };
        backoff = Duration::from_millis(250);
        debug!(%ws_url, watched = watched.len(), "ws connected");

        let (mut sink, mut stream) = ws_stream.split();
        let mut req_id = 1u64;
        let mut pending_reqs: HashMap<u64, Pubkey> = HashMap::new();
        let mut sub_to_pubkey: HashMap<u64, Pubkey> = HashMap::new();
        let mut pending_sig_reqs: HashMap<u64, oneshot::Sender<Result<u64, String>>> =
            HashMap::new();
        let mut sub_to_sig: HashMap<u64, oneshot::Sender<Result<u64, String>>> = HashMap::new();

        // Subscribe to slot updates.
        let slot_req = json!({"jsonrpc": "2.0", "id": req_id, "method": "slotSubscribe"});
        req_id += 1;
        if sink
            .send(Message::Text(slot_req.to_string().into()))
            .await
            .is_err()
        {
            continue;
        }

        // Re-subscribe all watched accounts.
        for &pk in &watched {
            let sub = account_sub_json(req_id, pk, commitment);
            pending_reqs.insert(req_id, pk);
            req_id += 1;
            if sink
                .send(Message::Text(sub.to_string().into()))
                .await
                .is_err()
            {
                break;
            }
        }

        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        return;
                    }
                }
                maybe_pk = watch_rx.recv() => {
                    if let Some(pk) = maybe_pk && watched.insert(pk) {
                        let sub = account_sub_json(req_id, pk, commitment);
                        pending_reqs.insert(req_id, pk);
                        req_id += 1;
                        if sink.send(Message::Text(sub.to_string().into())).await.is_err() {
                            break;
                        }
                    }
                }
                maybe_sig = sig_rx.recv() => {
                    if let Some(req) = maybe_sig {
                        let sub = sig_sub_json(req_id, req.sig, req.commitment);
                        pending_sig_reqs.insert(req_id, req.notify);
                        req_id += 1;
                        if sink.send(Message::Text(sub.to_string().into())).await.is_err() {
                            break;
                        }
                    }
                }
                maybe_msg = stream.next() => {
                    let Some(Ok(msg)) = maybe_msg else {
                        break;
                    };
                    if let Message::Text(text) = msg
                        && let Ok(val) = serde_json::from_str::<Value>(text.as_str())
                    {
                        handle_ws_frame(
                            &val,
                            commitment,
                            &cache,
                            &current_slot,
                            &metrics,
                            &mut pending_reqs,
                            &mut sub_to_pubkey,
                            &mut pending_sig_reqs,
                            &mut sub_to_sig,
                        );
                    }
                }
            }
        }
    }
}

fn sig_sub_json(id: u64, sig: Signature, commitment: Commitment) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "signatureSubscribe",
        "params": [
            sig.to_string(),
            { "commitment": commitment.as_str() }
        ]
    })
}

fn account_sub_json(id: u64, pk: Pubkey, commitment: Commitment) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "accountSubscribe",
        "params": [
            pk.to_string(),
            { "encoding": "base64+zstd", "commitment": commitment.as_str() }
        ]
    })
}

#[allow(clippy::too_many_arguments)]
fn handle_ws_frame(
    val: &Value,
    commitment: Commitment,
    cache: &AccountCache,
    current_slot: &AtomicU64,
    metrics: &ReadMetrics,
    pending_reqs: &mut HashMap<u64, Pubkey>,
    sub_to_pubkey: &mut HashMap<u64, Pubkey>,
    pending_sig_reqs: &mut HashMap<u64, oneshot::Sender<Result<u64, String>>>,
    sub_to_sig: &mut HashMap<u64, oneshot::Sender<Result<u64, String>>>,
) {
    if let (Some(id), Some(sub_id)) = (
        val.get("id").and_then(Value::as_u64),
        val.get("result").and_then(Value::as_u64),
    ) {
        if let Some(pk) = pending_reqs.remove(&id) {
            sub_to_pubkey.insert(sub_id, pk);
            return;
        }
        if let Some(tx) = pending_sig_reqs.remove(&id) {
            sub_to_sig.insert(sub_id, tx);
            return;
        }
    }

    let Some(method) = val.get("method").and_then(Value::as_str) else {
        return;
    };
    match method {
        "slotNotification" => {
            if let Some(slot) = val.pointer("/params/result/slot").and_then(Value::as_u64) {
                current_slot.fetch_max(slot, Ordering::Relaxed);
                metrics.ws_slot_updates.fetch_add(1, Ordering::Relaxed);
                trace!(slot, "ws slot update");
            }
        }
        "accountNotification" => {
            let Some(sub_id) = val.pointer("/params/subscription").and_then(Value::as_u64) else {
                return;
            };
            let Some(&pk) = sub_to_pubkey.get(&sub_id) else {
                return;
            };
            let slot = val
                .pointer("/params/result/context/slot")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            if let Some(acc_val) = val.pointer("/params/result/value")
                && let Ok(parsed) = parse_rpc_account(acc_val)
            {
                cache.upsert_from_ws(pk, commitment, parsed, slot);
                trace!(%pk, slot, "ws account cache upsert");
            }
        }
        "signatureNotification" => {
            let Some(sub_id) = val.pointer("/params/subscription").and_then(Value::as_u64) else {
                return;
            };
            if let Some(tx) = sub_to_sig.remove(&sub_id) {
                let slot = val
                    .pointer("/params/result/context/slot")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                if slot > 0 {
                    current_slot.fetch_max(slot, Ordering::Relaxed);
                }
                let err = val.pointer("/params/result/value/err");
                if err.is_some_and(|e| !e.is_null()) {
                    let _ = tx.send(Err(err.unwrap().to_string()));
                } else {
                    let _ = tx.send(Ok(slot));
                }
            }
        }
        _ => {}
    }
}
