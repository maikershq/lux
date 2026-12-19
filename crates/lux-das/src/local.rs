//! Finalized tree replication. Standard RPC only, with one bounded page per tree per turn.
use std::{
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use lux_wire::types::Pubkey;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::time::sleep;

use crate::{
    Error, Filter, Service, events,
    proof::{self, Commitment, Path},
    source::Source,
    store::Store,
};

#[derive(Deserialize)]
struct Signature {
    signature: String,
    slot: u64,
    err: Option<Value>,
}

pub struct Local {
    db: Mutex<Store>,
    trees: Vec<Pubkey>,
    delay: Duration,
}

impl Local {
    pub fn new(path: &str, trees: Vec<Pubkey>, delay: Duration) -> Result<Self, Error> {
        if trees.is_empty() || trees.len() > proof::MAX_TREES || path.is_empty() {
            return Err(Error::Params);
        }
        Ok(Self {
            db: Mutex::new(Store::open(path, &trees)?),
            trees,
            delay,
        })
    }
    fn lock(&self) -> Result<MutexGuard<'_, Store>, Error> {
        self.db.lock().map_err(|_| Error::Storage)
    }
    pub fn stats(&self) -> Result<Value, Error> {
        self.lock()?.stats()
    }

    pub fn start(state: &Arc<Service>, interval: Duration) {
        let weak = Arc::downgrade(state);
        tokio::spawn(async move {
            while let Some(service) = weak.upgrade() {
                let Some(local) = &service.local else { break };
                let mut more = false;
                for &tree in &local.trees {
                    let result = local.sync(&service.source, tree).await;
                    let Ok(mut db) = local.lock() else { break };
                    match result {
                        Ok(backlog) => {
                            db.errors.remove(&tree);
                            more |= backlog
                        }
                        Err(e) => {
                            if db.errors.insert(tree) {
                                eprintln!("tree {tree}: {}", e.details().1)
                            }
                        }
                    }
                }
                drop(service);
                sleep(if more {
                    Duration::from_secs(1)
                } else {
                    interval
                })
                .await;
            }
        });
    }

    async fn sync(&self, source: &Source, tree: Pubkey) -> Result<bool, Error> {
        let (headers, slot) = source.accounts(&[tree], 0, 0, proof::HEADER).await?;
        let (mut c, target) =
            Commitment::from_header(tree, headers[0].as_ref().ok_or(Error::Proof)?)?;
        let p = self.lock()?.progress(tree)?;
        if p.newest > target {
            return Err(Error::Behind);
        }
        if p.base == target && self.lock()?.ready.contains_key(&tree) {
            return Ok(false);
        }
        self.lock()?.ready.remove(&tree);
        let needed = target - p.base;
        if p.seen < needed {
            let mut query = json!({"commitment":"finalized","limit":32,"minContextSlot":slot});
            if let Some(before) = &p.before {
                query["before"] = json!(before)
            }
            let signatures: Vec<Signature> = source
                .call("getSignaturesForAddress", json!([tree, query]), 128 * 1024)
                .await?;
            if signatures.is_empty() {
                self.lock()?.rewind(tree)?;
                return Err(Error::Incomplete);
            }
            if signatures.len() > 32 {
                return Err(Error::TooLarge);
            }
            for record in signatures {
                let sig = record.signature;
                if sig.len() > 88
                    || bs58::decode(&sig)
                        .into_vec()
                        .map_err(|_| Error::Malformed)?
                        .len()
                        != 64
                    || Some(&sig) == p.before.as_ref()
                {
                    return Err(Error::Malformed);
                }
                let changes = if record.err.is_some() {
                    vec![]
                } else {
                    sleep(self.delay).await;
                    let tx: Value = source
                        .call(
                            "getTransaction",
                            json!([sig,{"commitment":"finalized","encoding":"json",
                        "maxSupportedTransactionVersion":0}]),
                            512 * 1024,
                        )
                        .await?;
                    if tx["slot"] != record.slot || tx["transaction"]["signatures"][0] != sig {
                        return Err(Error::Malformed);
                    }
                    events::decode(c, &tx)?
                };
                if changes.iter().any(|e| e.seq > target) {
                    self.lock()?.rewind(tree)?;
                    return Ok(true);
                }
                self.lock()?.ingest(c, p.base, &sig, changes)?;
                if self.lock()?.progress(tree)?.seen == needed {
                    break;
                }
            }
            if self.lock()?.progress(tree)?.seen != needed {
                return Ok(true);
            }
        }
        c.root = self.lock()?.root(c)?;
        if let Err(e) = proof::check(source, &[c]).await {
            // Moving tip: keep progress. Stable sequence with the wrong root: rebuild.
            if matches!(e, Error::Proof) {
                let (fresh, _) = source.accounts(&[tree], slot, 0, proof::HEADER).await?;
                let (_, seq) =
                    Commitment::from_header(tree, fresh[0].as_ref().ok_or(Error::Proof)?)?;
                if seq == target {
                    self.lock()?.invalidate(tree)?;
                    return Err(e);
                }
            }
            self.lock()?.rewind(tree)?;
            return Err(e);
        }
        self.lock()?.publish(c, target)?;
        Ok(false)
    }

    pub fn path(&self, id: Pubkey) -> Result<Option<Path>, Error> {
        self.lock()?.path(id)
    }

    pub async fn page(
        &self,
        source: &Source,
        filter: Filter,
        page: u32,
        limit: u32,
    ) -> Result<Value, Error> {
        let (coverage, (paths, total)) = {
            let db = self.lock()?;
            (db.coverage()?, db.page(filter, page, limit)?)
        };
        // Empty pages need fresh roots too, otherwise a new acquisition could disappear.
        let slot = proof::check(source, &coverage).await?;
        let items = paths
            .into_iter()
            .map(|p| p.verified(slot))
            .collect::<Vec<_>>();
        let trees = coverage.iter().map(|c| c.tree).collect::<Vec<_>>();
        Ok(
            json!({"scope":"compressed","discovery":"local","trees":trees,"indexSlot":slot,
            "total":total,"page":page,"limit":limit,"items":items}),
        )
    }
}
