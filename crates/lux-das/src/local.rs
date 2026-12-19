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
    pub fn chain(path: &str, delay: Duration, limit: Option<u64>) -> Result<Self, Error> {
        Ok(Self {
            db: Mutex::new(Store::full(path, limit)?),
            trees: vec![],
            delay,
        })
    }

    // On cold start, recheck complete checkpoints in batches. A single moving or corrupt
    // tree falls back to isolated replay and cannot prevent its neighbors from recovering.
    async fn restore(
        &self,
        source: &Source,
        batch: Vec<(Commitment, u64)>,
        floor: u64,
    ) -> Result<Duration, Error> {
        let roots = batch.iter().map(|(c, _)| *c).collect::<Vec<_>>();
        let sequences = batch.iter().map(|(c, n)| (c.tree, *n)).collect();
        let checked = proof::check_at(source, &roots, floor, Some(&sequences)).await;
        let mut db = self.lock()?;
        match checked {
            Ok(_) => {
                for (c, n) in batch {
                    if let Err(e) = db.publish(c, n) {
                        db.chain.as_mut().unwrap().stalled = true;
                        db.errors.insert(c.tree);
                        return Err(e);
                    }
                }
            }
            Err(Error::Busy) => {
                db.chain.as_mut().unwrap().restore.extend(batch);
                return Ok(Duration::from_secs(12));
            }
            Err(_) => {
                for (c, _) in batch.into_iter().rev() {
                    db.chain.as_mut().unwrap().queue.push_front(c.tree);
                }
            }
        }
        Ok(self.delay)
    }
    async fn advance(&self, source: &Source, refresh: bool) -> Result<Option<Duration>, Error> {
        if refresh {
            let floors = self.lock()?.chain.as_ref().unwrap().slots;
            let result = crate::catalog::Census::read(source, floors)
                .await
                .and_then(|snap| self.lock()?.reconcile(&snap));
            if let Err(e) = result {
                let mut db = self.lock()?;
                let s = db.chain.as_mut().unwrap();
                s.failed = true;
                s.stalled |= matches!(e, Error::Storage);
                eprintln!("chain census: {}", e.details().1);
                if matches!(e, Error::Busy) {
                    return Ok(Some(Duration::from_secs(12)));
                }
            }
        }
        let (restore, floor) = {
            let mut db = self.lock()?;
            let s = db.chain.as_mut().unwrap();
            if s.stalled {
                return Ok(None);
            }
            let n = s.restore.len().min(proof::MAX_TREES);
            let floor = s.slots[0].max(s.slots[1]);
            let mut batch = s.restore.drain(..n).collect::<Vec<_>>();
            for (c, _) in &mut batch {
                c.root = db.root(*c)?;
            }
            (batch, floor)
        };
        if !restore.is_empty() {
            return self.restore(source, restore, floor).await.map(Some);
        }
        let tree = {
            let mut db = self.lock()?;
            let s = db.chain.as_mut().unwrap();
            match s.next_job() {
                Ok(tree) => tree,
                Err(wait) => return Ok(wait),
            }
        };
        let result = self.sync(source, tree).await;
        let mut db = self.lock()?;
        let mut delay = self.delay;
        match result {
            Ok(more) => {
                db.errors.remove(&tree);
                db.chain.as_mut().unwrap().retries.remove(&tree);
                if more {
                    db.chain.as_mut().unwrap().queue.push_back(tree)
                }
            }
            Err(e) => {
                // A rate limit also needs a global pause.
                if matches!(e, Error::Busy) {
                    delay = delay.max(Duration::from_secs(12));
                }
                if matches!(e, Error::Storage) {
                    db.chain.as_mut().unwrap().stalled = true
                } else {
                    db.chain.as_mut().unwrap().defer(tree)
                }
                if db.errors.insert(tree) {
                    eprintln!("tree {tree}: {}", e.details().1)
                }
            }
        }
        Ok(Some(delay))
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
            let mut scan = tokio::time::Instant::now();
            while let Some(service) = weak.upgrade() {
                let Some(local) = &service.local else { break };
                if local.trees.is_empty() {
                    let refresh = tokio::time::Instant::now() >= scan;
                    let result = local.advance(&service.source, refresh).await;
                    if refresh {
                        let failed = local
                            .lock()
                            .is_ok_and(|db| db.chain.as_ref().is_some_and(|s| s.failed));
                        let pause = if failed {
                            interval.min(Duration::from_secs(15))
                        } else {
                            interval
                        };
                        scan = tokio::time::Instant::now() + pause
                    }
                    drop(service);
                    let wait = scan.saturating_duration_since(tokio::time::Instant::now());
                    match result {
                        Ok(Some(delay)) => sleep(delay.min(wait)).await,
                        _ => sleep(wait).await,
                    }
                    continue;
                }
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
        let floor = self
            .lock()?
            .chain
            .as_ref()
            .map_or(0, |s| s.slots[0].max(s.slots[1]));
        let (headers, slot) = source.accounts(&[tree], floor, 0, proof::HEADER).await?;
        let (mut c, target) =
            Commitment::from_header(tree, headers[0].as_ref().ok_or(Error::Proof)?)?;
        let p = self.lock()?.progress(tree)?;
        if p.newest > target {
            return Err(Error::Behind);
        }
        if p.base == target && self.lock()?.ready.contains_key(&tree) {
            return Ok(false);
        }
        self.lock()?.unpublish(tree)?;
        let needed = target - p.base;
        if p.seen < needed {
            let limit = if self.trees.is_empty() { 8 } else { 32 };
            let mut query = json!({"commitment":"finalized","limit":limit,"minContextSlot":slot});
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
            if signatures.len() > limit {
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
        let expected = std::collections::BTreeMap::from([(tree, target)]);
        if let Err(e) = proof::check_at(source, &[c], slot, Some(&expected)).await {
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
        if self.trees.is_empty() {
            let (summary, paths, total) = {
                let db = self.lock()?;
                let status = db.chain.as_ref().ok_or(Error::Incomplete)?;
                if status.slots.contains(&0) {
                    return Err(Error::Incomplete);
                }
                let (paths, total) = db.page(filter, page, limit)?;
                (db.chain_stats()?, paths, total)
            };
            let slot = if paths.is_empty() {
                None
            } else {
                Some(proof::anchor(source, &paths).await?)
            };
            let items = paths
                .into_iter()
                .map(|p| p.verified(slot.unwrap()))
                .collect::<Vec<_>>();
            return Ok(
                json!({"scope":"compressed","discovery":"local","coverage":summary,
                "indexSlot":slot,"total":total,"page":page,"limit":limit,"items":items}),
            );
        }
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
