//! One page of tree history. Only move the durable cursor after an entire batch validates.
use crate::{Error, events, local::Local, proof::Commitment, source::Source, store::Progress};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeSet, sync::atomic::Ordering};
use tokio::time::sleep;

#[derive(Deserialize)]
struct Signature {
    signature: String,
    slot: u64,
    err: Option<Value>,
}

impl Local {
    pub(crate) async fn replay_page(
        &self,
        source: &Source,
        c: Commitment,
        slot: u64,
        target: u64,
        p: &Progress,
        limit: usize,
    ) -> Result<bool, Error> {
        let tree = c.tree;
        let needed = target - p.base;
        let mut query = json!({"commitment":"finalized","limit":limit,"minContextSlot":slot});
        // Always honor the saved cursor, including across pages with no relevant events.
        if let Some(before) = &p.before {
            query["before"] = json!(before);
        }
        let rows: Vec<Signature> = source
            .call("getSignaturesForAddress", json!([tree, query]), 128 * 1024)
            .await?;
        if rows.is_empty() {
            self.lock()?.rewind(tree)?;
            return Err(Error::Incomplete);
        }
        if rows.len() > limit {
            return Err(Error::TooLarge);
        }
        let mut distinct = BTreeSet::new();
        for row in &rows {
            let sig = &row.signature;
            if sig.len() > 88
                || sig.parse::<lux_wire::types::Signature>().is_err()
                || query["before"] == *sig
                || !distinct.insert(sig)
            {
                return Err(Error::Malformed);
            }
        }
        let mut offset = 0;
        let mut seen = p.seen;
        while offset < rows.len() && seen < needed {
            let count = self
                .batch
                .load(Ordering::Relaxed)
                .min((needed - seen) as usize);
            let end = rows.len().min(offset + count);
            let batch = &rows[offset..end];
            let requested: Vec<_> = batch
                .iter()
                .filter(|r| r.err.is_none())
                .map(|r| r.signature.as_str())
                .collect();
            let mut changes = Vec::new();
            if !requested.is_empty() {
                sleep(self.delay).await;
                let results = match source.transactions(&requested).await {
                    Err(Error::Method | Error::TooLarge) if requested.len() > 1 => {
                        self.batch.store(1, Ordering::Relaxed);
                        continue;
                    }
                    result => result?,
                };
                for (row, tx) in batch.iter().filter(|r| r.err.is_none()).zip(results) {
                    if tx["slot"] != row.slot {
                        return Err(Error::Malformed);
                    }
                    changes.extend(events::decode(c, &tx)?);
                }
            }
            if changes.iter().any(|e| e.seq > target) {
                self.lock()?.rewind(tree)?;
                return Ok(false);
            }
            let mut db = self.lock()?;
            db.ingest(c, p.base, &rows[end - 1].signature, changes)?;
            let next = db.progress(tree)?;
            // Rewind exactly when a gap closes below a moving tip. Rechecking this
            // on every page would trap a partial import behind unrelated signatures.
            if next.seen > seen && next.seen < needed && next.seen == next.newest - p.base {
                db.rewind(tree)?;
                return Ok(false);
            }
            seen = next.seen;
            offset = end;
        }
        Ok(seen == needed)
    }
}
