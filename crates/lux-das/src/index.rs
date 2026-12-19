use std::{
    collections::VecDeque,
    sync::Arc,
    time::{Duration, Instant},
};

use lux_wire::types::Pubkey;
use serde_json::{Value, json};
use tokio::sync::Mutex;

use crate::{Error, Filter, core::Record, source::Source};

const TTL: Duration = Duration::from_secs(30);
const CAPACITY: usize = 8;
struct Snapshot {
    filter: Filter,
    ids: Box<[Pubkey]>,
    slot: u64,
    created: Instant,
}

#[derive(Default)]
pub struct Index {
    entries: Mutex<VecDeque<Arc<Snapshot>>>,
    // Budget one large discovery response at a time. Hits only take the short entries lock.
    discovery: Mutex<()>,
}

impl Index {
    async fn lookup(&self, filter: Filter) -> Option<Arc<Snapshot>> {
        let mut entries = self.entries.lock().await;
        entries.retain(|s| s.created.elapsed() < TTL);
        entries.iter().find(|s| s.filter == filter).cloned()
    }

    async fn get(&self, source: &Source, filter: Filter) -> Result<Arc<Snapshot>, Error> {
        if let Some(hit) = self.lookup(filter).await {
            return Ok(hit);
        }
        let _permit = self.discovery.lock().await;
        if let Some(hit) = self.lookup(filter).await {
            return Ok(hit);
        }
        let (ids, slot) = source.discover(filter).await?;
        let s = Arc::new(Snapshot {
            filter,
            ids,
            slot,
            created: Instant::now(),
        });
        // The collection counter cannot detect transfers outside an owner page.
        // Never reuse owner membership, including an empty result.
        if filter.owner.is_some() {
            return Ok(s);
        }
        let mut entries = self.entries.lock().await;
        if entries.len() >= CAPACITY {
            entries.pop_front();
        }
        entries.push_back(s.clone());
        Ok(s)
    }

    pub async fn stats(&self) -> Value {
        let entries = self.entries.lock().await;
        let keys: usize = entries.iter().map(|s| s.ids.len()).sum();
        json!({"filters":entries.len(),"keys":keys,"keyBytes":keys * size_of::<Pubkey>()})
    }

    pub async fn page(
        &self,
        source: &Source,
        filter: Filter,
        page: u32,
        limit: u32,
    ) -> Result<Value, Error> {
        let snapshot = self.get(source, filter).await?;
        let start = ((page - 1) as u64 * limit as u64).min(snapshot.ids.len() as u64) as usize;
        let end = (start + limit as usize).min(snapshot.ids.len());
        let mut ids = snapshot.ids[start..end].to_vec();
        ids.extend(filter.collection);
        let mut rows = source.hydrate(&ids, snapshot.slot).await?;
        let result = snapshot.validate(&mut rows);
        match result {
            Ok(items) => Ok(json!({"items":items, "total":snapshot.ids.len(),
                "page":page,"limit":limit,"indexSlot":snapshot.slot,"scope":"MplCoreAsset"})),
            Err(e) => {
                self.entries
                    .lock()
                    .await
                    .retain(|s| !Arc::ptr_eq(s, &snapshot));
                Err(e)
            }
        }
    }
}

impl Snapshot {
    fn validate(&self, rows: &mut Vec<Option<Record>>) -> Result<Vec<Value>, Error> {
        if self.filter.collection.is_some() {
            let Some(Some(Record::Collection { size, .. })) = rows.pop() else {
                return Err(Error::Unsupported);
            };
            // Detect incomplete scans or membership drift, including empty and out-of-range pages.
            if self.filter.owner.is_none() && size as usize != self.ids.len() {
                return Err(Error::Changed);
            }
        }
        rows.drain(..)
            .map(|row| match row {
                Some(Record::Asset {
                    owner,
                    collection,
                    value,
                }) if self.filter.owner.is_none_or(|o| o == owner)
                    && self.filter.collection.is_none_or(|c| Some(c) == collection) =>
                {
                    Ok(value)
                }
                _ => Err(Error::Changed),
            })
            .collect()
    }
}
