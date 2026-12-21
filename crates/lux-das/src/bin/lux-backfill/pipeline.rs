//! Bounded concurrent CAR range prefetch and parallel block decode with strict
//! slot-ordered delivery to SQLite staging.
use std::{
    collections::VecDeque,
    io::{Error, Result},
    sync::Arc,
};

use tokio::{sync::Semaphore, task::JoinHandle};

use crate::{jetstreamer, transport::Reader};

#[cfg(test)]
const SOFT_BYTES: u64 = 8 << 20;
const MAX_SLOT: u32 = 96 << 20;

#[derive(Clone)]
pub struct Batch {
    pub start: u64,
    pub end: u64,
    pub offset: u64,
    pub bytes: usize,
    pub blocks: Vec<(u64, usize)>,
}

pub struct Decoded {
    pub start: u64,
    pub end: u64,
    pub blocks: u64,
    pub bytes: u64,
    pub scanned: u64,
    pub jsonl: Vec<u8>,
}

impl Batch {
    #[cfg(test)]
    pub fn plan(start: u64, records: &[u8]) -> Result<Self> {
        Self::plan_with_limit(start, records, SOFT_BYTES)
    }

    pub fn plan_with_limit(start: u64, records: &[u8], soft_bytes: u64) -> Result<Self> {
        let cap = soft_bytes.clamp(1 << 20, u64::from(MAX_SLOT));
        let mut b = Self {
            start,
            end: start,
            offset: 0,
            bytes: 0,
            blocks: vec![],
        };
        for i in 0..records.len() / 12 {
            if let Some((offset, n)) = jetstreamer::range(records, i)? {
                if n > MAX_SLOT {
                    return Err(Error::other("archive slot exceeds limit"));
                }
                if b.bytes == 0 {
                    b.offset = offset;
                } else if b.offset.checked_add(b.bytes as u64) != Some(offset)
                    || b.bytes as u64 + u64::from(n) > cap
                {
                    break;
                }
                b.blocks.push((b.end, n as usize));
                b.bytes += n as usize;
            }
            b.end += 1;
        }
        if b.end == start {
            return Err(Error::other("empty slot index"));
        }
        Ok(b)
    }

    pub fn plan_all_with_limit(
        mut next: u64,
        base: u64,
        records: &[u8],
        soft_bytes: u64,
    ) -> Result<Vec<Self>> {
        let total_slots = (records.len() / 12) as u64;
        let end = base + total_slots;
        let mut out = Vec::new();
        while next < end {
            let i = (next - base) as usize;
            let b = Self::plan_with_limit(next, &records[i * 12..], soft_bytes)?;
            next = b.end;
            out.push(b);
        }
        Ok(out)
    }

    pub fn decode_bytes(&self, bytes: &[u8], check: &dyn Fn() -> Result<()>) -> Result<Decoded> {
        let mut jsonl = Vec::new();
        let mut scanned = 0;
        let mut cursor = 0;
        for &(slot, n) in &self.blocks {
            check()?;
            scanned += jetstreamer::decode(slot, &bytes[cursor..cursor + n], &mut jsonl)
                .map_err(|e| Error::other(format!("slot {slot}: {e}")))?;
            cursor += n;
        }
        check()?;
        Ok(Decoded {
            start: self.start,
            end: self.end,
            blocks: self.blocks.len() as u64,
            bytes: self.bytes as u64,
            scanned,
            jsonl,
        })
    }
}

/// Fetch and decode `batches` in parallel while invoking async `on_decoded` strictly
/// in input order. Stops immediately if `on_decoded` returns `Ok(false)` or an error.
pub async fn run_async(
    reader: &Reader,
    epoch: u64,
    batches: Vec<Batch>,
    concurrency: usize,
    workers: usize,
    mut on_decoded: impl AsyncFnMut(Decoded) -> Result<bool>,
) -> Result<()> {
    if concurrency <= 1 && workers <= 1 {
        for batch in batches {
            let decoded = if batch.bytes == 0 {
                reader.check()?;
                Decoded {
                    start: batch.start,
                    end: batch.end,
                    blocks: 0,
                    bytes: 0,
                    scanned: 0,
                    jsonl: Vec::new(),
                }
            } else {
                let bytes = reader.read(epoch, false, batch.offset, batch.bytes).await?;
                batch.decode_bytes(&bytes, &|| reader.check())?
            };
            if !on_decoded(decoded).await? {
                break;
            }
        }
        return Ok(());
    }

    let window = concurrency.saturating_add(4).clamp(2, 20);
    let fetch_sem = Arc::new(Semaphore::new(concurrency.max(1)));
    let decode_sem = Arc::new(Semaphore::new(workers.max(1)));
    let mut pending = batches.into_iter();
    let mut inflight: VecDeque<JoinHandle<Result<Decoded>>> = VecDeque::with_capacity(window);

    let spawn_one = |batch: Batch,
                     reader: Reader,
                     fetch_sem: Arc<Semaphore>,
                     decode_sem: Arc<Semaphore>|
     -> JoinHandle<Result<Decoded>> {
        tokio::spawn(async move {
            if batch.bytes == 0 {
                reader.check()?;
                return Ok(Decoded {
                    start: batch.start,
                    end: batch.end,
                    blocks: 0,
                    bytes: 0,
                    scanned: 0,
                    jsonl: Vec::new(),
                });
            }
            let bytes = {
                let _permit = fetch_sem
                    .acquire_owned()
                    .await
                    .map_err(|_| Error::other("fetch pipeline closed"))?;
                reader.read(epoch, false, batch.offset, batch.bytes).await?
            };
            let _decode_permit = decode_sem
                .acquire_owned()
                .await
                .map_err(|_| Error::other("decode pipeline closed"))?;
            tokio::task::spawn_blocking(move || batch.decode_bytes(&bytes, &|| reader.check()))
                .await
                .map_err(|_| Error::other("decode worker panicked"))?
        })
    };

    for _ in 0..window {
        if let Some(batch) = pending.next() {
            inflight.push_back(spawn_one(
                batch,
                reader.clone(),
                fetch_sem.clone(),
                decode_sem.clone(),
            ));
        }
    }

    while let Some(handle) = inflight.pop_front() {
        let res = handle
            .await
            .map_err(|_| Error::other("pipeline task join failed"))?;
        match res {
            Ok(decoded) => match on_decoded(decoded).await {
                Ok(true) => {
                    if let Some(batch) = pending.next() {
                        inflight.push_back(spawn_one(
                            batch,
                            reader.clone(),
                            fetch_sem.clone(),
                            decode_sem.clone(),
                        ));
                    }
                }
                Ok(false) => {
                    for h in inflight.drain(..) {
                        h.abort();
                    }
                    break;
                }
                Err(e) => {
                    for h in inflight.drain(..) {
                        h.abort();
                    }
                    return Err(e);
                }
            },
            Err(e) => {
                for h in inflight.drain(..) {
                    h.abort();
                }
                return Err(e);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn parallel_pipeline_preserves_strict_slot_order_for_empty_batches() {
        let reader = Reader::new(None, 0).unwrap();
        let batches: Vec<Batch> = (0..12u64)
            .map(|i| Batch {
                start: 100 + i * 5,
                end: 105 + i * 5,
                offset: 0,
                bytes: 0,
                blocks: vec![],
            })
            .collect();
        let mut seen = Vec::new();
        run_async(&reader, 0, batches, 4, 2, async |d| {
            seen.push((d.start, d.end));
            Ok(seen.len() < 7)
        })
        .await
        .unwrap();
        assert_eq!(seen.len(), 7);
        for (idx, (s, e)) in seen.into_iter().enumerate() {
            assert_eq!(s, 100 + idx as u64 * 5);
            assert_eq!(e, s + 5);
        }
    }
}
