//! Offline archive writer. Never opens a serving socket.
mod jetstreamer;
mod project;
mod stream;
#[cfg(test)]
mod tests;
mod transaction;
mod transport;

use clap::Parser;
use lux_das::{
    archive::{Archive, signatures},
    source::Source,
};
use std::collections::BTreeSet;
use std::{
    io::{Error, Result, Write},
    path::PathBuf,
    time::Instant,
};
use transport::Reader;

const EPOCH: u64 = 432_000;
const INDEX_WINDOW: u64 = 4096;
const SOFT_BYTES: u64 = 8 << 20;
const MAX_SLOT: u32 = 32 << 20;

#[derive(Parser)]
#[command(
    name = "lux-backfill",
    version,
    about = "Stage Bubblegum history from selected blocks or a finalized program stream"
)]
struct Options {
    /// Standard finalized Solana RPC for the live tree census.
    #[arg(long, env = "LUX_DAS_RPC", hide_env_values = true)]
    rpc: String,
    #[arg(long)]
    index_db: String,
    /// Permanent inclusive start for this database. Restarts use its stored checkpoint.
    #[arg(long)]
    from: u64,
    /// Reconstruct and verify all earlier active trees before the contiguous scan.
    #[arg(long)]
    sparse_prefix: bool,
    /// Locate candidate CAR slots via finalized Solana signature history.
    #[arg(long, conflicts_with = "program_stream")]
    select_slots: bool,
    /// Authorized Solana finalized-stream URL. Only Bubblegum calls and descendants.
    #[arg(long, env = "LUX_DAS_PROGRAM_STREAM", hide_env_values = true)]
    program_stream: Option<String>,
    /// Exclusive end. Defaults to the earlier finalized census slot.
    #[arg(long)]
    until: Option<u64>,
    /// Main SQLite file budget. Keep additional headroom for the rollback journal.
    #[arg(long)]
    max_mib: u64,
    /// Stop after this much wall time, at a completed range boundary.
    #[arg(long)]
    seconds: Option<u64>,
    /// Require a supervisor to refresh this file at least once per 15 seconds.
    #[arg(long)]
    permit: Option<PathBuf>,
    /// Approximate maximum archive payload per second in KiB.
    #[arg(long,default_value_t=4096,value_parser=clap::value_parser!(u64).range(512..=1048576))]
    kib_per_sec: u64,
    /// Reuse cached finalized tree census in SQLite for up to this many seconds (0 disables).
    #[arg(long, default_value_t = 21600)]
    census_ttl_secs: u64,
}

fn mask(base: u64, records: &mut [u8], slots: &BTreeSet<u64>) -> Result<()> {
    for &slot in slots {
        let i = slot
            .checked_sub(base)
            .ok_or_else(|| Error::other("slot outside selection"))?;
        if jetstreamer::range(records, i as usize)?.is_none() {
            return Err(Error::other("candidate missing from slot index"));
        }
    }
    for (i, r) in records.as_chunks_mut::<12>().0.iter_mut().enumerate() {
        if !slots.contains(&(base + i as u64)) {
            r.fill(0)
        }
    }
    Ok(())
}

struct Batch {
    start: u64,
    end: u64,
    offset: u64,
    bytes: usize,
    blocks: Vec<(u64, usize)>,
}
impl Batch {
    fn plan(start: u64, records: &[u8]) -> Result<Self> {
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
                    || b.bytes as u64 + u64::from(n) > SOFT_BYTES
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

    async fn stage(&self, reader: &Reader, db: &mut Archive) -> Result<u64> {
        let mut jsonl = Vec::new();
        let mut scanned = 0;
        if self.bytes != 0 {
            let bytes = reader
                .read(self.start / EPOCH, false, self.offset, self.bytes)
                .await?;
            let mut cursor = 0;
            for &(slot, n) in &self.blocks {
                reader.check()?;
                scanned += jetstreamer::decode(slot, &bytes[cursor..cursor + n], &mut jsonl)
                    .map_err(|e| Error::other(format!("slot {slot}: {e}")))?;
                cursor += n;
            }
        }
        reader.check()?;
        db.commit(
            self.start,
            self.end,
            self.blocks.len() as u64,
            self.bytes as u64,
            &jsonl,
        )
        .map_err(Error::other)?;
        Ok(scanned)
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let opts = Options::parse();
    let start = Instant::now();
    if opts.max_mib == 0
        || opts.max_mib >= (1 << 24)
        || opts.until.is_some_and(|end| end <= opts.from)
    {
        return Err(Error::other("invalid budget or slot range"));
    }
    // Process-wide limit belongs only in this dedicated writer. With cache
    // spilling disabled, SQLite must hold all dirty pages through each commit.
    let budget = rusqlite::Connection::open_in_memory().map_err(Error::other)?;
    budget
        .execute_batch("PRAGMA hard_heap_limit = 134217728;")
        .map_err(Error::other)?;
    let reader = Reader::new(opts.permit, opts.kib_per_sec * 1024)?;
    reader.check()?;
    let rpc = Source::new(&opts.rpc)
        .map_err(Error::other)?
        .with_retries(8)
        .with_pacing_ms(150);
    let mut db = Archive::open_cached(
        &rpc,
        &opts.index_db,
        opts.max_mib << 20,
        opts.from,
        opts.census_ttl_secs,
        opts.until,
    )
    .await
    .map_err(Error::other)?;
    let status = db.status().map_err(Error::other)?;
    if !opts.sparse_prefix && status["prefixVerifiedTrees"].is_null() && status["seedBlocks"] != 0 {
        return Err(Error::other(
            "resume unfinished --sparse-prefix before continuous replay",
        ));
    }
    let slots = &status["catalog"]["slots"];
    let floor = slots[0].as_u64().unwrap().min(slots[1].as_u64().unwrap());
    let until = opts.until.unwrap_or(floor);
    if until > floor + 1 {
        return Err(Error::other("range beyond finalized inventory"));
    }
    let stream = opts
        .program_stream
        .as_deref()
        .map(stream::endpoint)
        .transpose()?;
    if opts.select_slots || stream.is_some() {
        db.select().map_err(Error::other)?;
    }
    let first = db.next_slot();
    let mut scanned = 0;
    let report = |db: &Archive, scanned: u64| -> Result<()> {
        let mut stats = db.status().map_err(Error::other)?;
        stats["runFrom"] = first.into();
        stats["runTransactionsScanned"] = scanned.into();
        stats["elapsedMs"] = (start.elapsed().as_millis() as u64).into();
        writeln!(std::io::stdout().lock(), "{stats}")
    };
    report(&db, scanned)?;
    let expired = || opts.seconds.is_some_and(|n| start.elapsed().as_secs() >= n);
    if opts.sparse_prefix && status["prefixVerifiedTrees"].is_null() {
        for slot in db.seed_slots(&opts.rpc).await.map_err(Error::other)? {
            if expired() {
                return Ok(());
            }
            let record = reader
                .read(slot / EPOCH, true, (slot % EPOCH) * 12, 12)
                .await?;
            let (pos, n) = jetstreamer::range(&record, 0)?
                .ok_or_else(|| Error::other("missing prefix block"))?;
            let bytes = reader.read(slot / EPOCH, false, pos, n as usize).await?;
            let mut lines = vec![];
            scanned += jetstreamer::decode(slot, &bytes, &mut lines)
                .map_err(|e| Error::other(format!("seed slot {slot}: {e}")))?;
            reader.check()?;
            db.seed(slot, u64::from(n), &lines).map_err(Error::other)?;
            report(&db, scanned)?;
        }
        reader.check()?;
        db.verify_prefix(&opts.rpc).await.map_err(Error::other)?;
        report(&db, scanned)?;
    }
    while db.next_slot() < until && !expired() {
        let base = db.next_slot();
        let index = base % EPOCH;
        if let Some(ref url) = stream {
            stream::read(
                &reader,
                url,
                base,
                until,
                db.selection_tip().map_err(Error::other)?,
                |batch| {
                    reader.check()?;
                    db.commit_linked(
                        db.next_slot(),
                        batch.end,
                        batch.blocks,
                        batch.bytes,
                        &batch.jsonl,
                        Some(&batch.hash),
                    )
                    .map_err(Error::other)?;
                    scanned += batch.scanned;
                    report(&db, scanned)?;
                    Ok(!expired())
                },
            )
            .await?;
            continue;
        }
        let mut count = (EPOCH - index).min(until - base).min(INDEX_WINDOW);
        let mut selected = None;
        if opts.select_slots {
            let (end, slots) =
                signatures::locate_with(&rpc, base, base + count, || reader.check()).await?;
            count = end - base;
            selected = Some(slots);
        }
        let mut records = reader
            .read(base / EPOCH, true, index * 12, (12 * count) as usize)
            .await?;
        if let Some(slots) = selected {
            mask(base, &mut records, &slots)?;
        }
        while db.next_slot() < base + count && !expired() {
            let i = (db.next_slot() - base) as usize;
            let batch = Batch::plan(db.next_slot(), &records[i * 12..])?;
            scanned += batch.stage(&reader, &mut db).await?;
            report(&db, scanned)?;
        }
    }
    Ok(())
}
