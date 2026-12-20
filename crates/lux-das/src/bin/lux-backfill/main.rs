//! Offline archive writer. Never opens a serving socket.
mod crc64;
mod fast_scan;
mod ioprio;
mod jetstreamer;
mod mirror;
mod pipeline;
mod project;
mod sink;
mod spool;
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
use pipeline::Batch;
use sink::{Sink, SinkConfig};
use spool::SpoolFrame;
use std::{
    collections::BTreeSet,
    io::{Error, Result, Write},
    path::PathBuf,
    time::Instant,
};
use transport::Reader;

const EPOCH: u64 = 432_000;
const SELECT_WINDOW: u64 = 4096;
const RAW_WINDOW: u64 = 16_384;

#[derive(Parser)]
#[command(
    name = "lux-backfill",
    version,
    about = "Stage Bubblegum history from selected blocks or a finalized program stream"
)]
struct Options {
    /// Standard finalized Solana RPC (or comma-separated list) for census and optional slot selection.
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
    /// Concurrent Old Faithful HTTP range fetches.
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u8).range(1..=16))]
    concurrency: u8,
    /// Parallel CPU block decode worker threads.
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u8).range(1..=8))]
    workers: u8,
    /// SQLite page cache size in MiB (raises process hard_heap_limit accordingly).
    #[arg(long, default_value_t = 64, value_parser = clap::value_parser!(u64).range(4..=512))]
    cache_mib: u64,
    /// Defer secondary indexes and Merkle node maintenance during bulk backfill.
    #[arg(long)]
    bulk_staging: bool,
    /// Rebuild Merkle nodes and secondary indexes on a bulk-staged DB, then exit.
    #[arg(long, conflicts_with = "bulk_staging")]
    finalize: bool,
    /// Fast local directory for crash-safe delta spooling when archive disk is busy.
    #[arg(long)]
    stage_dir: Option<PathBuf>,
    /// Maximum local spool size in MiB before pausing ingestion until flush.
    #[arg(long, default_value_t = 2048, value_parser = clap::value_parser!(u64).range(16..=65536))]
    stage_max_mib: u64,
    /// Separate 15-second supervisor permit gating writes to --index-db.
    #[arg(long)]
    flush_permit: Option<PathBuf>,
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

fn main() -> Result<()> {
    let opts = Options::parse();
    ioprio::set_very_low_io_priority();
    let rt = if opts.concurrency <= 1 && opts.workers <= 1 {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
    } else {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(usize::from(opts.workers).max(1))
            .enable_all()
            .build()?
    };
    rt.block_on(run(opts))
}

async fn run(opts: Options) -> Result<()> {
    let start = Instant::now();
    if opts.max_mib == 0
        || opts.max_mib >= (1 << 24)
        || opts.until.is_some_and(|end| end <= opts.from)
    {
        return Err(Error::other("invalid budget or slot range"));
    }
    // Scale SQLite process heap ceiling to cover page cache plus dirty-page headroom.
    let heap_limit = (opts.cache_mib + 128) << 20;
    let budget = rusqlite::Connection::open_in_memory().map_err(Error::other)?;
    budget
        .execute_batch(&format!("PRAGMA hard_heap_limit = {heap_limit};"))
        .map_err(Error::other)?;
    let reader = Reader::new(opts.permit, opts.kib_per_sec * 1024)?;
    reader.check()?;
    let rpc = Source::new(&opts.rpc)
        .map_err(Error::other)?
        .with_retries(8)
        .with_pacing_ms(150);

    if opts.finalize {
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
        db.configure_cache(opts.cache_mib).map_err(Error::other)?;
        let report = db.finalize().map_err(Error::other)?;
        writeln!(std::io::stdout().lock(), "{report}")?;
        return Ok(());
    }

    let stream = opts
        .program_stream
        .as_deref()
        .map(stream::endpoint)
        .transpose()?;
    let selecting = opts.select_slots || stream.is_some();
    let cfg = SinkConfig {
        index_db: opts.index_db,
        max_bytes: opts.max_mib << 20,
        from: opts.from,
        census_ttl_secs: opts.census_ttl_secs,
        until: opts.until,
        selecting,
        bulk_staging: opts.bulk_staging,
        cache_mib: opts.cache_mib,
        stage_dir: opts.stage_dir,
        stage_max_bytes: opts.stage_max_mib << 20,
        flush_permit: opts.flush_permit,
    };
    let mut sink = Sink::open(cfg, rpc).await?;
    let status = sink.status()?;
    if !opts.sparse_prefix && status["prefixVerifiedTrees"].is_null() && status["seedBlocks"] != 0 {
        return Err(Error::other(
            "resume unfinished --sparse-prefix before continuous replay",
        ));
    }
    let floor = sink.floor();
    let until = opts.until.unwrap_or(floor);
    if until > floor + 1 {
        return Err(Error::other("range beyond finalized inventory"));
    }
    let first = sink.next_slot();
    let mut scanned = 0u64;
    let report = |sink: &Sink, scanned: u64| -> Result<()> {
        let mut stats = sink.status()?;
        stats["runFrom"] = first.into();
        stats["runTransactionsScanned"] = scanned.into();
        stats["elapsedMs"] = (start.elapsed().as_millis() as u64).into();
        writeln!(std::io::stdout().lock(), "{stats}")
    };
    report(&sink, scanned)?;
    let expired = || opts.seconds.is_some_and(|n| start.elapsed().as_secs() >= n);
    if opts.sparse_prefix && status["prefixVerifiedTrees"].is_null() {
        let seed_slots = sink
            .archive_mut()?
            .seed_slots(&opts.rpc)
            .await
            .map_err(Error::other)?;
        for slot in seed_slots {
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
            sink.archive_mut()?
                .seed(slot, u64::from(n), &lines)
                .map_err(Error::other)?;
            sink.sync_meta()?;
            report(&sink, scanned)?;
        }
        reader.check()?;
        sink.archive_mut()?
            .verify_prefix(&opts.rpc)
            .await
            .map_err(Error::other)?;
        sink.sync_meta()?;
        report(&sink, scanned)?;
    }

    let select_rpc = Source::new(&opts.rpc)
        .map_err(Error::other)?
        .with_retries(8)
        .with_pacing_ms(150);
    let window_slots = if opts.select_slots {
        SELECT_WINDOW
    } else {
        RAW_WINDOW
    };
    while sink.next_slot() < until && !expired() {
        let base = sink.next_slot();
        let index = base % EPOCH;
        if let Some(ref url) = stream {
            let mut pages = Vec::new();
            stream::read(&reader, url, base, until, sink.selection_tip(), |batch| {
                reader.check()?;
                pages.push(batch);
                Ok(false)
            })
            .await?;
            for batch in pages {
                let frame = SpoolFrame {
                    start: sink.next_slot(),
                    end: batch.end,
                    blocks: batch.blocks,
                    bytes: batch.bytes,
                    scanned: batch.scanned,
                    tip: Some(batch.hash),
                    jsonl: batch.jsonl,
                };
                let more = sink.commit_batch(frame, &|| reader.check()).await?;
                scanned += batch.scanned;
                report(&sink, scanned)?;
                if !more || expired() {
                    break;
                }
            }
            continue;
        }
        let mut count = (EPOCH - index).min(until - base).min(window_slots);
        let mut selected = None;
        if opts.select_slots {
            let (end, slots) =
                signatures::locate_with(&select_rpc, base, base + count, || reader.check()).await?;
            count = end - base;
            selected = Some(slots);
        }
        let mut records = reader
            .read(base / EPOCH, true, index * 12, (12 * count) as usize)
            .await?;
        if let Some(slots) = selected {
            mask(base, &mut records, &slots)?;
        }
        let batches = Batch::plan_all(sink.next_slot(), base, &records)?;
        let mut keep_going = true;
        pipeline::run_async(
            &reader,
            base / EPOCH,
            batches,
            usize::from(opts.concurrency),
            usize::from(opts.workers),
            async |d| {
                reader.check()?;
                let frame = SpoolFrame {
                    start: d.start,
                    end: d.end,
                    blocks: d.blocks,
                    bytes: d.bytes,
                    scanned: d.scanned,
                    tip: None,
                    jsonl: d.jsonl,
                };
                let has_room = sink.commit_batch(frame, &|| reader.check()).await?;
                scanned += d.scanned;
                report(&sink, scanned)?;
                Ok(has_room && !expired())
            },
        )
        .await?;
        if sink.can_flush() {
            sink.flush_spool(&|| reader.check()).await?;
        }
        if !sink.can_flush() && !sink.has_spool_space() {
            keep_going = false;
        }
        if !keep_going {
            break;
        }
    }
    if sink.can_flush() {
        sink.flush_spool(&|| reader.check()).await?;
    } else {
        sink.flush_meta_if_dirty()?;
    }
    Ok(())
}
