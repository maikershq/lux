---
date: 2026-12-21
type: spec
status: active
---

# High-throughput resilient archive backfill

Extend [streaming archive backfill](01a290d445957006-archive-backfill.md) and `lux-das` RPC transport to sustain weeks-scale mainnet Bubblegum backfills under strict disk budgets (< 2 TiB) and shared-host I/O isolation. Retain the serving binary's minimal dependencies and never publish unverified trees.

## Problem and goal

Public Solana RPC endpoints throttle high-volume `getProgramAccounts`, `getBlock`, and `getSignaturesForAddress` bursts with HTTP `429`. Restarting a supervised worker re-runs two multi-megabyte `getProgramAccounts` census scans per launch and aborts on the first `429`. Meanwhile, serial single-range CAR reads cap network throughput well below available bandwidth, bit-by-bit CRC64 checks and per-transaction heap allocations bottleneck CPU decode, and small 128-event SQLite commits with live secondary indexes and Merkle node rewrites thrash shared HDDs.

The goal is fourfold:

1. Eliminate RPC startup storms and `429` aborts across both `lux-das` and `lux-backfill`.
2. Sustain multi-hundred-MiB/s pipelined Old Faithful CAR streaming and parallel CPU decoding without requiring RPC during raw replay.
3. Decouple fast ingestion from slow archive disk writes so shared disks experience zero I/O during busy windows and sequential, low-priority writes during idle windows.
4. Keep total archive SQLite storage under 2 TiB with explicit finalization before serving.

## Scope and non-goals

- In scope: multi-RPC endpoint pool with AIMD pacing and `Retry-After` backoff; SQLite census caching with TTL; slicing-by-8 CRC64 and zero-allocation transaction pre-filtering; concurrent ordered CAR range fetching and multi-worker decoding; deferred bulk staging (`--bulk-staging` + `--finalize`); crash-safe local staging spool (`--stage-dir`, `--stage-max-mib`, `--flush-permit`); native Windows very-low I/O priority (`ProcessIoPriority = 0`).
- Non-goals: trusting unverified third-party DAS providers, caching raw epoch CARs on disk, adding new runtime dependencies to `lux-das` serving, or automatically promoting staged databases into live serving.

## Architecture

### Diagram: RPC resilience and census cache

![RPC resilience and census cache](./diagrams/01a295bc4c787c23/rpc-resilience.svg)

This diagram shows how `lux-das` and `lux-backfill` avoid `429` restart storms and recover cleanly from rate limits. Read it when debugging RPC throttling, endpoint rotation, or census freshness.

- Main entities: `archive_census` caches the finalized tree catalog in SQLite across restarts; `Source` manages one or more comma-separated HTTP(S) RPC endpoints with per-endpoint cooldowns and AIMD spacing.
- Flow: 1. Worker opens SQLite and checks `archive_census` age against `--census-ttl-secs`. 2. On cache hit, startup skips `getProgramAccounts`. 3. On any RPC call, `Source` picks the earliest ready endpoint, parses `Retry-After` on `429`/`-32429`/`5xx`, backs off while polling the local permit, and rotates to healthy fallbacks.
- Failure/edge paths: All endpoints exhausted past the retry budget fails closed without advancing checkpoints; revoked permits abort backoff sleeps promptly.
- References: [source.rs](../../crates/lux-das/src/source.rs), [rpc_pool.rs](../../crates/lux-das/src/rpc_pool.rs), [signatures.rs](../../crates/lux-das/src/archive/signatures.rs), [census_cache.rs](../../crates/lux-das/src/archive/census_cache.rs).

### Diagram: Tiered pipelined backfill

![Tiered pipelined backfill](./diagrams/01a295bc4c787c23/pipeline.svg)

This diagram shows how network ingestion, CPU decode, fast local spooling, and slow archive commits are decoupled. Read it when tuning concurrency, memory, disk contention, or flush scheduling.

- Main entities: `Reader` prefetches bounded HTTP 206 CAR ranges concurrently under a shared token bucket; `Decode Pool` verifies CIDs/CRC64 and extracts Bubblegum changes across bounded worker threads; `Stage Spool` persists crash-safe framed batches on fast local storage; `Archive SQLite` receives sorted, coalesced bulk writes only when `--flush-permit` is fresh.
- Flow: 1. Fetch `N` concurrent 8 MiB ranges from Old Faithful with transient retry. 2. Decode blocks in parallel and reorder strictly by slot range. 3. Append compact Bubblegum change batches to `Stage Spool` without touching the archive disk. 4. When `--flush-permit` is fresh (or when no spool is configured), merge sorted `(t, pos, seq)` batches into `Archive SQLite` at `IoPriorityVeryLow` with deferred secondary indexes and deferred Merkle nodes. 5. Run `--finalize` once before serving to rebuild Merkle `node` tiles and secondary indexes sequentially.
- Failure/edge paths: Truncated spool tails are detected via per-frame SHA-256 checksums and rejected or cleanly trimmed only past the last valid frame; unfinalized bulk databases are explicitly rejected by `lux-das` serving (`Error::Incomplete`); spool capacity cap pauses ingestion before filling local storage; single-slot CAR/frame budgets allow up to 96 MiB to handle pre-SIMD-0118 epoch-boundary staking-rewards blocks (observed up to 53.8 MiB at epoch 700).
- References: [pipeline.rs](../../crates/lux-das/src/bin/lux-backfill/pipeline.rs), [spool.rs](../../crates/lux-das/src/bin/lux-backfill/spool.rs), [bulk.rs](../../crates/lux-das/src/archive/bulk.rs), [ioprio.rs](../../crates/lux-das/src/bin/lux-backfill/ioprio.rs).

## CLI and storage contract

New optional flags on `lux-backfill` (all defaults preserve prior behavior):

- `--rpc`: accepts one or more comma-separated HTTP(S) finalized RPC endpoints (`LUX_DAS_RPC`).
- `--census-ttl-secs <SECS>` (default `21600`): reuse cached `archive_census` when younger than TTL and covering `--until`.
- `--concurrency <N>` (default `1`, range `1..=16`): concurrent HTTP 206 CAR range fetches.
- `--workers <N>` (default `1`, range `1..=8`): parallel CPU block decode threads.
- `--cache-mib <N>` (default `64`, range `4..=512`): SQLite page cache size in MiB (scales process `hard_heap_limit` to `cache + 128 MiB`).
- `--bulk-staging`: drop secondary indexes (`asset_id`, `holder`, `collection`) and defer Merkle `node` maintenance during backfill; sets `archive_meta.bulk_pending = 1`.
- `--finalize`: rebuild Merkle `node` tiles bottom-up from `leaf`, recreate secondary indexes sequentially, and clear `bulk_pending`.
- `--stage-dir <DIR>` and `--stage-max-mib <N>` (default `2048`): crash-safe local binary staging spool + mirrored cursor/census state so ingestion runs with zero archive-disk I/O while `--flush-permit` is inactive.
- `--flush-permit <PATH>`: separate 15-second supervisor heartbeat gating writes to `--index-db`.
- `--range-mib <N>` (default `32`, range `4..=64`): CAR HTTP range chunk size in MiB (larger chunks reduce origin Class B range calls and sustain higher per-IP throughput).
- `--zstd-level <N>` (default `6`, range `1..=9`): zstd compression level for exported shard frames.
- `--export-epoch <EPOCH>` + `--export-dir <DIR>`: stateless single-epoch Old Faithful CAR exporter (requires zero Solana RPC and zero SQLite). Streams and verifies the epoch in parallel, coalesces batches into zstd+SHA-256 frames in `epoch-NNNN.spool.part`, atomically renames to `epoch-NNNN.spool`, and writes `epoch-NNNN.done.json` with exact SHA-256 and slot bounds. Idempotently skips already-verified epochs.
- `--import-spools <DIR>` + `--delete-imported`: sequentially verifies `epoch-NNNN.done.json` and `epoch-NNNN.spool` SHA-256 digests starting at the database cursor, enforces strict slot continuity (slicing overlapping first-epoch frames at the exact cursor), commits coalesced multi-frame batches under `--permit` / `--flush-permit`, and optionally deletes each `.spool` after its epoch commits.

## Sharded epoch export and CDN resilience

To finish full-history CAR scans in days across independent stateless workers without saturating any single IP:

- `transport::Reader` parses HTTP `429` `Retry-After` headers and `"paused for N minutes/seconds/hours"` CDN cooldown hints into a shared `BanGate` so concurrent streams pause together without sending stray requests during cooldown.
- Large CAR ranges (`>= 4 MiB`) use a 20-second per-chunk read stall cutoff and single-copy head-of-line hedging after `2.5 s` across pooled HTTP/2 clients.
- Independent workers export disjoint epochs with `--export-epoch` (zero RPC, bounded RAM/disk) and transfer compact zstd+SHA-256 shards to the archive host for ordered `--bulk-staging --import-spools` merge and `--finalize` root verification.

## Acceptance criteria

- Multi-RPC `Source` recovers from simulated HTTP `429` with `Retry-After`, JSON-RPC `-32429`, and HTTP `503` by rotating endpoints and respecting permit revocation during backoff.
- Cached census reopens SQLite with zero RPC calls within TTL and refreshes automatically when stale or behind `--until`.
- Slicing-by-8 CRC64 matches the bit-by-bit reference on randomized inputs and edge lengths; zero-allocation transaction pre-filtering matches full decoding across V1, V2, ALT, CPI, and malformed-transaction test suites.
- Parallel CAR streaming + multi-worker decode produces bit-for-bit identical SQLite rows to serial raw replay on mainnet fixtures (`250999932..251000000`).
- `--bulk-staging` followed by `--finalize` matches standard ingestion bit-for-bit across `leaf`, `node`, `pending`, and local proof verification; `lux-das` refuses to serve an unfinalized bulk database.
- `--stage-dir` + `--flush-permit` ingests batches with zero writes to `--index-db` while the flush permit is absent, recovers cleanly after interruption, and flushes all staged changes accurately once the flush permit is restored.
- All non-Markdown source files stay under 420 LOC; `cargo fmt`, `cargo clippy --workspace --all-targets -- -D warnings`, and `cargo test --workspace --features lux-das/archive` pass with zero warnings.

## Test plan

- Unit tests in `lux-das` for `rpc_pool`, `census_cache`, `signatures` backoff, `crc64` parity, fast transaction pre-filter, parallel ordered pipeline, bulk staging + finalize parity, unfinalized serving rejection, and staging spool crash/flush semantics.
- Release benchmarks comparing baseline vs optimized throughput on mainnet `250999932..251000000` (68 blocks, 77.8 MB) and 16,384-leaf synthetic V1/V2 storage sizing.
