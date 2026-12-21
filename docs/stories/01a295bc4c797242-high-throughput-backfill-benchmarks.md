---
date: 2026-12-21
type: success
status: validated
related_specs:
  - ../specs/01a295bc4c787c23-high-throughput-backfill.md
evidence_links:
  - ../specs/01a295bc4c787c23-high-throughput-backfill.md
  - ../../crates/lux-das/src/rpc_pool.rs
  - ../../crates/lux-das/src/archive/bulk.rs
  - ../../crates/lux-das/src/bin/lux-backfill/pipeline.rs
  - ../../crates/lux-das/src/bin/lux-backfill/spool.rs
---

# High-throughput resilient backfill benchmarks

Measured on Apple M4 Max (macOS, Rust release profile) on December 20, 2026 UTC. All numbers record exact commands, slot spans, and SQLite parity checks.

## Mainnet dense CAR benchmark (250999932–251000256)

Compares serial baseline replay against parallel HTTP/2 range fetching (`--concurrency 8 --workers 4`), slicing-by-8 CRC64, zero-allocation transaction pre-filtering, cached SQLite census, bulk deferred staging (`--bulk-staging --cache-mib 192`), and local SSD spooling (`--stage-dir` + `--flush-permit`).

| Workload | Blocks | CAR payload | Events | Wall s | Payload MiB/s | Changes/s | Archive DB bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Baseline serial (`df205a4`, 1 RPC census + serial CAR) | 68 | 77.78 MB | 1,032 | 6.95 | 12.2 | 148 | 1,949,696 |
| Busy-disk spool (`--flush-permit` absent, `c=8 w=4`) | 67 | 76.73 MB | 1,017 | 3.41 | 21.5 | 298 | **0 B touched** (1.3 MB spool) |
| Parallel bulk + spool drain (`c=8 w=4`, cached census) | 256 + 67 drain | 280.94 MB | 3,391 new / 4,423 total | 3.41 | **78.6** | **994** | 4,308,992 (bulk) / 5.3 MB (final) |
| Finalize (`--finalize`, 82 trees, 3,372 Merkle nodes + 3 indexes) | — | — | 4,423 | 0.04 | — | — | 5,554,176 |
| Stateless shard export (`--export-epoch 581 --range-mib 32 --zstd-level 6`, 0 RPC) | 324 | 358.72 MB | 4,423 (4,192 txs) | 4.02 | **85.1** | **1,101** | **5,655,198 B** shard (63.4× smaller) |
| Verified shard import (`--import-spools --delete-imported --bulk-staging` + `--finalize`) | 324 | 5.66 MB shard | 4,423 | 2.24 (incl. census) | — | — | `leaf_diff=0`, `node_diff=0` |

- **Zero archive-disk I/O under busy gate**: Removing `--flush-permit` before scanning 67 blocks left the archive SQLite `stat` (`mtime` and exact byte length `2,273,280`) completely unchanged while writing `1,323,074` bytes (58× smaller than raw CAR) to the zstd+SHA-256 local spool.
- **Bit-for-bit SQLite parity**: Comparing the spooled + bulk-staged + finalized 324-block database against a fresh standard replay via `EXCEPT` in both directions produced `leaf_diff = 0`, `node_diff = 0`, and `PRAGMA integrity_check = ok`.
- **HTTP/2 vs HTTP/1.1 A/B test**: Forcing `.http1_only()` on Old Faithful degraded the 323-block parallel run from `3.69 s` (`72.6 MiB/s`) to `24.45 s` (`11.0 MiB/s`, 6.6× slower) due to per-connection TLS/handshake overhead. Kept HTTP/2 multiplexing with a 45 s per-range timeout and transient retry.

## Offline 16,384-leaf SQLite bulk staging comparison

Reproduced with `cargo test --locked --release -p lux-das --features archive --lib -- --ignored --nocapture sparse_store_scale` and `bulk_store_scale` on Apple M4 Max.

| Mode | Ingest wall | Throughput | SQLite size | Bytes/leaf | Projected 1.10B V1 leaves |
| --- | ---: | ---: | ---: | ---: | ---: |
| Standard (live indexes + live Merkle nodes) | 2.509 s | 6,530 leaves/s | 7,036,928 B | 429.5 | 473 GB |
| Bulk staging (`--bulk-staging`) | **0.275 s** (9.1×) | **59,567 leaves/s** | **4,132,864 B** (-41.3%) | **252.2** | **278 GB** |
| Bulk + `--finalize` (nodes + 3 indexes) | +0.0176 s | 931,566 leaves/s | **6,770,688 B** (-3.8%) | **413.2** | **455 GB** |

## Research and rejected approaches

- **Old Faithful `epoch-*-gsfa.index.tar.zstd` (rejected)**: Probed epochs 422–1118 on `files.old-faithful.net`. GSFA tarballs are 15–40 GB per epoch, return HTTP `404` on recent epochs (1100+), and require unpacking a ~100 GB random-access `linked-log` on disk per epoch, violating bounded memory/disk constraints.
- **`PROCESS_MODE_BACKGROUND_BEGIN` on Windows (rejected)**: Lowers I/O priority but aggressively trims the process working set, causing severe SQLite cache page faults. Used `NtSetInformationProcess(ProcessIoPriority = 33, IoPriorityVeryLow = 0)` instead, which sets very-low disk priority unprivileged without trimming working set.
- **Changing `PRAGMA temp_store` after `Store::open` (caught and fixed)**: Calling `PRAGMA temp_store=MEMORY` after `CREATE TEMP TABLE watched` discarded the temp schema. Fixed by adjusting only `PRAGMA cache_size` while keeping `cache_spill=OFF`.
- **Pre-SIMD-0118 epoch-boundary staking-rewards blocks (caught and fixed)**: First-slot blocks at epoch boundaries contain multi-megabyte `kind=5` Rewards chains across `kind=6` DataFrames (measured live on `files.old-faithful.net`: `22.31 MiB` at epoch 423 slot `182736000`, `28.05 MiB` at epoch 500, `50.46 MiB` at epoch 600, peaking at `53.77 MiB` at epoch 700 before dropping to `1–2 MiB` post-SIMD-0118). Raised the single-slot CAR/frame budget to `96 MiB` with zero-copy frame slicing and a 10 MiB+ unit regression test.

## Limits and follow-up

- Raw parallel CAR replay across ~437 TB (epochs 422–1119) requires ~160–200 MiB/s sustained download bandwidth to finish within 3.5–4.5 weeks; actual elapsed time depends on host uplink, mirror availability, and idle flush duty cycle.
- Unfinalized `--bulk-staging` databases are blocked by `lux-das` serving (`Error::Incomplete`) until `--finalize` completes and live finalized roots verify.
