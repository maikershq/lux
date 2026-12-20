---
date: 2026-12-20
type: story
status: active
---

# Historical backfill measurements

**Mainnet coverage remains partial.** The [compact index](../specs/01a290b8bb247729-compact-backfill.md) cuts local storage and replay work. Finishing mainnet still requires a sustained stream of historical Bubblegum transactions with inner instructions. All sizes below exclude exported input, snapshots, journals and temporary files.

## Offline comparison

Apple M4 Max, macOS, 2026-12-20 00:02:22–00:02:50 UTC. Alternated three release runs each of `d7e1cdd84e18` and the compact implementation. Each builds a new depth-20 database with 16,384 consecutive synthetic V1 mints in groups of 16, unique owners, short names and no collection. Each run then assembles and checks 1,024 proofs locally. No network or archive decoding. Times and peak process RSS are medians. Disk is the final SQLite main file.

| Metric | Previous | Compact |
| --- | ---: | ---: |
| SQLite bytes | 16,900,096 | 7,036,928 |
| Seconds to ingest | 5.268 | 2.633 |
| Milliseconds for all proofs | 136.58 | 84.55 |
| Peak process RSS, bytes | 6,193,152 | 6,897,664 |

SQLite used **58.4% less space**. Ingestion varied from 3.83 to 9.29 seconds previously and 2.02 to 3.65 seconds with compaction. The median halved, while process memory increased. Do not extrapolate SSD timings to an external disk or a billion-row B-tree.

Run in each checkout. The grouped workload is available on the compact release only.

```bash
cargo test --locked --release -p lux-das --lib --no-run
# Use the executable printed by Cargo so time measures the test process alone.
/usr/bin/time -l "$TEST_BINARY" --ignored --nocapture sparse_store_scale
/usr/bin/time -l "$TEST_BINARY" --ignored --nocapture grouped_store_scale
```

## Sizing a full index

A finalized mainnet `getProgramAccounts` scan at slot 483591485 on December 19 at 23:51 UTC returned 11,148 [Bubblegum TreeConfig accounts](https://github.com/metaplex-foundation/mpl-bubblegum/blob/main/clients/rust/src/generated/accounts/tree_config.rs). On the same Mac, filter program `BGUMAp9Gq7iTEuizy4pqaxsTyUCBK68MDfK752saRPUY` by the first eight bytes of SHA-256 of `account:TreeConfig` at offset zero. Request base64 data at offset 72, length 16. Sum the second little-endian u64, `num_minted`. The result was **1,101,869,273 cumulative mints**. Burns, replacements, closed trees and later mints can change the number of records required.

For sizing only, multiply measured SQLite bytes per position by that cumulative count. The grouped benchmark ran once from 00:02:50–00:03:07 UTC on December 20 on the same Mac. It adds a delegate, verified collection index, V2 hashes, flags, name, symbol and a unique URI. Each row describes a separate synthetic workload, with decimal storage units.

| Workload | File bytes for 16,384 leaves | Bytes per position | Projected file |
| --- | ---: | ---: | ---: |
| V1 short name | 7,036,928 | 429.5 | 473 GB |
| Grouped V2, 128-byte URI | 13,647,872 | 833 | 918 GB |
| Grouped V2, 512-byte URI | 21,544,960 | 1,315 | 1.45 TB |

These scenarios are neither a population sample nor an upper bound. Large metadata can force overflow pages. Fragmentation, out-of-order writes, secondary indexes and tree distribution change the result. Measure growth with representative input before allocating the final disk. Allow separate capacity for rollback. Stream filtered historical data to avoid keeping the entire ledger.

## Mainnet checks

- **Import** — December 20, 00:04:43–00:04:45 UTC, same Mac. Ran the [fixture export](01a2906da9e9752f-chain-discovery-validation.md#mainnet-observations) and [JSON Lines import](../specs/01a2906da9e97fb5-chain-discovery.md#optional-bulk-replay) against a new file. The two scans at slots 483595110 and 483595114 identified 9,407 active trees and 1,192,446,069 target changes. Twenty transactions staged 17 changes in five ranges. Eleven packed records used 2,396 payload bytes in total, plus two tombstones. SQLite `PRAGMA integrity_check` returned `ok`. No tree published during import.
- **Canary** — Linux x86-64, one CPU, 64 MiB, December 20, 00:06:07–00:07:42 UTC. Used the same import, then the [Docker service](../../README.md#lightweight-das-service) with `--history-batch 4` and no witness. On shutdown SQLite `PRAGMA quick_check` passed. `SELECT count(*),sum(base),sum(assets) FROM tree WHERE base>0` returned 10 verified trees, 22 changes and 16 live assets. Peak process RSS from `grep VmHWM /proc/1/status` was 14,516 KiB. Most history was still missing.
- **Live reads** — Ran `python3 crates/lux-das/bench_local.py http://127.0.0.1:8891 1` during that canary, 00:06:20–00:07:15 UTC. Asset batch and proof batch each needed one throttle retry, taking 15.14 and 15.05 seconds respectively. Verification, group and search took 38.7, 29.1 and 35.8 ms. Final search slot 483595809. The canary and an existing reader shared RPC capacity. These are individual calls.
- **Regression tests** — `cargo test --locked -p lux-das` covers reordered replies, missing transactions, throttling, fallback to single requests, restart after a partial import, pages of failed signatures, mixed JSON and packed records, holes, burns, rollback, and byte-for-byte proof comparison against a complete tree. In the two-tree fixture, eight transaction reads take two batch requests. An endpoint rejecting the first batch takes nine requests including the rejection.

## What helps with history

[Anza on X](https://x.com/anza_xyz/status/1965796426073727167) and [Triton on X](https://x.com/triton_one/status/2074435291406864858) point to [Jetstreamer](https://github.com/anza-xyz/jetstreamer) and [Old Faithful](https://github.com/rpcpool/yellowstone-faithful). Their [archive guide](https://blog.triton.one/streaming-solanas-history-the-open-path-to-backfill-indexing/) describes streaming epoch data. A separate decoder can filter Bubblegum calls, retain raw inner instructions and feed Lux via stdin. The quoted replay rates depend on high-bandwidth hardware. This release adds no archive runtime or external DAS dependency.

The [SolArchive transaction schema](https://huggingface.co/datasets/solarchive/solarchive/blob/main/schemas/transactions.json) lacks required inner instruction bytes. The [Sec3 sample](https://github.com/coderrect-inc/sec3-solana-txs) covers only a limited period. Neither supplies a full verified seed. With 1.19 billion changes, even a hypothetical sustained 100 changes per second takes about 138 days, excluding new changes. Achieving that throughput requires measuring extraction, transfer, SQLite writes and final root checks together.

[Batch updates for sparse Merkle trees](https://arxiv.org/abs/2310.13328) and [compact ranges](https://github.com/transparency-dev/merkle/blob/main/docs/compact_ranges.md) motivated sharing work across adjacent positions. Lux keeps the existing Bubblegum hash order and supports replacements. The implementation uses bounded blocks and does not assume an append-only tree.
