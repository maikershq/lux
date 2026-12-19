---
date: 2026-12-19
type: story
status: validated
related_specs:
  - ../specs/01a29048e4db76f4-local-compressed.md
evidence_links:
  - ../../crates/lux-das/tests/replay.rs
  - ../../crates/lux-das/src/scale.rs
  - ../../crates/lux-das/bench_local.py
---

# Serving compressed NFTs without an upstream DAS index

For selected trees, the missing piece was the history of leaf changes. A finalized root authenticates a candidate proof but cannot enumerate assets. Lux now builds the candidates and sibling paths from standard RPC transaction history. The primary trade-off is cold replay time and archive availability. Whole-chain coverage would require substantially more ingestion.

## Evidence and design choices

| Research | What transferred |
| --- | --- |
| [@solana, Sep 10, 2025](https://x.com/solana/status/1965850320057282982) and [Jetstreamer](https://github.com/anza-xyz/jetstreamer) | Archive replay is a viable recovery source. The published throughput used a much larger machine and network. Lux currently pages history by exact tree address to avoid downloading unrelated blocks. |
| [@espicodes, Aug 24, 2025](https://x.com/espicodes/status/1959493874889502853) and [Metaplex indexing](https://www.metaplex.com/docs/smart-contracts/bubblegum-v2/stored-nft-data) | Compression moves indexing work off chain. Store the latest writes and enough shared nodes to answer proofs. Keep finalized RPC state as the explicit trust anchor. |
| [LightDAS](https://github.com/WilfredAlmeida/LightDAS), [SPL compression](https://github.com/solana-program/account-compression) and [Bubblegum](https://github.com/metaplex-foundation/mpl-bubblegum) | Tree selection bounds replay. Check the ID derived from tree and nonce, pair schema and changelog events, and verify the resulting local root before serving reads. |
| [One-Phase Batch Update on Sparse Merkle Trees for Rollups, Oct 2023](https://arxiv.org/abs/2310.13328) and [Compact Merkle Multiproofs, Feb 2020](https://arxiv.org/abs/2002.07648) | Shared paths motivate one copy of each live node and implicit default subtrees. Lux skips superseded writes, uses ordinary per-leaf path updates and returns standard DAS proofs. It implements neither paper's full algorithm. Their numbers are not Lux performance estimates. |

Independent Rust implementation informed by documentation, public format references and transaction data. No third-party indexer source copied. This was not a formal clean-room project. The only new storage library is [rusqlite](https://github.com/rusqlite/rusqlite) 0.37 with bundled SQLite, plus transitive dependencies. Base58 decoding reuses the workspace library. The [locked dependency set](../../Cargo.lock) adds eight packages including build dependencies. No service daemon or ingestion plugin is required.

## Public mainnet replay

The [four fixtures](../../crates/lux-das/tests/fixtures) use reduced standard RPC payloads. Captured each tree at sequence four, with finalized slots 483558270, 483558271, 483558272 and 483558274. These small trees test correctness and restarts. They cannot establish catch-up rates for large, busy trees.

| Tree | Case | Live leaves |
| --- | --- | ---: |
| `FTG83dDUReFMssg3YJXzgg76Ei48HuQHRst2exqUD2na` | V1 verified collection | 4 |
| `29rBUjHBUcE5kFAs4Bn6tA6E6K3fpFoihNGqXdTveBfS` | V2 collection | 4 |
| `2PbXFeritApk3ASRAxTwJrKjERaXQKztz6i7JRtdAtpJ` | V2 transfers and two different trees in one transaction | 2 |
| `H89eGxSxa9Cb15aLsa9cFJnNu74agTjvBD1jRXLg64RH` | V1 mints followed by burns | 0 |

Run `cargo test --locked -p lux-das --test replay`. The mock permits only `getSignaturesForAddress`, `getTransaction` and `getMultipleAccounts`. It checks paginated replay, nested calls, loaded keys, event corruption, missing sequences, stale roots, removal and restart. An unchanged restart performs zero historical transaction reads. Advancing one mint requires one transaction fetch. A corrupt root originally made replay stall at a completed cursor. The regression test now checks that a stable mismatched tree rebuilds on the next pass.

On Linux x86-64, December 19, 2026, the read-only container had one CPU and 64 MiB with a writable data volume. The witness setting was absent. Use the [Docker quick start](../../README.md#lightweight-das-service) with the following additions before starting the process. For this selected-tree measurement, replace `-e LUX_DAS_FULL_CHAIN` with `-e LUX_DAS_TREES -e LUX_DAS_HISTORY_DELAY_MS` in Docker.

```bash
unset LUX_DAS_FULL_CHAIN LUX_DAS_MAX_MIB
export LUX_DAS_TREES=FTG83dDUReFMssg3YJXzgg76Ei48HuQHRst2exqUD2na,29rBUjHBUcE5kFAs4Bn6tA6E6K3fpFoihNGqXdTveBfS,2PbXFeritApk3ASRAxTwJrKjERaXQKztz6i7JRtdAtpJ,H89eGxSxa9Cb15aLsa9cFJnNu74agTjvBD1jRXLg64RH
export LUX_DAS_HISTORY_DELAY_MS=1500
```

Measured from container start until `GET /health` reported four ready trees, polling once per second. Cold replay from 22:02:10 UTC took **93.1 s** with public RPC throttling and replica lag. The index occupied **53,248 bytes** and high-water RSS reached 7,252 KiB. Restart at 22:04:09 UTC reused the same index and took 61.1 s because one rate-limited root check waited for the next poll. The release executable measured 7,696,528 bytes. Read file sizes with `wc -c` and process high-water RSS with `grep VmHWM /proc/1/status` inside the container.

Run `python3 crates/lux-das/bench_local.py` from the host after startup. The client checks ownership, duplicate positions, proof verification, collection and combined owner queries. Public RPC throttled an unpaced attempt at the supplied proof check. The paced run separates requests by five seconds, includes retry time in each sample and reports medians over three rounds. Network calls remain necessary for current finalized roots.

Measured 22:05:31–22:07:23 UTC on the same host and executable after restart. Verified slots 483562175, 483562409 and 483562576. Peak query-process RSS was 7,152 KiB. No witness endpoint was configured.

| Operation | Median ms | Max ms |
| --- | ---: | ---: |
| Four asset positions, three distinct leaves | 65.8 | 73.2 |
| Two proofs from different trees | 33.0 | 34.8 |
| Supplied proof check | 27.7 | 29.1 |
| Local collection page | 59.2 | 15,104.9 |
| Owner and collection intersection | 56.3 | 513.9 |

The maximum collection latency includes a single HTTP 429 and the benchmark client's 15-second backoff. The server surfaces throttling to callers. Different workloads, upstream load and cadence preclude a direct speedup claim against the [older witness benchmark](01a290182862724b-mixed-das-validation.md).

## Offline scale test

On an Apple M4 Max running macOS, December 19, 2026, 22:01:28–22:01:32 UTC, a release test built 16,384 synthetic V1 leaves in a depth-20 tree in 4.28 s and assembled and verified 1,024 local paths in 134.8 ms. SQLite occupied 16,900,096 bytes. Peak test-process RSS was 6,160,384 bytes. No network, historical downloads or finalized root checks enter this microbenchmark. Compact synthetic metadata and batches of 16 writes affect file size and timing. Do not extrapolate directly to full-chain hardware requirements.

```bash
cargo test --locked --release -p lux-das --lib --no-run
# Run the emitted test executable directly so the timer excludes compilation.
# Replace TEST_BINARY below with the path printed by cargo.
/usr/bin/time -l TEST_BINARY --ignored --nocapture sparse_store_scale
```

## X research log

December 19, 2026. Run `20261219T214910Z_sweep_custom_3ba129` returned 14 results. The cited @solana post showed 724 likes and 27 bookmarks. The @espicodes post showed 75 likes and 23 bookmarks. Neither metric was used as technical evidence. No query relaxation, sign-in or X throttling warnings.

```text
sweep --q 'top:("Bubblegum" OR "compressed NFTs") ("indexer" OR "backfill" OR "proofs") Solana -filter:retweets' --q 'top:("cNFT" OR "Bubblegum") ("indexing" OR "DAS") (trees OR LightDAS OR github) -filter:retweets' --q 'top:("getSignaturesForAddress" OR "geyser") (backfill OR archive) Solana -filter:retweets' --limit 14 --max-per-author 2 --attachments urls --expand-truncated 2
```
