---
date: 2026-12-19
type: story
status: validated
related_specs:
  - ../specs/01a2906da9e97fb5-chain-discovery.md
evidence_links:
  - ../../crates/lux-das/tests/chain.rs
  - ../../crates/lux-das/src/catalog.rs
  - ../../crates/lux-das/src/import.rs
  - ../../crates/lux-das/bench_local.py
---

# Measuring chain-wide Bubblegum discovery

**Inventory is cheap. Historical coverage is expensive.** The two program responses below identified 9,407 active trees at the observed slots. Only trees with complete replay and matching live roots were served. No full-mainnet replay was completed or timed.

## What changed the design

| Evidence | Decision |
| --- | --- |
| [Solana account slicing](https://solana.com/docs/rpc/http/getprogramaccounts) and [compression program](https://github.com/solana-program/account-compression) | Fetch headers from both programs and derive the authority locally. An account count alone includes unrelated compression users. |
| [Metaplex on transaction history](https://www.metaplex.com/docs/smart-contracts/bubblegum-v2/stored-nft-data) and [Bubblegum recovery](https://github.com/metaplex-foundation/mpl-bubblegum/blob/main/programs/bubblegum/README.md) | Reconstruct the latest leaves from successful events. A root by itself cannot enumerate owners. Check both the active root and sequence before publishing. |
| [Jetstreamer release on X](https://x.com/Sam0xSol/status/1980794841974870134), [archive operator experience](https://x.com/brianlong/status/2102743642309857720), [Jetstreamer](https://github.com/anza-xyz/jetstreamer) and [Old Faithful](https://github.com/rpcpool/yellowstone-faithful) | Use per-tree RPC for gaps and accept decoded JSON Lines for bulk input. Keep the heavy archive stack optional. No Jetstreamer throughput figure applies to this test. Raw CAR decoding and a complete export remain separate work. |
| [Sarkar et al., LSM compaction design space, February 2022](https://arxiv.org/abs/2202.04522) | Measure storage and write costs separately from read timing. Keep existing SQLite and batch deduplicated writes. No LSM engine or paper-specific speedup assumed. |

Independent Rust implementation using existing dependencies and public protocol references. No new Cargo packages, external DAS calls or service dependencies in chain mode. Benchmark client uses Python's standard library.

## Mainnet observations

Linux x86-64, December 19, 2026 UTC. Run the [Docker quick start](../../README.md#lightweight-das-service) with one CPU, a 64 MiB memory limit and a persistent writable volume. Leave the witness unset. Measure high-water RSS with `grep VmHWM /proc/1/status` in the container. Check actual disk usage separately from the SQLite main-file size reported by `/health`.

The first canary staged 20 historical transactions from the [four public replay fixtures](../../crates/lux-das/tests/fixtures) at 22:39:32–22:39:34. Its catalog at slots 483571507 and 483571509 contained 9,407 positive-sequence trees, 1,741 zero-sequence trees and 278 unrelated accounts. One transaction also carried a change on another tree. The importer staged 17 changes. The four complete trees represented 16 changes and ten live assets. The other change stayed pending. The main file occupied 1,138,688 bytes after import.

Reproduce the seed with the following command and the [offline import instructions](../specs/01a2906da9e97fb5-chain-discovery.md#optional-bulk-replay). Rerunning on the same index should report zero newly staged changes for this input. The test verifies idempotence, interrupted import and lookup-table keys.

```bash
python3 - <<'PY' >changes.jsonl
import json
from pathlib import Path
for fixture in sorted(Path("crates/lux-das/tests/fixtures").glob("replay-*.json")):
    for tx in json.loads(fixture.read_bytes())["transactions"]:
        print(json.dumps(tx, separators=(",", ":")))
PY
cargo test --locked -p lux-das --test chain
cargo test --locked -p lux-das --lib import::tests
```

With a 1,500 ms history delay the first process grew to 50 verified trees and 56 live assets by 22:45:06. Public RPC throttling and replica lag left some trees waiting. An initial run of three benchmark rounds needed five 15-second rate-limit retries. Review also exposed slow retries after transient failures and concurrent index writers. The release acquires an exclusive SQLite lock, retries trees independently and rechecks complete checkpoints in batches of up to 16.

The release restarted at 22:45:06 on the same database with a 3,000 ms history delay and a 300-second refresh period. At slots 483573048 and 483573050, the scan observed **1,192,442,139 changes** across the 9,407 eligible trees. A change can be a mint, transfer, update or removal. It is not a unique asset count. By 22:45:53 all 50 saved trees were verified again. Peak RSS at the end of the following probe was 14,720 KiB.

A live asset outside the fixtures, `CsDv1co7MymyctwqRDhFKwV6VbX8W1zDkiTQXRkU35Fe`, appeared in the [README owner query](../../README.md#lightweight-das-service). Between 22:45:53 and 22:46:13 the owner page took 40.7 ms, `getAssetProof` took 22.5 ms, `verifyAssetProof` took 30.3 ms at slot 483573335 and `getAsset` took 34.4 ms. These are single calls with no retries. The leaf, tree and owner matched.

### Release query timing

Run `python3 crates/lux-das/bench_local.py http://127.0.0.1:8891 3` after the sample trees verify. Three paced rounds ran 22:46:23–22:47:59 during background replay, with 53 verified trees at the start. Finalized search slots were 483573526, 483573687 and 483573853. No retries occurred in these rounds. The difference from the earlier throttled run does not establish a causal speedup.

| Operation | Median ms | Max ms |
| --- | ---: | ---: |
| Four asset positions, three distinct leaves | 47.9 | 77.3 |
| Two proofs from different trees | 31.5 | 33.1 |
| Supplied proof check | 23.5 | 32.0 |
| Collection page | 25.9 | 28.2 |
| Owner and collection intersection | 26.3 | 27.2 |

Public RPC still limits catch-up. Per-transaction requests alone are impractical for a billion changes. A full historical deployment needs adequate disk and a high-throughput archive export or history source. A bounded disk setting pauses growth when exceeded. These measurements establish partial serving and automatic discovery only.

## Offline scale

Apple M4 Max on macOS, December 19, 2026 UTC, stripped release test executables. Use the binary emitted by Cargo in place of `TEST_BINARY`. Run each case as a separate process.

```bash
cargo test --locked --release -p lux-das --lib --no-run
/usr/bin/time -l TEST_BINARY --ignored --nocapture inventory_scale
/usr/bin/time -l TEST_BINARY --ignored --nocapture sparse_store_scale
```

| Test | Results |
| --- | --- |
| [16,384 synthetic headers](../../crates/lux-das/src/catalog.rs), 22:44:14–22:44:15 | 31.48 ms initial registration. Mean of five refreshes 29.41 ms. SQLite in-memory size 1,875,968 bytes. Peak process RSS 18,071,552 bytes. Excludes HTTP, header decoding and leaf history. |
| [16,384 synthetic leaves](../../crates/lux-das/src/scale.rs), 22:44:15–22:44:20 | 4.56 s to build. 138.82 ms to assemble and verify 1,024 paths. Database 16,900,096 bytes. Peak process RSS 6,225,920 bytes. Excludes RPC and uses compact synthetic metadata. |

## X research log

December 19, 2026. Sweep `20261219T222339Z_sweep_custom_572415` returned 16 results. The cited Jetstreamer release showed 425 likes and the archive operator post showed 103 likes and 85 bookmarks. Engagement was not technical evidence. Several unrelated trading posts were discarded. No search relaxation, authentication or throttling warnings.

```text
sweep --q 'top:("Solana" OR "SVM") ("filtered backfill" OR "program history" OR "Solana Parquet" OR "Jetstreamer") (archive OR replay OR history OR backfill) -filter:retweets' --q 'top:("Bubblegum" OR "cNFT") ("DAS" OR "compressed NFTs") ("snapshot" OR "backfill" OR "indexer") -filter:retweets' --q 'top:("Old Faithful" OR "Solana") ("program filter" OR "program index" OR "transaction history") ("github" OR "backfill" OR "parquet") -filter:retweets' --limit 16 --max-per-author 2 --attachments urls --expand-truncated 2
```
