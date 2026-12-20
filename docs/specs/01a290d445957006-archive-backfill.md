---
date: 2026-12-20
type: spec
status: active
---

# Streaming Bubblegum archive backfill

Build a separate resumable archive worker for the [compact index](01a290b8bb247729-compact-backfill.md). Adapt Jetstreamer's licensed slot-range, CAR and frame readers to the bounded subset required for Bubblegum. Retain the serving binary's dependencies. Archive input never authorizes publication.

## Acceptance

- Stream byte ranges from Old Faithful over HTTPS. Verify range, length, node digest, transaction slot and terminal block. Reject truncation and malformed frames. Never cache an epoch CAR. Record skipped slots separately from decoded blocks.
- Select successful Bubblegum calls including CPI and loaded-address cases. Retain original instruction bytes and ordering. Use the existing change decoder, sequence deduplication and verified publication path. Compare replay against public mainnet fixtures. Fail on missing evidence rather than advancing past an unresolved range.
- Checkpoint complete ranges only after ingestion succeeds. Restart without skipping gaps or double counting. Keep bounded memory, request pacing, small batches, one exclusive writer and a configurable file limit. Yield promptly to a local stop request.
- Deploy separately from the reader. Enforce a total disk budget, keep space for recovery, run only with spare host capacity and pause on pressure or missing telemetry. Never change any unrelated service or data.
- Report actual archive bytes, slots, matching transactions, changes, wall time, memory, constraints and remaining coverage. Verify recovery after interruption and avoid projecting end-to-end throughput from synthetic SQLite measurements.

## Selective replay

Avoid downloading every CAR. Keep the existing raw cursor independent. A second cursor starts at the completed raw boundary and records candidate coverage only. Either selector can resume there. Only live root and sequence verification can authorize serving. A stale, incomplete or filtered upstream can omit events even when transport succeeds.

- For ordinary finalized RPC, anchor a bounded interval with a block signature above it. Walk Bubblegum signatures backward across its lower edge. Require successful candidates to have a real slot range. Read those slots with the existing Jetstreamer subset. Fail closed on a missing lower boundary, invalid order or broken pagination.
- For an authorized program index, request finalized Bubblegum invocations, their descendants, transaction result and signatures. Keep instruction path order, real accounts and original data. Advance only through complete ordered block records. Reject malformed or oversized responses. Never silently switch to a chain scan.
- Keep one writer, the existing memory and disk limits and revocable permit. Benchmark against the same slots with both V1 and V2. Check missing boundaries, interrupted import, retry, stale permits, empty windows, dense traffic and partial coverage. Use measured changes per second and active duty fraction to assess a multiweek target.

## Run

Build the optional writer separately. Give it its own SQLite file. The process holds an exclusive lock, so never point it at a running reader's database.

```bash
cargo build --locked --release -p lux-das --features archive --bin lux-backfill
export LUX_DAS_RPC=https://api.mainnet-beta.solana.com
target/release/lux-backfill --index-db ./archive.db --max-mib 256 \
  --from 456616104 --until 456616105
```

This example imports one block. The range is half open. Repeat with the **same** `--from` and a later `--until` to extend it. For the historical workload in the [benchmark](../stories/01a290d445957023-archive-benchmarks.md), start with a **new** file and use the following command.

```bash
target/release/lux-backfill --index-db ./history.db --max-mib "$MAIN_FILE_MIB" \
  --from 182722276 --sparse-prefix --seconds 900 --kib-per-sec 4096
```

Set `MAIN_FILE_MIB` to your file budget in MiB. Leave additional space for the journal and backups. Without `--until` the run targets the earlier of two finalized census slots, exclusive. Some recent epochs may be unavailable. Retry later using the same index. The writer does not contact a DAS provider.

### Skip unrelated history

Keep the same database, origin, prefix and budget. Add **one** option to the command above.

- `--select-slots` uses standard finalized [signature history](https://solana.com/docs/rpc/http/getsignaturesforaddress) and Old Faithful. No new endpoint. Read up to 4,096 positions per window. Anchor with the first signature of a produced block at or above the exclusive end. Try up to 16 produced blocks when an epoch starts with an empty block. Only an explicit empty signature array permits moving to the next anchor. Never move the start of the requested interval. The [selector](../../crates/lux-das/src/archive/signatures.rs) follows up to six 1,000-row pages backward, including every page that splits a slot. If they do not cross below the start, shrink the window and re-anchor. An exhausted or malformed page stops the worker. Fetch complete CAR blocks only at successful candidate slots. A dense window may still need every block.
- `--program-stream "$ENDPOINT"` uses a compatible [Solana finalized stream](https://docs.sqd.dev/en/portal/solana/api) instead of reading CAR bodies. Prefer the `LUX_DAS_PROGRAM_STREAM` environment variable for a private URL. Supply a trusted HTTPS endpoint ending in `/finalized-stream` without credentials in the authority, query parameters, redirects or fragments. Check production rights and allowance before enabling. No endpoint is bundled.

The [program query](../../crates/lux-das/src/bin/lux-backfill/stream.rs) requests every produced block header over up to 1,024 slots and only Bubblegum instructions with descendants and parent transaction fields. Check parent slot and hash links, including across saved checkpoints. [Reconstruct each invocation](../../crates/lux-das/src/bin/lux-backfill/project.rs) at its relative call depth. Preserve account order, instruction data and signatures. Drain complete lines in bounded groups. Reject empty, truncated, oversized or unlinked results. Resume one slot after the last accepted block, even if the request asked for more. If a custom end leaves only skipped slots, extend it through the next produced block.

A header chain can reveal dropped blocks. It cannot prove the source included every instruction. Keep raw replay available for diagnosis, and check finalized roots and sequence coverage before promotion. On overload, back off and retry the same command. No automatic fallback to a paid feed or full scan. See [measurements and remaining limits](../stories/01a290d445957023-archive-benchmarks.md#selective-replay).

## How to read the checkpoints

Use this diagram to distinguish earlier trees reconstructed from targeted slots from a contiguous forward scan and selective replay. [Diagram source](diagrams/01a290d445957006/archive.puml).

![Targeted blocks and continuous streaming converge on one verified import path](diagrams/01a290d445957006/archive.svg)

1. Read the current [catalog](../../crates/lux-das/src/catalog.rs). With `--sparse-prefix`, identify active trees created before the origin. Use finalized signature history as a list of candidate slots. Bound the optimization to 16 earlier trees with fewer than 1,000 returned signatures each. Read those slots directly. [Require every earlier sequence and verify every earlier root](../../crates/lux-das/src/archive/prefix.rs) before entering the main range. Incomplete evidence blocks this optimization. Use an earlier origin in a fresh file if the bound is exceeded. Without this flag, no earlier coverage is inferred.
2. Resolve a window of 12-byte slot records. A zero length is the mirror's skipped-slot signal. Combine contiguous byte ranges up to 8 MiB, allowing a single block up to 32 MiB. Require exact HTTP 206 responses. Check each node digest, frame links, transaction and entry references, slot and block boundary. This checks internal consistency. Finality and the archive inventory still require trusted sources.
3. [Project successful Bubblegum invocations](../../crates/lux-das/src/bin/lux-backfill/transaction.rs), including lookup-table accounts and inner instructions. Decode bounded metadata, preserve original instruction bytes and feed matching transactions to the same [importer](../../crates/lux-das/src/import.rs) used for JSON Lines. Raw blocks and intermediate JSON stay in memory. The database preserves the DAS projection, not a byte-for-byte archive of all Solana transactions.
4. Save the [next slot](../../crates/lux-das/src/archive.rs) after all contributing writes succeed. An interruption can leave staged changes ahead of the checkpoint. Replaying a range deduplicates those sequences. There is no automatic skip on an unavailable index, truncated block, malformed candidate or failed write.
5. For selective replay, both input options share `selected.next`, initially at the raw boundary. `selected.blocks` counts downloaded candidate blocks or streamed headers. `selected.bytes` counts CAR or stream payload. The raw `next` stays independent. Switching to raw replay can therefore re-read a selected interval safely.
6. The writer prints JSON progress. `seedBlocks` and `seedBytes` describe targeted reads. `prefixVerifiedTrees` is the number checked when the prefix completed. `next` is the first unscanned contiguous slot. `blocks`, `bytes`, `transactions` and `events` cover that forward scan. `staged` counts newly inserted sequences including seed work. `runTransactionsScanned` resets on restart. The staged count can include other trees in the same blocks. It does not measure live proof coverage.

## Recovery and serving

`--permit PATH` requires a supervisor to refresh a local file within 15 seconds. Deletion or expiry stops the next guarded operation. The writer checks it before each archive request, while reading, before decoding blocks and before staging. In-flight RPC calls and SQLite transactions can take time to finish. `--seconds` ends at a batch boundary. The network setting paces downloaded body bytes, with short bursts possible.

Stop the writer, keep its directory intact and snapshot a closed file before changing roles. Start [Lux DAS in full-chain mode](01a2906da9e97fb5-chain-discovery.md#run) on a separate copy to validate current roots and fill gaps. This release has no automatic cutover. The serving API reports partial coverage until every eligible tree verifies. Closed trees, missing historical instruction data and protocols outside the supported Bubblegum schemas remain limitations.

## Provenance

The [reader](../../crates/lux-das/src/bin/lux-backfill/jetstreamer.rs) adapts the slot range lookup, CAR reader and continuation traversal from [Jetstreamer firehose 0.8.1](https://github.com/anza-xyz/jetstreamer/tree/ce2f3678d78ce4a430f63621301b78d914d76a8a/jetstreamer-firehose/src) under its [MIT license](../../crates/lux-das/src/bin/lux-backfill/LICENSE-JETSTREAMER). The full plugin runner and validator stack are excluded. [Old Faithful](https://github.com/rpcpool/yellowstone-faithful) supplies archive data. The worker uses the existing Lux transaction codec and the [Agave metadata schema](https://github.com/anza-xyz/agave/blob/master/storage-proto/proto/confirmed_block.proto). The optional feature adds direct access to SHA-256 and Zstandard versions already in the workspace lockfile.
