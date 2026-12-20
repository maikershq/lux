---
date: 2026-12-19
type: spec
status: active
---

# Chain-wide compressed NFT discovery

Discover active Bubblegum V1 and V2 trees on Solana without manual tree lists, a validator or a DAS provider. The service must distinguish discovering trees from having every live leaf. Keep [explicit tree mode](01a29048e4db76f4-local-compressed.md) available.

## Acceptance

- Scan both compression programs at finalized commitment with 80-byte header slices. Validate owner, account type, depth, active ring, size and derived Bubblegum authority. Reject malformed, duplicate or regressing responses. A failed scan cannot replace the last successful catalog.
- Automatically reconcile new, changed and retired trees. Schedule bounded history pages fairly, including busy trees. Persist progress and deduplicate by tree and sequence. One unavailable history must not block other trees.
- Offer an offline streaming import of finalized standard RPC transaction results for bulk backfill. Resolve lookup-table addresses and multi-tree calls. Bound memory, reject malformed input, tolerate replay and verify against live roots before publication. No new runtime libraries or public write route.
- Keep one SQLite file. Bound cache, response bodies and active work. Allow a disk budget. Resume published checkpoints after restart only after confirming current roots. Keep root checks proportional to returned results, with at most 16 distinct trees per request.
- Expose aggregate readiness, target changes, backfill progress, failures, scan slots and missing coverage. Partial lists must identify themselves. A miss cannot establish global absence. Never fall back to external DAS on a local request.
- Verify using recorded mainnet transactions, over 16 trees, stale state, interrupted scans, replay, restarts and a live rollout under one CPU and 64 MiB. Report chain coverage separately from synthetic throughput and test fixtures.

## Run

Follow the [quick start](../../README.md#lightweight-das-service). Set `LUX_DAS_FULL_CHAIN=true` or pass `--full-chain`. Remove `LUX_DAS_TREES`. The two modes are mutually exclusive. `LUX_DAS_RPC` supplies finality, current account data and transaction history. Keep one writer per `LUX_DAS_INDEX_DB`. The full-chain process acquires an exclusive SQLite lock.

| Setting | Default | Effect |
| --- | --- | --- |
| `LUX_DAS_SYNC_SECS` | 60 | Target time between scans of the two programs. A replay turn may delay the next scan. |
| `LUX_DAS_HISTORY_DELAY_MS` | 1200 | Pause before a transaction request and between worker turns. Increase on shared RPCs. |
| `LUX_DAS_HISTORY_BATCH` | 1 | Group 1–8 finalized transactions per request. See [compact backfill and upgrade notes](01a290b8bb247729-compact-backfill.md). |
| `LUX_DAS_MAX_MIB` | Unset | Optional SQLite main-file ceiling. Reserve separate space for rollback journals, temporary files and backups. |
| `LUX_DAS_WITNESS_RPC` | Unset | If deliberately configured, only the separate `/compat` route uses DAS. Local requests never call it. |

## From accounts to verified results

Use this diagram to distinguish a discovered tree, a staged change and a published asset. [Diagram source](diagrams/01a2906da9e97fb5/chain.puml).

![Tree discovery and replay with root checks](diagrams/01a2906da9e97fb5/chain.svg)

1. [Scan](../../crates/lux-das/src/catalog.rs) the SPL and MPL compression programs using two finalized `getProgramAccounts` calls. Request initialized tree headers only. Check the authority against the Bubblegum PDA derived from each tree. Keep the two observation slots separate. Omit unrelated authorities and count zero-sequence trees separately. The catalog covers current initialized trees with positive sequence numbers. Historical closed trees and any off-chain preloaded state without replayable changes are outside this model.
2. Replace the active catalog only after both responses validate. Remove retired trees from the serving set and retain their stored records. Recheck complete checkpoints against live roots and sequences in groups of up to 16. A changed checkpoint goes back through individual verification. A fresh scan hides changed trees until caught up.
3. [Replay](../../crates/lux-das/src/local.rs) up to eight signatures per turn. Give new small trees early results, rotate unfinished pages, and reserve retry capacity for failed trees. The [store](../../crates/lux-das/src/store.rs) saves the signature cursor, sequence numbers and sparse nodes in SQLite. A missing sequence, unsupported event or wrong root blocks publication of that tree. Busy RPCs also pause background work.
4. Ask `getAssetsByOwner`, `getAssetsByGroup` or `searchAssets` for `"scope":"compressed"`. The [existing proof checks](../../crates/lux-das/src/proof.rs) revalidate only the trees represented on the page. A changed root can reject the request until replay catches up. `indexSlot` reports verification time for returned leaves and is null on an empty page. The two catalog slots describe background observation. They do not form an atomic snapshot.

## Coverage and failure handling

Check `GET /health` → `local` or the page's `coverage`. HTTP health indicates liveness. `partial` is true before the first census, during backfill or after a failed scan. `trees` counts eligible trees, `ready` counts verified ones, `assets` counts their live leaves, and `errors` counts trees with outstanding errors. `targetChanges` sums sequence numbers at scan time. `verifiedChanges` can advance beyond that observation. `storedPending` counts uncommitted-to-root sequences retained across the database, including retired trees.

Totals count indexed matches. An empty page never establishes current global absence. A completed census still trusts RPC completeness and finality. Collection queries require authenticated group data, which some historical V1 changes lack. During incomplete coverage an unresolved compressed lookup returns `-32008`. Explicit tree mode retains the stricter whole-list check. Default lists remain Core.

If `scanFailed` persists, check RPC support, lag and response sizes. Each program response is capped at 8 MiB. If `storagePaused` is true, stop the process, check the volume, allow more space or raise the limit and restart. Keep the directory intact. To roll back, restore the previous binary and configuration together with its original index. Never copy a database mid-write.

## Optional bulk replay

Stop the service first. Feed a trusted offline export with one finalized `getTransaction` JSON result per line, either raw or in a success envelope. A full transaction from `getBlock` also works with its block slot added at top level. Use `encoding: json`, include transaction signatures, original instruction data, account keys, loaded addresses and inner instructions. The importer accepts a file or stdin. It still fetches the two live program inventories.

```bash
export LUX_DAS_RPC=https://api.mainnet-beta.solana.com
export LUX_DAS_FULL_CHAIN=true LUX_DAS_INDEX_DB=./chain.db
cargo build --locked --release -p lux-das
target/release/lux-das --import-jsonl changes.jsonl
target/release/lux-das
```

[Import](../../crates/lux-das/src/import.rs) reads at most 256 KiB per line, commits up to 128 changes or 512 KiB of contributing source rows per batch and skips failed transactions. Unknown trees are skipped. Invalid rows abort the current batch. Replaying a file is safe because insertions deduplicate by tree and sequence. The service fills gaps using RPC, then checks roots before publishing. The importer consumes decoded transactions. The optional [archive worker](01a290d445957006-archive-backfill.md) decodes and filters Old Faithful CAR ranges directly.

See [live measurements](../stories/01a2906da9e9752f-chain-discovery-validation.md), [integration tests](../../crates/lux-das/tests/chain.rs) and [operating decisions](../decisions.md).
