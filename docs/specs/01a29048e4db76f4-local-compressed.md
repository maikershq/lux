---
date: 2026-12-19
type: spec
status: active
---

# Local compressed discovery and proofs

Build a current-state index for operator-selected Bubblegum V1 and V2 trees using only standard finalized Solana RPC. Discover live assets by owner and authenticated collection and generate full DAS paths locally by ID. Allow multiple trees and persistent restart on a small read-only application container with a writable data volume. No vendor data, validator, stored proof lists or raw transaction archive required.

## Acceptance

- Parse public mainnet transaction fixtures including nested instructions and loaded addresses. Validate event provenance, tree, index, leaf, owner, delegate and sequence. A removed leaf must disappear. Never publish partial replay as complete.
- Save bounded progress atomically. Incorporate newer changes and ignore older overwrites, handle same-slot order, duplicate events and missing history. Validate the rebuilt root against the finalized active root before serving. Fail closed on state movement, archive gaps and bad proofs.
- Support getAsset, getAssetBatch, both proof methods, owner, collection and combined filtered discovery. State coverage explicitly. Never ask a DAS endpoint for local compressed discovery or proofs. Preserve existing Core, Token Metadata and submitted proof behavior.
- Test against a server that rejects every DAS upstream method, verify real proofs, negatives and restart. Measure replay cost, persistent state and query footprint on a constrained build. Document prerequisites, trust, deployment and rollback.

## Routes and coverage

For [chain-wide discovery](01a2906da9e97fb5-chain-discovery.md), follow the [quick start](../../README.md#lightweight-das-service). For selected trees, unset `LUX_DAS_FULL_CHAIN` and supply one to sixteen distinct public tree addresses plus a writable index path.

```bash
unset LUX_DAS_FULL_CHAIN LUX_DAS_MAX_MIB
export LUX_DAS_RPC=https://api.mainnet-beta.solana.com
export LUX_DAS_TREES=FTG83dDUReFMssg3YJXzgg76Ei48HuQHRst2exqUD2na,29rBUjHBUcE5kFAs4Bn6tA6E6K3fpFoihNGqXdTveBfS
export LUX_DAS_INDEX_DB=./assets.db
cargo run --locked --release -p lux-das
```

In Docker pass `-e LUX_DAS_TREES` in place of `-e LUX_DAS_FULL_CHAIN`. A tree address identifies a compression account. A collection can span trees and a tree can contain multiple collections. Use the original mint records or operator inventory to enumerate the trees. The public examples exercise four real histories, not a network-wide index.

| Configuration | Root JSON-RPC endpoint | Other routes |
| --- | --- | --- |
| Standard RPC alone | Core, legacy mint reads and caller-supplied proofs | No compressed discovery |
| Standard RPC plus trees and SQLite | Local compressed reads and proofs alongside native reads | No DAS calls |
| Same settings plus `LUX_DAS_WITNESS_RPC` | Same local behavior, no fallback on misses | `POST /compat` and `GET /compat/health` use the [provider-backed contract](01a2901828627fab-mixed-das.md) |
| Witness configured without trees | Original provider-backed contract | Unchanged |

Enabling local mode changes coverage. Move clients that require previously hosted mixed lists to the compatibility route **before relying on local mode**. Do not silently substitute tracked holdings for all holdings. Without an external endpoint, the local reader can discover any supported leaf on the configured trees once history is complete. Its only network dependency is a trusted standard RPC with account and transaction history.

- `getAsset` and `getAssetBatch` also read Core and Token Metadata through standard RPC. Batches preserve input order, duplicates and nulls. A lookup outside coverage can return `-32004` or null. It says nothing about global existence.
- `getAssetProof` and `getAssetProofBatch` build full paths from local sibling nodes. A request can cover up to 16 distinct compressed assets. `verifyAssetProof` continues to accept a supplied asset and path.
- For `getAssetsByOwner`, `getAssetsByGroup` and `searchAssets`, set `"scope":"compressed"`. Search also accepts `"compressed":true` without a scope. Supply an owner, a collection or both. Default lists remain Core. `"scope":"all"` is reserved for provider-backed mixed discovery.
- Pages start at 1. Limit defaults to 10 and cannot exceed 16. Results include `trees`, `indexSlot`, `discovery:"local"` and the total matching indexed rows in base58 ID order. Any missing tree blocks local lists. Individual positive lookups need only the affected tree. Absence of group data can mean the original metadata could not be reconstructed.

## Storage and replay

![Replay and publication checks](diagrams/01a29048e4db76f4/local.svg)

Use this flow to diagnose slow starts and stale paths. The [replicator](../../crates/lux-das/src/local.rs) polls tree sequences at finalized commitment. It calls [getSignaturesForAddress](https://solana.com/docs/rpc/http/getsignaturesforaddress) for at most 32 entries per pass, then [getTransaction](https://solana.com/docs/rpc/http/gettransaction) for successful transactions. It supports legacy and v0 transactions with recorded inner instructions. Configure `LUX_DAS_HISTORY_DELAY_MS` (default 1200) and `LUX_DAS_SYNC_SECS` (default 60) for the upstream. On throttling the worker retains progress and retries on a subsequent pass.

1. The [event parser](../../crates/lux-das/src/events.rs) resolves compiled account indices including address lookup tables. It matches Bubblegum, compression and Noop invocations, validates the changelog index and leaf commitment, and checks the asset PDA. Historical transactions may lack stack heights. Trust in historical RPC data remains necessary.
2. The [store](../../crates/lux-das/src/store.rs) processes newest first. Each transaction atomically saves the pagination cursor, distinct pending sequence numbers, latest leaf per position and nodes changed along its path. Newer writes win regardless of signature order. Empty writes leave sequence markers so older mints cannot revive removed assets. A later transfer can inherit display data when its data hash matches. Names and URIs are hints. Only authenticated collection keys enter the group index. Unsupported updates or missing mint arguments can leave fields absent.
3. Derive default hashes for untouched subtrees in memory. Persist one copy per non-default node, independent of how many paths share it. No full paths or raw transactions are stored. Storage grows with touched positions and outstanding replay. Use a single writer per file. Monitor free space and keep the directory writable for SQLite journals. A fixed page-cache target bounds only the database cache.
4. Publish after all expected sequence numbers arrive and the locally calculated root matches the [active finalized root](../../crates/lux-das/src/proof.rs). Recheck roots on requests, including all tracked roots for empty list pages. The RPC supplies finality. Local replay verifies inclusion relative to that state. It cannot prove the RPC is honest or a collection is globally complete.

## Operations

`GET /health` reports process liveness, local ready count, errors, published assets, per-tree sequence and pending changes. Check readiness separately. Public endpoints may lack old transaction bodies, logs or version support. Missing history yields `-32008`, storage problems `-32009`, and stale or invalid proofs `-32006`. A tree that changes faster than its replay rate can stay unavailable. Use archival RPC for gaps. There is no implicit provider fallback.

Persist the database directory across image changes. After restart Lux verifies existing roots before reuse. A changed root at an unchanged finalized sequence invalidates just that tree's derived checkpoint and triggers a rebuild. A moving tip keeps progress. Stop the writer before moving or backing up the file. To roll back, restore the previous image and configuration together and retain the data volume. [Replay tests](../../crates/lux-das/tests/replay.rs) and [measurements](../stories/01a290491b6170ad-local-compressed-validation.md) cover the expected behavior.
