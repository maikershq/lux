---
date: 2026-12-19
type: spec
status: active
---

# Compact historical backfill

Reduce the cost of completing the [chain-wide index](01a2906da9e97fb5-chain-discovery.md). Keep single-node operation, one SQLite database and the existing dependencies. Preserve all prior checkpoints and observable proof, list and metadata behavior. A backfill is complete only after every eligible tree has been reconstructed and checked against finalized on-chain state. Do not equate scanned addresses with indexed assets.

## Acceptance

- Reduce leaf storage by encoding the existing V1 and V2 projection in binary. Preserve metadata, verified groups, delegate, flags, burns and transfer semantics. Read existing JSON rows and mixed-version databases. Corruption must fail closed.
- Persist only selected upper Merkle levels. Reconstruct the lower levels from bounded groups of leaf commitments on demand. Coalesce affected parents within an import or replay batch before writing. Verify roots and proof bytes across group boundaries, sparse updates, burns, rollback and restart.
- Batch historical transaction reads on capable RPCs. Bound response size and request count. Reject mismatched or duplicate IDs and invalid signatures. Match out-of-order results to their requests. Retain safe single-request operation on incompatible endpoints. Respect throttling.
- Keep publication gated on sequence coverage and active roots. Preserve the existing disk budget and no-DAS guarantee. Report evidence for mainnet size, actual live progress, remaining blockers, benchmark resource use and recovery.
- Compare identical workloads against the previous release, deploy with a restorable copy of prior state, and verify live owner discovery and proofs.

## Replay and recovery

![From history to checked local proofs](diagrams/01a290b8bb247729/backfill.svg)

[Diagram source](diagrams/01a290b8bb247729/backfill.puml) · [Measured storage and throughput](../stories/01a290b8bb247154-compact-backfill-validation.md)

1. Reuse a tree header from the last successful census on its first turn. Page finalized signatures newest first. Set `LUX_DAS_HISTORY_BATCH` or `--history-batch` to an integer from 1 to 8. The default is 1. This option applies only to full-chain replay. A batch groups ordinary `getTransaction` calls. RPC quotas may count each call.
2. [Match replies](../../crates/lux-das/src/history.rs) by ID, first transaction signature and slot. Batch responses have a 2 MiB limit. Oversized or unsupported batches switch to single requests until restart. A rate limit pauses work. A failed or malformed response leaves the cursor before the affected batch. A page of failed signatures still advances the cursor.
3. [Commit](../../crates/lux-das/src/store.rs) each batch with its cursor. Merge adjacent sequence numbers into inclusive ranges. Keep the highest sequence for a position even after a burn. Older mints can supply matching metadata without undoing a later transfer. JSON Lines ingestion uses the same range and leaf updates.
4. [Pack](../../crates/lux-das/src/packed.rs) the leaf commitment, hashes, flags and optional fields. Bind the checksum to the tree, position, asset ID, owner and group. It detects accidental corruption. Only leaf reconstruction and comparison with the finalized active root authenticate a proof.
5. [Recompute](../../crates/lux-das/src/tiles.rs) each affected block of up to 16 leaves once per batch. Store the block root and non-default ancestors. A proof reads one block to recover the lower siblings, then walks the stored upper levels. Shared parents are written once. Changing a leaf still costs work proportional to tree depth.

## Operating limits

Use the [archive worker](01a290d445957006-archive-backfill.md) or [bulk import](01a2906da9e97fb5-chain-discovery.md#optional-bulk-replay) for initial history when available. Stream filtered transactions and keep the raw archive outside the serving database. A complete backfill requires replayable instruction data including inner instructions. The inventory, signatures, token balances and textual logs alone cannot populate it. Use both `verifiedChanges / targetChanges` and `ready / trees` when assessing progress. Small trees can finish long before most changes have arrived.

**Before upgrading**, stop the writer and copy the entire index directory. Startup adds a nullable lower bound to the pending table. Existing singletons, JSON assets and upper nodes remain usable. Newly written leaves use the binary format. Fresh databases also use a clustered leaf primary key and partial indexes. Upgrading in place preserves the original indexes and unused lower nodes, so existing files will not shrink automatically. Roll back with the saved directory and matching binary. An older reader cannot open the new format safely.
