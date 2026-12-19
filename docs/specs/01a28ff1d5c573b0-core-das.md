---
date: 2026-12-19
type: spec
status: active
---

# Read Metaplex Core assets across collections

Serve a read-only Digital Asset Standard (DAS) subset on small machines using standard Solana RPC. No local validator, ledger, disk index, collection allowlist, or commercial DAS endpoint is required. A separate binary keeps the existing proxy and transaction routes unchanged.

## Read flow

![Core asset read flow](./diagrams/01a28ff1d5c573b0/read.svg)

Use this flow to diagnose discovery and page reads. For an owner, collection, or intersection, the service sends exact AssetV1 and authority filters to [getProgramAccounts](https://solana.com/docs/rpc/http/getprogramaccounts) and retains only sorted 32-byte IDs and the finalized discovery slot. Single and batch reads skip discovery. [getMultipleAccounts](https://solana.com/docs/rpc/http/getmultipleaccounts) reads bounded prefixes for the requested page, plus the collection account for grouped queries. Refuse mismatched rows and invalidate stale keys. A slot floor permits a newer view. It cannot provide an atomic snapshot.

## Contract and acceptance

- Accept JSON-RPC 2.0 named params for getAsset, getAssetBatch, getAssetsByOwner, getAssetsByGroup and searchAssets. Require at least one exact filter for searches. Reject unknown filters, invalid keys, unsupported methods and unbounded scans before contacting RPC.
- Return the on-chain name, URI, owner and actual collection grouping where present, and both counts for CollectionV1. Leave plugins, inferred transferability, royalties and off-chain content out. Never fetch a URI from account data. Reject unsupported single IDs and collections. Batch nulls preserve input positions. Default owner queries cover uncompressed Core only. See [mixed discovery and proofs](01a2901828627fab-mixed-das.md) for additional formats.
- Page in ascending binary address order. Return total matching IDs, discovery slot and coverage. Cap requests at 100 assets. Bound response bytes, key retention, concurrent work and wait time. Coalesce identical collection discoveries. Discover owner matches on every query because transfers can change an unseen page without changing collection size. Reject missing slots, duplicates, malformed accounts, RPC refusals and stale membership. Preserve upstream throttling.
- Check mock RPC requests, exact authority discriminator, paging, transfers, burn and outage paths. Exercise unrelated collections on mainnet and compare against full-account discovery. Record observed resource use separately from index payload size.
- Deploy as an isolated service reachable only by trusted clients. Verify health, live reads and failure paths before advertising it. Roll back by stopping the service. Existing RPC traffic requires no migration.

## Resource limits and failures

The [reader](../../crates/lux-das/src/source.rs) accepts at most 8 MiB of discovery JSON, 32,768 matches and 512 KiB per hydration response. Each account prefix is capped at 2,048 bytes. Larger base records fail decoding. A group page with 100 items needs a separate account read for the collection. [The index](../../crates/lux-das/src/index.rs) retains up to eight collection entries for 30 seconds and allows one discovery in flight. The HTTP handler accepts up to four concurrent calls, a 16 KiB request body and a 20-second overall deadline. These bounds describe the implementation and do not guarantee provider capacity.

| JSON-RPC code | Meaning |
| --- | --- |
| `-32600`, `-32601`, `-32602` | Invalid request, unsupported method or invalid parameters |
| `-32001`, `-32002` | Upstream unavailable or malformed response |
| `-32003`, `-32004` | Refresh membership or check that the requested ID is a supported Core account |
| `-32005` | Discovery or page response exceeds the local budget |
| `-32016` | Replica remains below the discovery slot |
| `-32429` | HTTP 429 from local concurrency control or upstream throttling |

See [implementation](../../crates/lux-das/src/lib.rs), [contract tests](../../crates/lux-das/tests/service.rs) and [research and measurements](../stories/01a28ff1d5c57c38-core-das-validation.md).
