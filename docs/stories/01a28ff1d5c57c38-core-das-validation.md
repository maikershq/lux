---
date: 2026-12-19
type: story
status: validated
related_specs:
  - ../specs/01a28ff1d5c573b0-core-das.md
evidence_links:
  - ../../crates/lux-das/tests/service.rs
  - ../../crates/lux-das/src/core.rs
---

# How much state does a Core asset reader need?

A collection page can discover addresses once and read just the accounts it displays. For two mainnet collections the service retained 65,184 bytes of address payload. The serving process peaked at 5.25 MiB resident in the short test below. Solana RPC still performs the filtered scan. Savings depend on collection size, repetition and the upstream's ability to serve that scan.

## Evidence and design choices

| Source | What transfers to this service |
| --- | --- |
| [@brianlong, June 8, 2025](https://x.com/brianlong/status/1931750057629667448) and [Triton's implementation](https://github.com/rpcpool/digital-asset-rpc-infrastructure) | Yellowstone can feed an independent index without a dedicated validator. A useful next step for sustained ingestion, with stream costs and replay obligations. |
| [@WilfredAlmeida_, February 5, 2024](https://x.com/WilfredAlmeida_/status/1754390150367580169) and [LightDAS](https://github.com/WilfredAlmeida/LightDAS) | Selective tree indexing reduces cNFT scope. Its repository describes a tree backfill and listener with DAS database components. A filtered Core account read cannot replace that history. |
| [Metaplex Aura](https://github.com/metaplex-foundation/aura) and [Bubblegum proof fields](https://www.metaplex.com/docs/smart-contracts/bubblegum-v2/faq) | Proofs require leaf and tree data. Route compressed assets to a dedicated index. Do not synthesize proofs or infer missing holdings from Core results. |
| [Core AssetV1](https://github.com/metaplex-foundation/mpl-core/blob/c85a8f2749db92dba69111b79916df1cf523fded/programs/mpl-core/src/state/asset.rs), [authority enum](https://github.com/metaplex-foundation/mpl-core/blob/c85a8f2749db92dba69111b79916df1cf523fded/programs/mpl-core/src/state/update_authority.rs), [CollectionV1](https://github.com/metaplex-foundation/mpl-core/blob/c85a8f2749db92dba69111b79916df1cf523fded/programs/mpl-core/src/state/collection.rs) | Match asset tag 1 at offset 0, optional owner at 1, collection authority tag 2 at 33 and collection key at 34. Matching the address alone also admits ordinary update authorities. Compare collection-only totals with current size, which can differ from lifetime mints. |
| [LSI, May 2022](https://arxiv.org/abs/2205.05769) and [PGM-index, October 2019](https://arxiv.org/abs/1910.06169) | LSI separates a permutation from unsorted records. PGM narrows search in sorted keys. Here discovery already selects a single result set and paging indexes directly by position. A sorted array of exact keys needs neither a learned rank model nor fingerprints. Revisit compact secondary indexes if serving large persistent snapshots with multiple sort orders. Neither paper measures Solana. |

## Mainnet comparison

On December 19, 2026, an Apple M4 Max client made sequential finalized JSON-RPC requests to Solana's public mainnet endpoint. Each row represents one 20-item first page. Byte counts are the uncompressed HTTP response bodies with identity encoding, excluding headers, request bytes and downstream API output. A full filtered account scan is the baseline. This comparison does not measure a hosted DAS provider, on-wire gzip savings or validator memory.

| Collection | IDs | Full scan | IDs only | Page + collection | First page reduction | Slots, full / IDs / page |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Maikers | 1,984 | 1,011,196 B | 450,584 B | 9,433 B | 54.51% | 483533196 / 483533197 / 483533200 |
| Cruzaders | 53 | 22,785 B | 12,185 B | 7,817 B | 12.21% | 483533202 / 483533202 / 483533205 |

To repeat the comparison, use collection keys `mA1K3VFobNqs8xw16CCyU5S1mqEfDdJByjMLvczxVch` and `Cnjr7iTZB2FfyDrB9VxnbSN7RWtyVaQnHzNXwiYnsZGK`.

1. Run [getProgramAccounts](https://solana.com/docs/rpc/http/getprogramaccounts) for the Core program with the three collection filters above, base64, finalized and withContext. Repeat with a zero-length data slice at offset zero. Compare all sorted IDs and each full account's discriminator and collection bytes.
2. Sort by raw public key bytes. Fetch the first 20 keys plus the collection with [getMultipleAccounts](https://solana.com/docs/rpc/http/getmultipleaccounts), a 2,048-byte prefix and the discovery slot as minContextSlot. Compare each returned prefix with the full scan. Compare the service page IDs, owners and total against that same scan. Both collections matched on every check.
3. Compute the reduction as `1 - (ID response bytes + page response bytes) / full response bytes`. A cached collection omits discovery. Reading a whole small collection or every page can cost more than one full scan.

## Linux release smoke test

On December 19, 2026 at 20:25 UTC, a fresh Linux x86-64 container built with [Dockerfile.das](../../Dockerfile.das) ran with one CPU and a 64 MiB memory limit. The release executable measured 5,219,552 bytes with `wc -c`. With a local HTTP client and live mainnet upstream, the first two 20-item pages took 98.9 and 11.0 ms for Maikers, 28.4 and 11.0 ms for Cruzaders. Discovery slot was 483534287 for both. The pages had no overlap. The same run checked a two-collection batch, one direct read, an owner search with and without collection, and rejection of proof and unfiltered requests.

Linux `/proc/1/status` reported 3,196 KiB resident before reads, 4,952 KiB afterward and 5,376 KiB high-water. The key cache held 2,037 × 32 bytes. Neither the payload count nor this short run establishes a worst-case memory bound. Test larger result sets and concurrency against the intended RPC provider before sizing a deployment.

## Failures that changed the design

- A transfer outside page one left the cached owner total unchanged. The regression test reproduced the stale count. Owner-filtered queries now rediscover every time. Collection-only queries reuse keys briefly and verify membership and the collection counter. Equal-size changes outside the page can remain invisible until expiry.
- One live intersection read failed transiently and later succeeded. The original cause was unconfirmed. A mock reproduced a lagging replica's [minimum context slot error](https://github.com/anza-xyz/agave/blob/master/CHANGELOG.md). The reader retries that error once without lowering the floor. All other RPC failures surface immediately.
- Golden account prefixes from finalized slot 483533694 complement synthetic cases. Tests reject every truncation of both base records. The service trusts its configured RPC, reads no metadata URLs and provides no account inclusion proofs.

## X search record

Two custom Top sweeps used a maximum of two results per author, URL-only attachments and no threshold relaxation. The first returned 14 results, the second 10. The full Triton post was checked separately. No authentication or throttle notice appeared. Engagement at capture was 103 likes and 6 bookmarks for Brian Long, 131 likes and 35 bookmarks for Wilfred Almeida. Source code and live RPC checks carry the technical claims.

- `20261219T201103Z_sweep_custom_41f7aa`
  - `("DAS API" OR "Digital Asset Standard") (Solana OR Metaplex) (indexer OR open-source OR self-hosted) -filter:retweets`
  - `(Solana OR Metaplex) ("Aura" OR "Bubblegum") indexer (RAM OR storage OR lightweight OR github) -filter:retweets`
  - `Solana (Geyser OR Yellowstone) (filtering OR bandwidth OR indexer) url:github.com -filter:retweets`
- `20261219T201151Z_thread_1931750057629667448_168c60` expanded [the Triton post](https://x.com/brianlong/status/1931750057629667448).
- `20261219T202144Z_sweep_custom_b29291`
  - `"LightDAS" (Solana OR Metaplex OR cNFT OR DAS) -filter:retweets`
  - `"getProgramAccounts" ("dataSlice" OR "memcmp") Solana -filter:retweets`
  - `"DAS API" "Yellowstone" -filter:retweets`
