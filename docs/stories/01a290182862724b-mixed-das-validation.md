---
date: 2026-12-19
type: story
status: validated
related_specs:
  - ../specs/01a2901828627fab-mixed-das.md
evidence_links:
  - ../../crates/lux-das/tests/mixed.rs
  - ../../crates/lux-das/tests/legacy.rs
  - ../../crates/lux-das/bench.py
---

# How little tree data can a DAS reader use?

Lux can check a live compressed asset using its leaf, a full sibling path and **192 bytes of finalized account data per distinct tree**. That is the tree account read budget. A separate service still indexes leaves, supplies siblings and discovers candidates. A caller with an asset and proof can bypass that service and use `verifyAssetProof` directly. Both paths trust the selected Solana state RPC.

## Research and what changed

| Source | Decision |
| --- | --- |
| [@espicodes, May 10, 2024](https://x.com/espicodes/status/1788854485005074463) and [@metaplex, May 29, 2025](https://x.com/metaplex/status/1928168230880956554) | A reported 330 GB of proofs across 40,000 trees motivated a reader without a proof store. This is an operator anecdote, separate from Lux measurements. The V2 launch prompted separate V1 and V2 test vectors. |
| [Compact Merkle Multiproofs, February 2020](https://arxiv.org/abs/2002.07648) and [Analysis of Indexing Structures for Immutable Data, March 2020](https://arxiv.org/abs/2003.02090) | Share common evidence across a batch. Keep ordinary DAS paths for interoperability and coalesce the finalized root reads. The implementation uses no custom multiproof encoding. Active roots move, so a previously valid cached root cannot establish current ownership. Neither paper measures Solana. |
| [DAS contract](https://github.com/metaplex-foundation/digital-asset-standard-api), [SPL account compression](https://github.com/solana-program/account-compression), [MPL compression](https://github.com/metaplex-foundation/mpl-account-compression) and [Bubblegum hashing](https://www.metaplex.com/docs/smart-contracts/bubblegum-v2/hashed-nft-data) | Derive the asset PDA, reconstruct the version-specific leaf, fold siblings and bind the result to the active entry in the right program's ring. Two header reads guard against rotation. |
| [Token Metadata](https://www.metaplex.com/docs/smart-contracts/token-metadata/fetch) and [largest token accounts](https://solana.com/docs/rpc/http/gettokenlargestaccounts) | Fetch metadata by address. Verify the holder's account bytes with the mint and metadata in one finalized bank. Indexer addresses are hints. |

Source provenance matters. The Rust decoders and verification logic were written independently using public protocol documentation, format references and RPC data. Researchers consulted upstream implementation references, so this was **not a formal clean-room process**. No external DAS server, Metaplex program or AGPL indexer code was vendored. The two added direct dependencies resolve to [solana-address 2.9.0](https://crates.io/crates/solana-address/2.9.0) (Apache-2.0) and [sha3 0.10.9](https://crates.io/crates/sha3/0.10.9) (MIT or Apache-2.0). The locked Linux runtime tree showed no GPL or AGPL license declarations. Recheck with `cargo tree --locked -p lux-das --target x86_64-unknown-linux-musl --edges normal --prefix none --format '{p} | {l}'`. This check covers declared crate licenses, not redistribution rights for artwork, off-chain content or third-party API data.

## Reproduce the checks

Run `cargo test --locked -p lux-das`. [Fixtures](../../crates/lux-das/tests/fixtures) are reduced public mainnet RPC responses collected on December 19, 2026. They contain account bytes and witness fields, no downloaded media.

- `bubblegum.json` includes a [sample V1 ID](https://www.quicknode.com/docs/solana/getAssetProof), a delegated V1 leaf and a V2 leaf. Read headers at slot 483543781 and root slices at 483544021. The three account sizes reported by `getMultipleAccounts` sum to 1,418,472 bytes. The paired header and active root reads total 576 bytes, a **99.96% reduction in raw tree account bytes** relative to fetching those accounts whole. This arithmetic excludes the assets, sibling paths, base64 expansion, RPC envelopes and transport. Multiple network round trips can cost more time than a single full read.
- `shared.json` pins two different leaves in one tree at slot 483547087. The test checks one 80-byte header, one 32-byte root at offset 16,672 and one 80-byte confirmation for both paths. A corrupted sibling rejects the entire batch. Other tests change owner, flags, hashes, indices, authority, compression program, root and sequence.
- `metadata.json` includes the Mad Lads #1 mint, metadata and holder. Negative cases alter program, embedded mint, supply and balance. A delayed synthetic 35-mint batch checks chunk boundaries, input order and at most four in-flight balance discoveries per request. Native reads also work without a DAS endpoint when the RPC accepts the holder lookup.
- A live Tensorian collection query initially returned zero accepted records. The witness reported a standard even though the original optional field was absent. V1 now accepts either serialization only when the verified collection and metadata reproduce the committed data hash. Live Tensorian, Chiquita and Mad Lads page checks passed. Unreconstructable V1 groups stay out of collection results.

## Release measurement

Build `docker build --platform linux/amd64 -f Dockerfile.das -t lux-das .` and follow the [service setup](../../README.md#lightweight-das-service). For this provider-backed benchmark leave `LUX_DAS_TREES` and `LUX_DAS_INDEX_DB` unset. Set `LUX_DAS_WITNESS_RPC` and `LUX_DAS_RPC` to the same DAS-capable public mainnet endpoint. Run `python3 crates/lux-das/bench.py` from the host against the container, then read `VmRSS` and `VmHWM` from `/proc/1/status` inside it. Inspect the executable with `wc -c /usr/local/bin/lux-das`. The client checks IDs, interfaces, groups and the supplied proof and rejects an altered owner. It measures round trips including remote RPC time. Byte counts cover the HTTP response body received by the client.

Measured December 19, 2026, 21:16:54–21:18:57 UTC, on Linux x86-64 with one CPU and 64 MiB assigned to the read-only container. Three sequential rounds, 61 seconds between rounds, verified slots 483548546, 483548836 and 483549122. The Rust 1.94 Alpine release executable measured 5,428,448 bytes, compared with 5,219,552 bytes for the earlier Core release on the same host. The warmed process began at 5,020 KiB RSS, ended at 5,200 KiB and reached **5,236 KiB (5.11 MiB)** high-water RSS. No collection cache keys were present in this run.

| Operation | Calls | Median ms | Max ms | Median response bytes |
| --- | ---: | ---: | ---: | ---: |
| Five IDs spanning two V1 leaves, V2, pNFT and Core | 3 | 197.3 | 202.2 | 4,437 |
| Single programmable Token Metadata NFT | 3 | 54.3 | 62.2 | 1,020 |
| Single V2 proof | 3 | 112.1 | 127.3 | 981 |
| Two V1 proofs sharing one tree | 3 | 108.6 | 112.8 | 1,833 |
| Caller-supplied V2 proof with state check | 3 | 25.3 | 26.0 | 244 |
| Forged owner, rejected locally | 1 | 0.7 | 0.7 | 89 |

**Rate limits mattered.** Earlier runs stopped on public RPC throttling, including the second round with no delay, a ten-second pause and a separate first request on the final image. Those aborted runs are excluded from the successful table. A direct largest-account query also encountered throttling during development. A separate witness can help locate candidate holders, while the balance still comes from finalized reads. Back off on 429 and use a suitably provisioned source for sustained traffic. These small samples establish working paths and observed memory only. They do not measure throughput, worst-case memory, provider completeness or the resources of the remote index.

## Research log

X search on December 19, 2026 returned 11 results. The cited @espicodes post had 19 likes and 1 bookmark. The @metaplex post had 274 likes and 77 bookmarks. These counters describe the sample and carry no technical weight. No query relaxation, sign-in or X throttling warnings. Saved runs `20261219T205732Z_sweep_custom_aff3c5` and `20261219T205806Z_thread_1788854485005074463_dc16bf`.

```text
sweep --q 'top:("getAssetProof" OR "compressed NFTs") (Bubblegum OR Solana) (DAS OR indexer OR proofs) -filter:retweets' --q 'top:("Bubblegum V2" OR "Bubblegum v1") (proof OR canopy OR compressed OR DAS) from:metaplex -filter:retweets' --q 'top:("token metadata" OR "getAssetProof") Solana (PDA OR lite OR indexer) url:github.com -filter:retweets' --limit 14 --max-per-author 2 --attachments urls --expand-truncated 2
thread https://x.com/espicodes/status/1788854485005074463
```
