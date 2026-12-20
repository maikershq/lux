---
date: 2026-12-19
type: index
status: active
---

# Documentation Index

Start with the [RPC proxy](../README.md#solana-rpc-proxy) or [DAS service](../README.md#lightweight-das-service) quick start. Use the specs below for behavior and limits.

## Specs

| Document | Description |
| --- | --- |
| [High-throughput resilient backfill](./specs/01a295bc4c787c23-high-throughput-backfill.md) | Multi-RPC AIMD pool, census cache, parallel CAR streaming, tiered staging and bulk SQLite commits. |
| [Archive worker](./specs/01a290d445957006-archive-backfill.md) | Resume indexed slot reads, filtered instruction streams or full Old Faithful replay. |
| [Compact backfill](./specs/01a290b8bb247729-compact-backfill.md) | Bounded historical batches, SQLite layout and upgrade safety. |
| [Chain-wide discovery](./specs/01a2906da9e97fb5-chain-discovery.md) | Automatic tree scans, streaming import, disk budgets and partial results. |
| [Local compressed index](./specs/01a29048e4db76f4-local-compressed.md) | Configure replay, local ownership and proof routes, readiness and recovery. |
| [Mixed DAS reads](./specs/01a2901828627fab-mixed-das.md) | Defines mixed discovery, legacy ownership, compressed leaf verification and trust boundaries. |
| [Core DAS queries](./specs/01a28ff1d5c573b0-core-das.md) | Defines the read-only asset service, account validation, limits and failure behavior. |
| [Architecture and protocol spec](./specs/01a270f9d05b7bde-architecture-and-protocol.md) | Defines workspace crate boundaries, Solana 2026 wire formats (Gossip CRDS, Repair/Merkle Shreds, TPU QUIC mTLS), read-optimization pipeline, acceptance criteria, and test plan. |
| [Zero-provider P2P pool and Mainnet shreds spec](./specs/01a2715cd15c7328-zero-provider-p2p-pool-and-mainnet-shreds.md) | Specifies `--p2p-pool` Gossip RPC/WS capability probing, EWMA load-spreading, `--quorum N` anti-spoof read consensus, and Agave 4.x/Alpenglow `BlockComponent` multi-peer `ServeRepair` decoding. |
| [Agave v4.5 TxV1, Alpenglow BLS verification, and fast confirm spec](./specs/01a2717e432870f9-txv1-alpenglow-bls-and-fast-confirm.md) | Specifies `SIMD-0385` Transaction V1 builder with inline priority fee/CU config, `blst` BLS12-381 Alpenglow `BlockFinalizationCert` verification via `getVatActiveSetRankMap`, and 150 ms confirmation polling. |
| [Frontier optimizations spec (Phases 1–3)](./specs/01a271d18a4f7b02-frontier-optimizations.md) | Specifies Agave `tpu-client-next` QUIC tuning, `SIMD-0742`/`SIMD-0525`, WS `signatureSubscribe`, NSDI'24 SIEVE cache, epoch-cached BLS12-381 subtraction, `simd-accel` RS, PARP equivocation slashing, `/24`-diverse Gossip, passive UDP multicast shreds, and expanded local `jsonParsed`/`base64+zstd` proxy. |

## Stories

| Document | Description |
| --- | --- |
| [High-throughput backfill benchmarks (success)](./stories/01a295bc4c797242-high-throughput-backfill-benchmarks.md) | Parallel CAR streaming, 9.1x bulk SQLite staging, zero-archive-IO spooling, HTTP/2 A/B test and parity verification. |
| [Archive benchmark](./stories/01a290d445957023-archive-benchmarks.md) | Compare selective and full replay, throughput, fidelity and empty epoch boundary recovery. |
| [Backfill sizing](./stories/01a290b8bb247154-compact-backfill-validation.md) | Storage projections, proof costs, archive options and coverage checks. |
| [Chain discovery validation](./stories/01a2906da9e9752f-chain-discovery-validation.md) | Mainnet coverage, replay and memory measurements, research and limitations. |
| [Local replay and proof measurements](./stories/01a290491b6170ad-local-compressed-validation.md) | Mainnet cold start and recovery, sparse storage measurements and source research. |
| [Mixed DAS validation](./stories/01a290182862724b-mixed-das-validation.md) | Reproduces Bubblegum and Token Metadata checks, the root read budget and release measurements. |
| [Core DAS validation](./stories/01a28ff1d5c57c38-core-das-validation.md) | Compares mainnet scans with paged reads, records memory measurements and explains why owner lookups rediscover keys. |
| [Bootstrap and live validation](./stories/01a270f9d05d7216-bootstrap-and-live-validation.md) | Live `solana-test-validator 3.0.15` and Mainnet-Beta validation report, measured footprint and latency benchmarks, protocol bugs caught, and known limits. |
| [Live Mainnet `--p2p-pool` and Alpenglow shreds validation](./stories/01a271683fd470b9-mainnet-p2p-pool-and-alpenglow-shreds.md) | Live Solana Mainnet-Beta validation of zero-provider Gossip RPC swarming, `--quorum 2` anti-spoof reads, `SIMD-0385` Transaction V1, and pure-UDP Alpenglow block decoding (`832` shreds, exact PoH blockhash match). |
| [Production sidecar rollout: `jsonParsed`, `429` passthrough, and 7.97 MB container](./stories/01a2719b8d2f74a3-production-sidecar-jsonparsed-and-429.md) | Live container deployment (`21.9 MiB` RAM, `3,890` peers, `quorum: 2`, `28 ms` local `jsonParsed`, `5 ms` `getTokenSupply`, 1,984 Core assets synced in `1.26 s`, `0` fallbacks). |
| [Agave v4.5 TxV1 and live Alpenglow BLS12-381 finality validation](./stories/01a271852bc17915-agave-v45-txv1-and-alpenglow-bls-verification.md) | Live Mainnet-Beta cryptographic verification of an Alpenglow `BlockFinalizationCert` (`413` validators, `82.17%` stake, `cert_verified: true`) plus `SIMD-0385` TxV1 builder and 150 ms confirm polling. |
| [Frontier optimizations validation (Phases 1–3)](./stories/01a271d9e4c17a04-frontier-optimizations-validation.md) | Verification of all 3 optimization phases (`31` workspace tests, `0` clippy warnings, `7.03 MiB` stripped binary, live Mainnet pure-UDP `944` peers in `5 s`, and rejected traps). |
| [Benchmark report (micro + Mainnet + localnet QUIC)](./stories/01a271dc5f8b7a05-benchmark-report.md) | Release microbenchmarks (`3.9 ns` TxV1 sig extract, `0.61 ms` 500-val BLS verify, `510.2 MiB/s` FEC, `11.90M ops/s` SIEVE) plus live Mainnet `--p2p-pool --quorum 2` proxy (`0.168 ms` p50, `5,325.9 req/s`, `856.4 ms` shreds+BLS) and localnet `0 ms` pre-warmed QUIC writes. |

## Other docs

| Document | Description |
| --- | --- |
| [Brand identity guidelines](./01a271c49e8a7012-brand-identity.md) | Visual system for `lux` ("Light as light."): Folded Ribbon L vector suite, Dark Optical Lab color tokens, typography, motion rules, brand board, and GitHub social card. |
| [Hardware requirements comparison](./01a27155f12f7e64-hardware-requirements-comparison.md) | Side-by-side hardware footprint of `lux` (measured live on Mainnet-Beta) versus Agave, Firedancer, Sig, Mithril, and thin RPC CLIs, with sizing tiers and trust trade-offs. |
| [Solana light client landscape audit](./01a27139aa9a7f86-solana-light-client-landscape.md) | Dec 2026 X, GitHub, and SIMD audit of existing Solana light-client attempts and the six protocol/economic causes behind the gap. |
| [Architecture decision log](./decisions.md) | Records key protocol, dependency, and architectural choices with supporting evidence, rejected alternatives, and reversal triggers. |
