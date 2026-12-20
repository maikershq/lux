---
date: 2026-12-13
type: decisions
status: active
---

# Architecture Decision Log

## 2026-12-13 — Hybrid P2P + Read-Optimized Engine with Direct TPU QUIC Writes

- **Decision**: Implement `lux` as a hybrid Rust workspace combining native UDP Gossip + Repair/Shred P2P protocols, a read-optimized multi-source HTTP/2+zstd+WS caching/coalescing/hedging engine, and direct mTLS QUIC leader writes (`ALPN = "solana-tpu"`).
- **Evidence**:
  - Verified against Agave upstream (`anza-xyz/agave` `gossip/`, `core/src/repair/`, `shred/wire-format/`, `tls-utils/`) and Solana SIMD-0215 (Accounts Lattice Hash).
  - Solana has no compact single-account Merkle state proof (SIMD-0052 closed, SIMD-0064 stagnant, SIMD-0215 uses homomorphic lattice hashing); shreds contain only input transactions and PoH hashes, not post-execution account state.
  - Gossip runs in ~20–50 MB RAM without RPC keys and resolves validator `tpu_quic`, `tpu_forwards_quic`, `serve_repair`, and `rpc` addresses directly, while leader schedules still require epoch stake weights (1 small RPC call per 2-day epoch).
- **Rejected alternatives**:
  - *Pure P2P RPC-less light node*: Cannot serve live tip `getAccountInfo`, logs, or tx execution status without running a 256–512 GB SVM validator; unstaked Turbine leaves suffer high mainnet packet loss.
  - *Pure RPC-only SDK without P2P*: Misses live Gossip cluster topology, Gossip public-RPC discovery, and zero-RPC shred/PoH blockhash ingestion.
- **Reversal trigger**: If Solana activates a protocol-level compact account-inclusion proof SIMD or verifiable remote state commitment, add a native trustless state-proof verifier directly into `lux-p2p` / `lux-read`.

## 2026-12-13 — Zero-Bloat Pure Rust Wire Crates Instead of Agave Monolith Dependencies

- **Decision**: Implement Solana Gossip, Repair, Merkle Shred, Entry/Transaction, and Ed25519 X.509 TLS codecs natively in `lux-wire` using minimal Rust crates (`ed25519-dalek`, `sha2`, `bs58`, `quinn`, `rustls` with `ring`, `reed-solomon-erasure`) rather than depending on `solana-gossip`, `solana-client`, `solana-ledger`, or `solana-runtime`.
- **Evidence**: Pulling Agave client/gossip/ledger crates imports 450+ transitive crates, native `rocksdb`/`openssl`, multi-minute builds, and 50–100+ MB binaries, contradicting the super-light client goal. Local `solana-test-validator 3.0.15` allows live byte-for-byte wire verification against real Agave.
- **Rejected alternative**: Wrapping `solana-client` + `solana-tpu-client-next` + `solana-gossip`.
- **Reversal trigger**: If an upcoming Solana hard fork introduces an opaque wire format change whose maintenance cost exceeds wrapping a small isolated Anza wire crate (such as a standalone `agave-shred-wire-format` with minimal dependencies).

## 2026-12-13 — Dual Agave v3.0 + v4.0/Alpenglow Wire Compatibility

- **Decision**: Support both Agave v3.0 (`solana-test-validator 3.0.15`, legacy CRDS variants `0..=13`, unchained+chained Merkle shreds) and Agave v4.0/Alpenglow wire formats (`ContactInfo` v2 `SOCKET_TAG_ALPENGLOW = 13`, `CrdsData` variants `10..=11`, pinned chained Merkle tags `0x66`/`0x76`/`0x96`/`0xb6`).
- **Evidence**: Landscape audit (`docs/01a27139aa9a7f86-solana-light-client-landscape.md`) verified Alpenglow went live on Solana mainnet in Oct 2026 while local test tooling (`solana-test-validator 3.0.15`) and transitional clusters still emit v3.0 CRDS records.
- **Rejected alternative**: Supporting only Agave v4.0 `CrdsData` (would fail decoding mixed-version `PullResponse` batches and local `solana-test-validator 3.0.15` gossip responses).
- **Reversal trigger**: Once local `solana-test-validator` and all public clusters fully drop v3.0 CRDS variants, `crates/lux-wire/src/gossip/legacy.rs` can be pruned.

## 2026-12-13 — Active Gossip Capability Probing and Multi-Peer Quorum for Zero-Provider Reads

- **Decision**: Support a zero-provider `--p2p-pool` mode that clears hardcoded public/paid RPC URLs, discovers SSRF-filtered `SocketKind::Rpc` and `SocketKind::RpcPubsub` endpoints from UDP Gossip, actively probes `getMultipleAccounts(base64+zstd)` plus slot freshness (`<= 32` slots behind tip), spreads reads across top healthy peers, and supports optional `--quorum N` multi-validator consensus verification.
- **Evidence**: Live Mainnet-Beta Gossip probing (Dec 13, 2026) discovered `49` advertised public RPCs in 8 s (`3,769` total peers in 10 s), yielding `5` fresh open validators (`lag 0–2` slots, `34.2–35.9 ms` `getMultipleAccounts(base64+zstd)` RTT) while also exposing restricted nodes (one peer allowed `getSlot` but blocked `getMultipleAccounts`) and non-routable loopback advertisements (`127.0.0.1:7211`).
- **Rejected alternative**: Blindly adding every Gossip-advertised `SocketKind::Rpc` address without probing (causes high error rates on closed/restricted ports and exposes single-peer spoofing risk).
- **Reversal trigger**: If Solana adds compact protocol-level single-account state proofs, replace multi-peer `--quorum` with direct cryptographic proof verification.

## 2026-12-13 — Direct `blst` Dependency for Alpenglow BLS12-381 Verification

- **Decision**: Depend directly on `blst` (`0.3`, `min_pk` module) inside `lux-wire` for Alpenglow `BlockFinalizationCert` verification rather than pulling `solana-bls-signatures`, `blstrs`, `rayon`, and `solana-signer-store`.
- **Evidence**: `solana-bls-signatures` is a thin wrapper over `blst`/`blstrs` using standard IETF `BLS_SIG_BLS12381G2_XMD:SHA-256_SSWU_RO_POP_` DST, 48-byte G1 compressed pubkeys, and 96-byte G2 compressed signatures. Using `blst` directly adds minimal transitive dependencies and keeps the stripped release binary compact while remaining 100% cryptographically identical to Agave `bls-cert-verify`.
- **Rejected alternative**: Pulling `solana-bls-signatures` + `agave-votor-messages` + `solana-signer-store` (re-introduces Solana SDK dependency bloat).
- **Reversal trigger**: If Solana transitions consensus certificates to Quantumglow post-quantum signatures (2027), add the new PQ verifier module alongside `bls.rs`.

## 2026-12-14 — Frontier Optimizations and Disproven Traps Rejected

- **Decision**: Ship three research-backed optimization phases across `lux-wire`, `lux-p2p`, `lux-read`, `lux-tpu`, `lux-client`, and `lux-cli` (Agave `tpu-client-next` Quinn tuning, local dynamic `SlotClock`, WS `signatureSubscribe`, NSDI'24 SIEVE byte-weighted cache, epoch-cached BLS12-381 aggregate-PK subtraction + shared pairing, cached `GF(2^8)` SIMD Reed-Solomon, adaptive p90 hedging + PARP equivocation slashing, `/24`-diverse Gossip + batch Ed25519 + passive UDP multicast shreds + local Nonce/ALT/`base64+zstd` proxy), while explicitly rejecting three tempting but disproven changes.
- **Evidence**:
  - Live `anza-xyz/agave` `tpu-client-next/src/quic_networking.rs` (`#17070`, Nov 2026) sets `crypto.enable_early_data = false`, `send_fairness(false)`, `initial_window(128 * 1_232)`, `max_concurrent_{uni,bidi}_streams(0)`, and `datagram_receive_buffer_size(None)`.
  - `SIMD-0742` raises TxV1 max wire size to `8,192` bytes; `SIMD-0525` drops slot durations toward `200 ms` (requiring a calibrated local `SlotClock` rather than hardcoded `400 ms` or per-send `getSlot` HTTP RTTs).
  - NSDI'24 SIEVE (`arXiv:2306.03892`) cuts miss ratios over LRU with lock-free atomic visited bits on hits; `arXiv:2505.09222` shows unconstrained UDP GSO creates micro-burst loss on single-packet QUIC sends.
- **Rejected alternatives (disproven traps)**:
  - *TLS 1.3 / QUIC 0-RTT (`enable_early_data = true`)*: Agave `tpu-client-next` explicitly disables it (`#17070`), and replayable 0-RTT data is unsafe/ignored by validator TPU servers.
  - *`reed-solomon-simd` (Leopard / $GF(2^{16})$)*: Uses $GF(2^{16})$ Cantor basis, which is wire-incompatible with Solana's $GF(2^8)$ Merkle shreds. Kept `reed-solomon-erasure` with `simd-accel` + cached codecs instead.
  - *Unconstrained UDP GSO on single-tx QUIC writes*: Micro-bursts degrade pacing for individual transaction streams (`arXiv:2505.09222`).
- **Reversal trigger**: Revisit `GF(2^16)` erasure coding or 0-RTT only if a future Solana SIMD changes shred Galois fields or validator TPU QUIC servers explicitly accept and require 0-RTT.

## 2026-12-19 — Discover Core keys on demand

The [DAS service](specs/01a28ff1d5c573b0-core-das.md) runs separately from the transaction proxy. It uses standard RPC filters and sorted addresses, then reads bounded account prefixes for each page. Only collection membership can be reused between requests. A transfer outside an owner page changed the total without changing visible assets or collection size.

[Two mainnet collections](stories/01a28ff1d5c57c38-core-das-validation.md) demonstrated the savings and the smaller benefit on short lists. A persistent index adds an ingestion and recovery workload. Reconsider one when repeated discovery exceeds the upstream scan budget, when the workload mostly reads entire collections, or when consumers require compressed history and proofs.

## 2026-12-19 · Verify on demand and share tree reads

[Mixed DAS](specs/01a2901828627fab-mixed-das.md) keeps the existing Core discovery default. A caller or an optional DAS service supplies compressed witnesses. Check each full path and read each distinct active root once per request. Reread the header to detect movement. A proof service can withhold data, and the state RPC can misreport finalized state. Keep those trust decisions explicit. Owners and collections need positive evidence. An indexer's label alone is insufficient.

For legacy assets, derive the Token Metadata PDA locally and fetch it alongside the mint and holder account in a single finalized bank. This avoids trusting an indexer's balances and makes the extra witness optional. Revisit selective event ingestion if independent enumeration, historical proofs, or busy trees make the [measured design](stories/01a290182862724b-mixed-das-validation.md) unsuitable.

## 2026-12-19 · Store compressed state for selected trees

A root alone cannot enumerate owners. [Local replay](specs/01a29048e4db76f4-local-compressed.md) uses standard finalized transaction history and a single embedded SQLite file. Keep the highest sequence per position and share sparse Merkle nodes across paths. Only expose results after active root agreement. Local requests never call an external DAS service. Operators who still need global discovery can keep the earlier API on a separate route.

This choice puts a clear bound on the watched set. Cold start is sensitive to archive retention and RPC quotas. The [measurements](stories/01a290491b6170ad-local-compressed-validation.md) separate local storage and proof costs from backfill and live RPC time. Consider a dedicated archive stream if updates consistently outpace the reader.

## 2026-12-19 — Separate chain-wide tree discovery from replay

- **Decision** — Scan both compression programs for short headers, validate Bubblegum authorities and schedule per-tree history in one SQLite database. Accept a bounded offline stream of decoded transactions for faster backfill. Serve only root-verified trees and include coverage in each page.
- **Evidence** — The [live census and replay](stories/01a2906da9e9752f-chain-discovery-validation.md) found orders of magnitude more historical changes than current trees. A root commits to a set of leaves but cannot enumerate owners.
- **Cost** — Standard RPC supplies finality, account scans and any missing history. Scanning and replay have different resource needs. Queries check returned leaves, so an empty result never proves absence. Cached trees may change while a sweep is in progress.
- **Revisit** — If either header response approaches the 8 MiB bound, partition scans. If public RPC replay cannot sustain the workload, use the [bulk import contract](specs/01a2906da9e97fb5-chain-discovery.md#optional-bulk-replay) with a complete decoded archive.

## 2026-12-20 — Store fewer Merkle nodes and batch historical reads

The [backfill design](specs/01a290b8bb247729-compact-backfill.md) keeps one latest record per position, contiguous sequence ranges and shared upper nodes. Recover lower proof levels from at most 16 adjacent positions. Bound RPC batches independently of the archive importer. This keeps the same protocol and runtime dependencies. The [release comparison](stories/01a290b8bb247154-compact-backfill-validation.md) measures the trade between disk, hashing and memory. Revisit block size if random reads dominate on large indexes. Retain the previous index directory for rollback.

## 2026-12-20 — Run historical extraction in a separate process

The [archive worker](specs/01a290d445957006-archive-backfill.md) uses the MIT-licensed Jetstreamer reader subset and existing Lux codecs. Keeping the full plugin runner outside the serving process avoids its ledger and runtime dependencies. Use targeted slots only when all earlier active trees agree with their finalized sequences and roots. Preserve the contiguous cursor independently of RPC pagination. The [archive measurements](stories/01a290d445957023-archive-benchmarks.md) show that targeted replay can eliminate large transfers in sparse periods. Dense periods still require scanning and filtering. Revisit the range reader if the mirror changes its index or wire format.

## Selective historical replay

Use [finalized signature windows or an authorized instruction stream](specs/01a290d445957006-archive-backfill.md#skip-unrelated-history) to avoid transferring unrelated blocks. Keep a separate durable candidate cursor. Selection never attests to complete raw history. Request every header to detect skipped records, preserve the last linked hash in the same commit, and keep the live sequence and root gates. A service that omits an invocation within an intact block can still leave a gap. [Compare coverage with full reads](stories/01a290d445957023-archive-benchmarks.md#selective-replay) before relying on any new source. No additional library, provider default or automated publication.

## 2026-12-21 — Parallel HTTP/2 CAR streaming, cached census, and tiered bulk staging

- **Decision**: Eliminate backfill RPC throttling via comma-separated multi-RPC AIMD pooling with `Retry-After` backoff plus a SQLite TTL census cache (`archive_census_*`); accelerate raw Old Faithful CAR replay with concurrent HTTP/2 range prefetch, slicing-by-8 CRC64, zero-allocation transaction pre-filtering, and parallel decode workers; eliminate archive-disk contention via `--bulk-staging` (deferred secondary indexes and Merkle tiles + `--finalize`), a crash-safe zstd+SHA-256 local SSD spool gated by `--flush-permit`, and Windows `ProcessIoPriority = 0` (`IoPriorityVeryLow`).
- **Evidence**: On Apple M4 Max (`250999932..251000256`), parallel HTTP/2 streaming with bulk staging reached `78.6 MiB/s` and `994 changes/s` (6.4× over serial baseline), offline bulk SQLite ingestion accelerated `9.1×` (`2.509 s -> 0.275 s`) with `41.3%` smaller staged files, busy-disk spooling produced `0` bytes of archive DB I/O, and `--finalize` matched standard replay with `0` differing `leaf` or `node` rows ([benchmarks](stories/01a295bc4c797242-high-throughput-backfill-benchmarks.md)).
- **Rejected alternatives**:
  - *Old Faithful `epoch-*-gsfa.index.tar.zstd`*: Missing on epochs 1100+ (`404`) and requires unpacking ~100 GB random-access `linked-log` files per epoch.
  - *Forcing HTTP/1.1 (`http1_only`)*: 6.6× slower (`24.45 s` vs `3.69 s`) on Old Faithful CDN due to connection handshake overhead.
  - *Windows `PROCESS_MODE_BACKGROUND_BEGIN`*: Aggressively trims working set and hurts SQLite page caching; replaced with `NtSetInformationProcess(ProcessIoPriority = 0)`.
- **Reversal trigger**: Revisit remote address-index lookup if Old Faithful publishes a range-queryable, uncompressed per-program slot index across all current epochs.
