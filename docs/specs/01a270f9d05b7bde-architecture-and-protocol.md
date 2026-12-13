---
date: 2026-12-13
type: spec
status: active
---

# solana-light: Super-Light Read-Optimized Solana Client with Direct Leader TPU Writes

## Problem and Goal

Standard Solana clients either force heavyweight validator-grade dependencies (`solana-client`, `solana-gossip`, `solana-ledger`, `rocksdb`, 450+ crates) or funnel every read and write unoptimized through slow, expensive, rate-limited RPC calls.

`solana-light` is a super-light Rust Solana client (library workspace + CLI + local HTTP/JSON-RPC daemon) built with zero Agave monolith dependencies and optimized along two primary axes:

1. **Data Reads**: Minimize RPC round trips, wire bytes, and p99 read latency via micro-batch request coalescing (`getAccountInfo` -> `getMultipleAccounts`), automatic `base64+zstd` compression, `dataSlice` projection, slot-aware in-memory LRU caching with WebSocket invalidation, EWMA latency-scored multi-endpoint hedging (combining configured RPCs with Gossip-discovered public RPC peers), and an optional native UDP Repair/Shred lane for zero-RPC PoH blockhashes and raw transaction streaming.
2. **Direct Leader Writes**: Bypass intermediary RPC forwarding latency by tracking the active epoch leader schedule + live cluster `ContactInfo` (from UDP Gossip or `getClusterNodes`) and streaming signed transactions directly over persistent mTLS QUIC connections (`ALPN = "solana-tpu"`, Ed25519 self-signed X.509 certificate) to the current and upcoming leaders (`tpu_quic`), with leader-rotation fanout and optional `tpu_forwards_quic`/RPC fallback.

## Protocol Constraints (Verified Solana Reality)

This design explicitly accounts for Solana protocol boundaries rather than pretending they do not exist:

- **No compact single-account cryptographic state proofs**: SIMD-0215 (Accounts Lattice Hash) replaced Merkle state hashing; SIMD-0052 was closed and SIMD-0064 is stagnant. Live tip `getAccountInfo` reads cannot be proven cryptographically from a single peer without full SVM execution (256–512 GB RAM).
- **Shreds carry input transactions and PoH hashes, not execution outputs**: Reconstructing post-execution account state, logs, inner instructions, or transaction success/failure from shreds requires executing the full SVM. Shreds *do* provide raw `VersionedTransaction` payloads and the PoH `recent_blockhash` (last entry hash of a completed block).
- **Gossip carries cluster topology, not epoch stake weights**: UDP CRDS gossip (`ContactInfo`, `SnapshotHashes`) runs in ~20–50 MB RAM without any RPC key, but leader schedules depend on epoch stake weights. `solana-light` fetches `getLeaderSchedule` + `getEpochInfo` once per epoch (~432,000 slots / ~2 days) from a configured or Gossip-discovered RPC peer.
- **Unstaked TPU QUIC faces SWQoS contention**: Unstaked client certificates land in validators' contended unstaked QUIC pool. `solana-light-tpu` mitigates this through leader-rotation fanout (current + next `K` leaders), optional staked `--identity` keypair support, and optional `tpu_forwards_quic` or RPC fallback.
- **NAT / UDP fallback**: Environments where inbound/outbound UDP gossip is blocked degrade cleanly to RPC-bootstrapped `getClusterNodes` + `getLeaderSchedule` without failing startup.

## Scope and Non-Goals

### In Scope

- `solana-light-wire`: Zero-bloat Rust binary codecs and crypto primitives (`Pubkey`, `Hash`, `Signature`, `Keypair`, LEB128/ShortU16 varint, bincode/wincode wire reader/writer, Gossip CRDS `Protocol`/`ContactInfo` v2/`SnapshotHashes`/`Ping`/`Pong`/`CrdsFilter`, signed `RepairProtocol`, Merkle Data/Coding shred parser + Reed-Solomon FEC recovery + `Entry`/`VersionedTransaction` decoder + lightweight tx builder/signer, RFC 8410 Ed25519 dummy X.509 DER certificate generator).
- `solana-light-p2p`: Live UDP Gossip spy (Ping/Pong handshake, partitioned `CrdsFilter` pulls respecting `MIN_PULL_REQUEST_MASK_BITS`, live `ClusterTable` with `tpu_quic`, `tpu_forwards_quic`, `rpc`, `serve_repair`, `tvu`, `shred_version`) and UDP Repair/Shred client (`WindowIndex`, `HighestWindowIndex`, FEC assembly, PoH blockhash + raw tx stream).
- `solana-light-read`: HTTP/2 + `base64+zstd` + `dataSlice` JSON-RPC client, micro-batch `RequestCoalescer`, slot-aware LRU cache, WebSocket (`slotSubscribe`/`accountSubscribe`) cache invalidator, EWMA latency-scored hedged router with circuit breaker and Gossip public-RPC pool adapter, and recent blockhash cache.
- `solana-light-tpu`: `LeaderScheduleTracker`, `QuicTpuPool` (`quinn` + `rustls` Ed25519 mTLS, ALPN `solana-tpu`), and `LeaderWriter` (parallel uni-stream fanout to current + next `K` leaders, leader-rotation retry, optional `tpu_forwards_quic`/RPC fallback, confirmation tracker).
- `solana-light-client`: Unified async facade (`SolanaLightClient`) with `localnet`, `devnet`, `testnet`, `mainnet`, and custom presets.
- `solana-light-cli`: Single static binary (`solana-light`) providing CLI commands (`gossip`, `leaders`, `account`, `accounts`, `balance`, `blockhash`, `shreds`, `send`, `bench`, `serve`) and a local HTTP + JSON-RPC proxy daemon (`/`, `/health`, `/metrics`, `/v1/accounts`, `/v1/leaders`, `/v1/send`).

### Non-Goals

- Full SVM transaction execution, AccountsDB replay, or consensus voting.
- Petabyte archival block/history indexing (handled by dedicated archival indexers / Old Faithful).
- Replacing staked validator software (`agave-validator`, `firedancer`).

## Architecture Diagrams

### Diagram: System Context

![System Context](./diagrams/01a270f9d05b7bde/context.svg)

This diagram shows the six crates inside `solana-light` and every external Solana network interface they speak. Read it when deciding crate ownership, dependency boundaries, or which network transport a feature belongs to.

- Main entities: `solana-light-cli` exposes CLI commands and local HTTP/JSON-RPC proxy; `solana-light-client` composes the P2P, Read, and TPU planes; `solana-light-read` optimizes account/slot/blockhash queries; `solana-light-tpu` sends signed transactions directly to leaders over QUIC; `solana-light-p2p` runs UDP Gossip and Repair/Shred loops; `solana-light-wire` holds pure synchronous codecs and crypto with zero async/network I/O.
- Flow: 1. Callers invoke the Rust API, CLI, or local daemon. 2. Control plane discovers validator `ContactInfo` via Gossip (or `getClusterNodes` fallback). 3. Read plane serves cached/coalesced/hedged data reads. 4. Write plane routes signed transaction bytes directly to current and upcoming leaders over QUIC.
- Failure/edge paths: If UDP gossip is blocked by NAT/firewall, `solana-light-client` falls back to RPC `getClusterNodes` for TPU addresses; if unstaked QUIC packets are dropped under SWQoS congestion, `solana-light-tpu` retries across leader rotation and optionally falls back to `tpu_forwards_quic` or RPC `sendTransaction`.
- References: [Decisions](../decisions.md), [Docs Index](../index.md), [Agave Gossip](https://github.com/anza-xyz/agave/tree/master/gossip), [Agave TLS Utils](https://github.com/anza-xyz/agave/tree/master/tls-utils).

### Diagram: Read-Optimized Pipeline

![Read-Optimized Pipeline](./diagrams/01a270f9d05b7bde/read-pipeline.svg)

This diagram shows how concurrent read calls traverse the cache, micro-batch coalescer, hedged router, and WebSocket invalidation loop. Read it when modifying read caching, batching windows, compression, or backend routing.

- Main entities: `Slot-Aware LRU Cache` serves fresh reads in sub-microseconds keyed by `(pubkey, slice, commitment)`; `Micro-Batch Coalescer` groups concurrent misses within a configurable window (default 2 ms or 100 accounts) into one `getMultipleAccounts` call; `EWMA Hedged Router` picks the lowest-latency healthy endpoint and fires a hedged backup request if tail latency exceeds threshold; `WS Invalidator` listens to `slotSubscribe` and `accountSubscribe` notifications to evict or update hot cache entries.
- Flow: 1. Caller requests account(s) with optional `dataSlice` and `min_context_slot`. 2. Cache hit returns immediately when cached `slot >= min_context_slot` and TTL has not expired. 3. Cache misses enter the coalescer and batch into compressed (`base64+zstd`) `getMultipleAccounts` calls. 4. Router dispatches to the best healthy endpoint (configured + optional Gossip public RPCs) with tail hedging. 5. Responses decompress, update cache with `context.slot`, and fan out to waiting callers.
- Failure/edge paths: Unhealthy or 429-throttled RPC endpoints trip a per-endpoint circuit breaker; stale `min_context_slot` responses are rejected and retried on another backend; WS disconnect drops TTL conservatively until reconnected.
- References: [Decisions](../decisions.md), [Solana JSON-RPC API](https://solana.com/docs/rpc/http/getmultipleaccounts).

### Diagram: Direct Leader TPU QUIC Write Flow

![Direct Leader TPU QUIC Write Flow](./diagrams/01a270f9d05b7bde/write-leader-tpu.svg)

This diagram shows how signed transactions are delivered directly to the current and upcoming leaders over mTLS QUIC. Read it when working on leader schedule tracking, QUIC connection pooling, SWQoS handling, or retry policy.

- Main entities: `LeaderSchedule + SlotClock` maps the current slot to active and next `K` leader pubkeys; `Gossip / Cluster ContactInfo` resolves each leader pubkey to its `tpu_quic` (and optional `tpu_forwards_quic`) `SocketAddr`; `QuicTpuPool` maintains pre-warmed `quinn` connections authenticated with a self-signed Ed25519 X.509 client cert and ALPN `solana-tpu`; `LeaderWriter` dispatches raw transaction bytes in parallel on unidirectional QUIC streams and manages retries and confirmation.
- Flow: 1. Caller submits raw signed transaction bytes (<= 1232 bytes). 2. `LeaderWriter` queries current + next `K` (default 4) leaders and resolves their `tpu_quic` sockets. 3. `QuicTpuPool` reuses pre-warmed QUIC sessions (or dials lazily) and writes the transaction onto a unidirectional stream (`open_uni` -> `write_all` -> `finish`). 4. Optional confirmation loop polls/subscribes for signature status and re-sends on leader rotation until confirmed or blockhash expires.
- Failure/edge paths: Missing leader `ContactInfo` skips cleanly to remaining fanout leaders; QUIC handshake failure or idle reset evicts the cached connection and reconnects; unstaked SWQoS throttling can trigger optional `tpu_forwards_quic` or RPC `sendTransaction(skipPreflight=true)` fallback.
- References: [Decisions](../decisions.md), [Agave TLS Certificates](https://github.com/anza-xyz/agave/blob/master/tls-utils/src/tls_certificates.rs).

## Wire Protocol Specifications

### Gossip CRDS (`solana-light-wire::gossip`)

- **Protocol enum** (`u32` little-endian discriminant):
  - `0`: `PullRequest(CrdsFilter, CrdsValue)`
  - `1`: `PullResponse(Pubkey, Vec<CrdsValue>)`
  - `2`: `PushMessage(Pubkey, Vec<CrdsValue>)`
  - `3`: `PruneMessage(Pubkey, PruneData)`
  - `4`: `PingMessage(Ping<32>)`
  - `5`: `PongMessage(Pong)`
- **Ping/Pong**:
  - `Ping<32>`: `from: Pubkey`, `token: [u8; 32]`, `signature: Signature` (Ed25519 over `token`).
  - `Pong`: `from: Pubkey`, `hash: Hash` (`SHA256(b"SOLANA_PING_PONG" || token)`), `signature: Signature` (Ed25519 over `hash`).
- **CrdsFilter**: `Bloom<Hash>` (`keys: Vec<u64>`, `bits: Option<Vec<u64>> + u64 bit_len`, `num_bits_set: u64`), `mask: u64`, `mask_bits: u32` (must satisfy `mask_bits >= 6` to pass Agave `MIN_PULL_REQUEST_MASK_BITS` sanitization).
- **CrdsData**: Discriminant `10` = `SnapshotHashes`, discriminant `11` = `ContactInfo` (v2). Legacy/deprecated variants (`0..=9`, `12..=13`) are skipped or parsed tolerantly without crashing a `PullResponse` batch.
- **ContactInfo v2**: `pubkey: Pubkey`, `wallclock: LEB128 u64`, `outset: u64`, `shred_version: u16`, `version: SerializedVersion` (`major: LEB128 u16`, `packed_minor: LEB128 u16`, `patch: LEB128 u16`, `commit: u32`, `feature_set: u32`, `client: LEB128 u16`), `addrs: ShortU16 Vec<IpAddr>`, `sockets: ShortU16 Vec<SocketEntry { key: u8, index: u8, offset: LEB128 u16 }>` (ports accumulate sequentially via `port += offset`), `extensions: ShortU16 Vec<TlvRecord>`.
- **Socket Tags**: `0 = gossip`, `2 = rpc`, `3 = rpc_pubsub`, `4 = serve_repair`, `7 = tpu_forwards_quic`, `8 = tpu_quic`, `10 = tvu`, `13 = alpenglow`.

### Repair & Merkle Shreds (`solana-light-wire::repair`, `solana-light-wire::shred`)

- **RepairProtocol** (`u32` discriminant): `7 = Pong(Pong)`, `8 = WindowIndex { header, slot, shred_index }`, `9 = HighestWindowIndex { header, slot, shred_index }`, `10 = Orphan { header, slot }`.
- **RepairRequestHeader**: `signature: Signature`, `sender: Pubkey`, `recipient: Pubkey`, `timestamp: u64`, `nonce: u32`. Signed bytes = `[payload[0..4], payload[68..]]`; signature placed at `payload[4..68]`.
- **Merkle Shred layout**:
  - `0..64`: `signature`
  - `64`: `variant` (`0x60..=0x6f` / `0x70..=0x7f` / `0x40..=0x4f` Code; `0x80..=0xbf` Data; low nibble = `proof_size`)
  - `65..73`: `slot: u64`, `73..77`: `index: u32`, `77..79`: `version: u16`, `79..83`: `fec_set_index: u32`
  - Data header (`83..88`): `parent_offset: u16`, `flags: u8` (`0x40 = DATA_COMPLETE`, `0xc0 = LAST_IN_SLOT`), `size: u16` (header + payload end offset; payload = `shred[88..size]`)
  - Code header (`83..89`): `num_data_shreds: u16`, `num_coding_shreds: u16`, `position: u16`
  - Reed-Solomon erasure shards: Data shards cover `64..end_of_body`, Code shards cover `89..end_of_body` (equal length per FEC set).
  - Reassembled data payloads deserialize as `Vec<Entry>` (`num_hashes: u64`, `hash: Hash`, `transactions: Vec<VersionedTransaction>`), where the final entry's `hash` of a completed slot is the block's PoH blockhash.

### Direct TPU QUIC (`solana-light-tpu`)

- **ALPN**: `b"solana-tpu"`
- **mTLS Certificate**: Self-signed dummy X.509 DER cert embedding the client's 32-byte Ed25519 pubkey in SPKI (`OID 1.3.101.112`) + PKCS#8 v1 Ed25519 private key DER (matching Agave `tls-utils/src/tls_certificates.rs`). Server cert verification skips Web PKI chain validation (Solana nodes use self-signed Ed25519 certs) while still enforcing TLS 1.3 handshake integrity.
- **SNI**: `"{ip}.{port}.sol"` (matching Agave `socket_addr_to_quic_server_name`).
- **Stream Framing**: One unidirectional QUIC stream per transaction (`open_uni` -> `write_all(tx_bytes)` -> `finish`), max payload `1232` bytes (`PACKET_DATA_SIZE`).

## Acceptance Criteria

1. `solana-light-wire` round-trips all wire structures (Gossip CRDS, Repair, Merkle Shreds + FEC recovery, Entry/Tx decoding, Ed25519 X.509 DER cert) with 100% deterministic unit tests.
2. `solana-light-p2p` performs a live UDP Gossip Ping/Pong + PullResponse against `solana-test-validator 3.0.15` (Agave), populates `ContactInfo` with real `tpu_quic`, `rpc`, and `serve_repair` addresses, and fetches + decodes real Merkle shreds into `Entry` + blockhash via UDP `serve_repair`.
3. `solana-light-read` coalesces concurrent `getAccountInfo` calls into batched `base64+zstd` `getMultipleAccounts` calls, serves cache hits at sub-millisecond latency, invalidates entries via WebSocket `accountSubscribe`/`slotSubscribe`, and routes around failed/slow RPC endpoints via EWMA hedging.
4. `solana-light-tpu` sends a real signed SystemProgram transfer directly over mTLS QUIC to `solana-test-validator 3.0.15`'s `tpu_quic` port (without calling RPC `sendTransaction`) and confirms the balance delta on chain.
5. `solana-light-cli` builds into a single release binary, exposes all CLI commands and the local HTTP/JSON-RPC proxy daemon (`serve`), passes `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`, and `cargo test --workspace`, and documents measured binary size, RAM, and latency numbers.

## Test Plan

- **Unit tests (TDD, per crate)**: Wire codec round-trips, Bloom `CrdsFilter` sanitization/masking, Merkle shred parsing & Reed-Solomon erasure recovery on dropped data shreds, Ed25519 X.509 SPKI verification, coalescer batch sizing, LRU slot-aware cache eviction & `min_context_slot` guards, EWMA router failover & circuit breaker, leader schedule slot mapping, JSON-RPC proxy dispatch.
- **Live integration tests (against `solana-test-validator 3.0.15`)**:
  - Live Gossip handshake & `ContactInfo` discovery
  - Live Repair Ping/Pong + Merkle shred download -> `Entry` + PoH blockhash match against RPC `getLatestBlockhash`
  - Live Read engine batched/cached/WS-invalidated account reads
  - Live Direct TPU QUIC transfer landing on-chain without RPC `sendTransaction`
  - Live local daemon HTTP/JSON-RPC proxy end-to-end check + micro-benchmark
