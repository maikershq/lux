---
date: 2026-12-13
type: spec
status: active
---

# Zero-Provider Gossip Swarm Pool (`--p2p-pool`), Anti-Spoof Quorum, and Mainnet Alpenglow Shred Decoding

## Problem and Goal

Running `solana-light` against Solana Mainnet-Beta previously defaulted to the rate-limited Solana Foundation RPC (`https://api.mainnet-beta.solana.com`), left Gossip RPC discovery off by default without capability/freshness probing, and failed to decode live Mainnet-Beta Agave 4.5.0/Alpenglow `ServeRepair` blocks because Agave 4.x encodes `BlockComponent` frames (`entry_count == 0` -> `VersionedBlockMarker` TLV) and trailing shred padding inside `DATA_COMPLETE` batches.

This spec adds three capabilities so `solana-light` connects directly to the live Solana network with **zero paid RPC provider and zero API keys**:

1. **Zero-Provider Gossip Swarm (`--p2p-pool`)**: Bootstraps with zero configured RPC/WS URLs, discovers live public validator `rpc` and `rpc_pubsub` endpoints straight from UDP Gossip (SSRF-filtered to globally routable IPs), actively probes each peer for `getMultipleAccounts(base64+zstd)` support and tip slot freshness (`max_slot - slot <= 32`), attaches a reachable Gossip WebSocket for `slotSubscribe` invalidation, and load-spreads + tail-hedges across all healthy discovered validators (preventing single-node rate-limit exhaustion).
2. **Anti-Spoof Quorum Verification (`--quorum N`)**: When `quorum >= 2`, dispatches account batches concurrently to `N` distinct healthy endpoints (with optional tiebreaker peer if available) and requires identical `(lamports, owner, executable, data)` across agreeing peers so a single rogue open validator cannot spoof account state.
3. **Live Mainnet-Beta Agave 4.5.0 / Alpenglow `ServeRepair` Shred Decoding**: Implements Agave 4.x `BlockComponent` decoding (`EntryBatch` with ignored trailing bytes + `VersionedBlockMarker::V1` TLV parsing for `BlockHeaderV1`, `BlockFooterV1`, `UpdateParentV1`, `GenesisCertificate`) and multi-peer striped `ServeRepair` downloading across up to 8 Gossip peers so full live Mainnet-Beta slots decode over pure UDP with zero RPC calls.

## Architecture Diagram

### Diagram: Zero-Provider Gossip Pool, Quorum Read, and Multi-Peer Shred Flow

![Zero-Provider Gossip Pool and Quorum](./diagrams/01a2715cd15c7328/p2p-pool-and-quorum.svg)

This diagram shows how `--p2p-pool` discovers and verifies open validator RPC/WS peers from UDP Gossip, spreads or quorum-verifies account reads across distinct peers, and stripes `ServeRepair` shred downloads across multiple peers. Read it when working on peer discovery, probing, load-spreading, quorum verification, or Mainnet shred reassembly.

- Main entities: `GossipSpy` discovers `ContactInfo` v2 peers over UDP; `RpcPoolProber` verifies `base64+zstd` `getMultipleAccounts` capability, tip freshness, and WS reachability; `HedgedRpcRouter` spreads load across top healthy peers or runs parallel multi-peer quorum reads; `RepairClient` stripes `ServeRepair` requests across multiple peers and decodes `BlockComponent` frames.
- Flow: 1. `--p2p-pool` starts UDP Gossip with 0 hardcoded RPC URLs. 2. `RpcPoolProber` probes SSRF-filtered public RPCs in parallel, drops restricted/lagging nodes, seeds EWMA latencies, and attaches a live Gossip WS. 3. Reads spread across healthy peers (`quorum == 1`) or verify consensus across `N` distinct peers (`quorum >= 2`). 4. `shreds` stripes UDP `ServeRepair` across up to 8 peers and parses Alpenglow `BlockComponent` entries and metadata.
- Failure/edge paths: Restricted nodes (supporting `getSlot` but blocking `getMultipleAccounts`) fail the capability probe; lagging nodes (`> 32` slots behind probed tip) are dropped; disagreeing quorum peers trigger a tiebreaker query or return `ReadError::QuorumMismatch`; unknown Alpenglow TLV markers are skipped cleanly via their `u16` byte length.
- References: [Architecture and Protocol Spec](./01a270f9d05b7bde-architecture-and-protocol.md), [Decisions](../decisions.md), [Agave BlockComponent](https://github.com/anza-xyz/agave/blob/master/entry/src/block_component.rs).

## Protocol Specifications

### Agave 4.x / Alpenglow `BlockComponent` (`solana-light-wire::block_component`)

Each `DATA_COMPLETE` shred segment encodes **one** `BlockComponent` (trailing padding bytes after the component are ignored):
- Read `entry_count: u64` (LE):
  - **`entry_count > 0` (`EntryBatch`)**: Read `entry_count` entries (`num_hashes: u64`, `hash: [u8; 32]`, `tx_count: u64`, `tx_count` `VersionedTransaction`s). Ignore any trailing zero/padding bytes in the segment.
  - **`entry_count == 0` (`BlockMarker`)**:
    - `marker_version: u16` (LE). For `1` (`VersionedBlockMarker::V1`):
      - `variant_id: u8`: `0 = BlockFooter`, `1 = BlockHeader`, `2 = UpdateParent`, `3 = GenesisCertificate`.
      - `byte_len: u16` (LE): exact TLV payload length.
      - `BlockHeader` (`1`): `inner_version: u8 == 1`, `parent_slot: u64`, `parent_block_id: Hash`.
      - `UpdateParent` (`2`): `inner_version: u8 == 1`, `new_parent_slot: u64`, `new_parent_block_id: Hash`.
      - `BlockFooter` (`0`): `inner_version: u8 == 1`, `bank_hash: Hash`, `producer_time_nanos: u64`, `ua_len: u8`, `user_agent: [u8; ua_len]` (followed by optional finalization/reward certs).
      - Unrecognized `marker_version` or `variant_id`: parsed as `BlockMarker::Unknown` without failing block assembly.

### Active Gossip RPC & WS Capability Prober (`solana-light-read::discovery`)

- **Probe payload**: `getMultipleAccounts(["11111111111111111111111111111111", "SysvarC1ock11111111111111111111111111111111"], { encoding: "base64+zstd", commitment: "confirmed" })` with `2.5 s` timeout, bounded to `32` concurrent probes.
- **Admission filter**: HTTP 200, valid JSON-RPC `result.value` array of length 2, numeric `result.context.slot`, and `tip_slot - peer_slot <= 32` (where `tip_slot` is the maximum slot observed across responding peers).
- **WS discovery**: Pairs verified RPC hosts (or SSRF-filtered `ClusterTable::public_ws_urls()`) with fast TCP reachability checks (`1.5 s` timeout) and attaches the lowest-latency reachable `ws://` peer to `WsInvalidator`.

### Load-Spreading & Quorum Routing (`solana-light-read::router`, `coalescer`, `engine`)

- **EWMA Load-Spreading (`quorum == 1`)**: Among healthy endpoints within `1.5x` of the fastest endpoint's EWMA latency (capped at top 4 peers), rotate the primary endpoint using an atomic round-robin counter while preserving tail-latency hedging to the next distinct healthy peer.
- **Anti-Spoof Quorum (`quorum >= 2`)**:
  - Dispatch `getMultipleAccounts` concurrently to `min(healthy.len(), quorum + 1)` distinct healthy endpoints (at least `quorum` required, else `ReadError::InsufficientQuorumPeers`).
  - Normalize each `Option<AccountData>` by `(lamports, owner, executable, data)` (ignoring `rent_epoch` variance).
  - If `>= quorum` distinct endpoints return identical normalized account lists, accept and return the result with the highest `context.slot`. Otherwise return `ReadError::QuorumMismatch`.

### Local `jsonParsed` Decoding, `getTokenSupply`, and Rate-Limit Passthrough (`solana-light-cli`)

- `getAccountInfo` and `getMultipleAccounts` with `encoding: "jsonParsed"` decode SPL Token and Token-2022 Mint (82 B) and Token Account (165 B) layouts locally over the coalesced/cached/quorum read path (`json_parsed.rs`), resolving token mint decimals via cached `getMultipleAccounts` and transparently falling back to `raw_json_rpc` for non-SPL program accounts.
- `getTokenSupply` reads the Mint account through the coalesced/cached/quorum path and returns exact `amount`, `decimals`, `uiAmount`, and `uiAmountString`.
- Upstream HTTP `429` (with `Retry-After`) and JSON-RPC `-32429` responses map to `ReadError::RateLimited` and propagate HTTP `429` + `Retry-After` header + JSON-RPC error code `-32429` so downstream clients back off cleanly.
- `Dockerfile` packages the stripped release binary into a minimal non-root Alpine container (`EXPOSE 8890`, `HEALTHCHECK /health`) for sidecar deployment.

## Acceptance Criteria

1. `solana-light-wire` decodes Agave v3.0 `Vec<Entry>`, trailing-padded `EntryBatch`, and Agave 4.x/Alpenglow `BlockHeaderV1`, `BlockFooterV1`, `UpdateParentV1`, and unknown TLV markers with deterministic unit tests.
2. `solana-light-p2p` exposes SSRF-filtered `public_ws_urls()`, stripes `ServeRepair` across multiple peers, and decodes a live Mainnet-Beta Agave 4.5.0 slot over pure UDP (`--rpc "" --ws ""`) with exact PoH `blockhash` matching RPC `getBlock(slot, confirmed)`.
3. `solana-light-read` capability prober rejects restricted/unreachable/stale endpoints and admits fast `base64+zstd` endpoints; EWMA load-spreading distributes calls across healthy peers; `--quorum 2` rejects a mocked lying RPC peer and passes when 2 of 3 peers agree.
4. `solana-light-cli` exposes `--p2p-pool` and `--quorum <N>`, bootstraps live on Mainnet-Beta with **zero configured RPC URLs**, completes live `balance`/`account` reads (with `--quorum 2`), and runs `serve` with auto-discovered Gossip RPC/WS pool.
5. `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, and `cargo test --workspace` pass with all `.rs` files `< 420 LOC`.
