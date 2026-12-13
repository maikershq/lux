---
date: 2026-12-13
type: success
status: validated
related_specs:
  - ../specs/01a2715cd15c7328-zero-provider-p2p-pool-and-mainnet-shreds.md
  - ../specs/01a270f9d05b7bde-architecture-and-protocol.md
evidence_links:
  - ../01a27155f12f7e64-hardware-requirements-comparison.md
  - ../decisions.md
---

# Live Mainnet-Beta Validation: Zero-Provider `--p2p-pool`, `--quorum`, and Alpenglow Shreds

## Context

Following the initial release, we upgraded `solana-light` to operate directly against live Solana Mainnet-Beta with **zero paid RPC providers and zero hardcoded API keys**:
1. `--p2p-pool` clears preset RPC/WS URLs and bootstraps directly from UDP Gossip using an active capability and tip-freshness prober (`getMultipleAccounts(base64+zstd)`, rejecting restricted or lagging nodes `> 32` slots behind tip) plus EWMA load-spreading across healthy peers.
2. `--quorum <N>` cross-verifies account batches across `N` distinct healthy endpoints (with `+1` automatic tiebreaker) to prevent single-peer spoofing.
3. Pure-UDP `ServeRepair` shredding was upgraded to multi-peer pipelined striping, Agave 4.x/Alpenglow `BlockComponent` decoding (`BlockHeaderV1`, `UpdateParentV1`, `BlockFooterV1`), and `SIMD-0385` / `SIMD-0296` Transaction V1 (`0x81`, up to `4,096` bytes).

## Measured Live Mainnet-Beta Results

Captured on Apple Silicon (`arm64`, macOS `27.0.1`) against live Solana Mainnet-Beta (`shred_version = 50093`) using the stripped release binary `target/release/solana-light` (`6,501,616 bytes` / `6.20 MiB`):

| Check | Measured Live Result | Command / Scope |
| --- | --- | --- |
| **Zero-provider balance read** | `slot = 481,165,107`, `lamports = 1`, `0` hardcoded RPCs | `solana-light --cluster mainnet --p2p-pool balance 11111111111111111111111111111111` |
| **Anti-spoof `--quorum 2` account read** | `slot = 481,165,143`, `Tokenkeg...` (`271,230,698` lamports, `BPFLoaderUpgradeab1e...`, 32B slice) verified across `>= 2` agreeing Gossip validators | `solana-light --cluster mainnet --p2p-pool --quorum 2 account TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA --offset 0 --length 32` |
| **Zero-provider proxy daemon (`serve`)** | `3,770` Gossip peers, `5` verified open RPCs (fastest `36.88 ms`, `0` RPC errors), `4` pre-warmed live Mainnet leader mTLS QUIC sessions, `4` resolved upcoming leaders (`/v1/leaders`), **live RSS = `24,992 KB` (`24.4 MiB`)** | `solana-light --cluster mainnet --p2p-pool --quorum 2 serve --bind 127.0.0.1:28898` |
| **Pure-UDP zero-RPC Mainnet Alpenglow block** | Slot `481,166,326`: **`832` Merkle shreds -> `522` entries -> `530` transactions** decoded over UDP `ServeRepair`; `poh_blockhash = 51DJFU7Mk8hVKruFjLxcTe7GwPQ6b445axwWbrio1UYm` and `parent_slot = 481,166,325` **matched Mainnet `getBlock(481166326, confirmed)` byte-for-byte**; decoded Alpenglow `BlockFooterV1` `bank_hash = 57sdsUZD4ywULp5qMoQSSXfc8vMBRsNphaVxvz92EqdU` and `user_agent = "agave/4.5.0-rc.1 (src:5e2f82e7; feat:426a0837, client:JitoLabs)"` | `solana-light --cluster mainnet --rpc "" --ws "" shreds 481166326 --timeout-secs 15` |
| **Automated test & lint gate** | `20` unit/integration tests pass (`+ 2` live localnet tests), `0` clippy warnings (`-D warnings`), max `.rs` file `395` LOC (`< 420` LOC) | `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace` |

## Live Mainnet Protocol Bugs Caught and Fixed

1. **Agave 4.x / Alpenglow `BlockComponent` markers (`entry_count == 0`)**:
   - *Symptom*: Live Mainnet `ServeRepair` downloaded all shreds cleanly, then failed decoding with `packet exceeds max size: 17539832798947377153`.
   - *Root cause*: Verified directly in `anza-xyz/agave` `entry/src/block_component.rs` and `block_component_parser.rs` — each `DATA_COMPLETE` segment is a single `BlockComponent` where `entry_count == 0` encodes a TLV `VersionedBlockMarker::V1` (`BlockHeaderV1`, `BlockFooterV1`, `UpdateParentV1`, `GenesisCertificate`) and trailing bytes after `EntryBatch` are ignored padding.
   - *Fix*: Added `crates/solana-light-wire/src/block_component.rs` and wired `ReassembledBlock` to expose `parent_slot`, `parent_block_id`, `bank_hash`, and `user_agent`.
2. **`SIMD-0385` / `SIMD-0296` Transaction V1 (`0x81` prefix, tail signatures, 4,096 B max)**:
   - *Symptom*: After fixing `BlockComponent`, live Mainnet slot `481,165,658` failed on `entry 1/29 tx 0/1` (`invalid varint encoding`) — real Mainnet blocks (since Sep 2026, slot `447,120,000`) include v1 transactions starting with byte `0x81` (`129`), inline `TransactionConfigMask` (`u32` + `4 * popcount` bytes), packed 4-byte instruction headers, no ALTs, and tail Ed25519 signatures.
   - *Fix*: Implemented `read_v1_tx` in `crates/solana-light-wire/src/tx.rs` verified against `solana-foundation/solana-improvement-documents/proposals/0385-transaction-v1.md` and `anza-xyz/solana-sdk`, and raised `QuicTpuPool::send_raw_tx` limit to `4,096` bytes for `0x81`-prefixed v1 transactions.
3. **Restricted open Gossip RPC nodes**:
   - *Symptom*: Live probing showed nodes like `91.242.214.213:8899` answered `getSlot` while rejecting `getMultipleAccounts`.
   - *Fix*: `probe_rpc_candidates` probes `getMultipleAccounts(base64+zstd)` directly against `SystemProgram` + `SysvarC1ock` and rejects restricted or lagging (`> 32` slots behind tip) peers before admitting them to `HedgedRpcRouter`.

## Honest Operational Limits

- `--p2p-pool` eliminates paid RPC providers and API keys for lightweight/medium workloads by spreading reads across live Gossip-discovered open validators (~5–25 active nodes at a time on Mainnet-Beta). Because open validators can still enforce per-IP rate limits or close `rpc_pubsub` (`:8900`), **truly unbounded read QPS/connections** still requires a self-hosted state-replaying node (e.g., Mithril or non-voting Agave/Sig RPC) behind `solana-light serve`.
- Direct mTLS QUIC leader writes bypass RPC submission hops, while guaranteed high-congestion mainnet write priority still depends on Solana's protocol-level SWQoS (`--identity <staked-keypair.json>`).
