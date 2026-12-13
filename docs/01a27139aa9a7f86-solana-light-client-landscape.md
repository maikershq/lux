---
date: 2026-12-13
type: research
status: validated
related_specs:
  - ./specs/01a270f9d05b7bde-architecture-and-protocol.md
---

# Solana Light Client Landscape Audit (December 2026)

## Verdict

As of December 2026, **no production trust-minimized general-purpose Solana light client** (comparable to Ethereum's Helios or Bitcoin SPV) exists on Solana mainnet. Every ecosystem attempt either pivoted, targets verifying full-node hardware, operates only as a narrow ZK cross-chain bridge prover, or remains an unproven hobby prototype.

## Surveyed Projects

| Project | Repo / Account | Status (Dec 2026) | Findings |
| --- | --- | --- | --- |
| Tinydancer | `tinydancer-io/tinydancer` (174 stars, last push `2024-07-29`), `@tinydancerio` | Dead as light client; team pivoted | Announced Mar 2023 (Grizzlython, https://x.com/tinydancerio/status/1635730669715304450); testnet SPV demo May 2024 (https://x.com/tinydancerio/status/1791518901060407435). Blocked on closed/stagnant SIMDs (`SIMD-0052`, `SIMD-0064`). By Aug 2025 founders `@anoushk77` and `@harsh_patel` pivoted to running a mainnet validator (`FD-Paladin`) and Agave `AF_XDP` kernel-bypass shred networking (https://x.com/tinydancerio/status/1952808316297769216, https://x.com/harsh_patel/status/2040063940127064260). |
| Mithril | `Overclock-Validator/mithril` (175 stars, pushed `2026-12-12`), `@OverclockSol` | Active — verifying full node / validator | Go verifying full node and Alpenglow validator (Alpha Jan 2026, https://x.com/OverclockSol/status/2011872576591581518). Replays full state from snapshots; requires >= 1 TB PCIe 4.0 NVMe (2 NVMe drives preferred for AccountsDB and ledger) and Ryzen 3.5 GHz+ class CPU. |
| Sig | `Syndica/sig` (414 stars, pushed `2026-07-31`) | Active — validator client | Zig validator client focused on high read/RPC throughput rather than stateless light-client operation. |
| Lean Solana Client | `Lean-Client/lean-Solana-client` (28 stars, pushed `2026-12-13`), `@MidTermDev` | Active — formal validator client | Validator client written in Lean 4 (https://x.com/MidTermDev/status/2130020932852801999), not a light client. |
| Twine ZK Light Client | `@twinexyz` + `@SuccinctLabs` SP1 | Narrow bridge ZK prover | Proves consensus and PDA state inside SP1 zkVM for cross-chain bridging (Mar 2025, https://x.com/twinexyz/status/1900252794613096674, https://x.com/SuccinctLabs/status/1900257989833220475). Requires heavy off-chain proving and relied on pre-2026 `accounts_delta_hash` and TowerBFT. |
| =nil; consensus proof | `NilFoundation/solana-consensus-proof` (35 stars, pushed `2024-05-10`) | Archived | In-EVM consensus proof experiment; archived. |
| `sg32` / `solana-light-client` | `victorchukwuemeka/sg32` (1 star, `2026-10-11`), `CRossel87a/solana-light-client` (0 stars, `2026-02-26`) | Hobby prototypes | `sg32` does Gossip + Repair + FEC deshredding only; neither supports live tip account reads or direct TPU writes. |

## Six Root Causes

1. **No Merkle state trie — 2026 moved further away (`SIMD-0215` + `SIMD-0223`)**: Solana stores flat `AccountsDB`. In Jan 2026 `SIMD-0223` removed the Merkle-based Accounts Delta Hash in favor of `SIMD-0215` (Accounts Lattice Hash, https://x.com/toly/status/1738982740333355220). Homomorphic lattice hashes scale validator writes but cannot produce compact single-account inclusion or exclusion proofs.
2. **Light-client SIMD graveyard** (`solana-foundation/solana-improvement-documents`):
   - `SIMD-0010` (Diet clients, PR #10): CLOSED `2024-03-29`.
   - `SIMD-0019` (Sidecar for Data Availability, PR #21): CLOSED `2026-02-09`.
   - `SIMD-0052` (Add Receipt Root to Bankhash, PR #52): CLOSED `2025-01-07`.
   - `SIMD-0059` (Add Receipt Root to Gossip, PR #59): CLOSED `2026-02-09`.
   - `SIMD-0064` (Transaction Receipts, PR #64): `status: Stagnant`, `feature: N/A` (never implemented in Agave).
   - `SIMD-0065` (SVM fraud proofs, PR #65): CLOSED `2026-01-19`.
   - `SIMD-0400` (Epoch Stake Root Sysvar, PR #400): CLOSED `2026-04-20`.
3. **Shreds contain inputs, not execution state**: Blocks/shreds omit post-execution account balances/data, logs, inner instructions, and pass/fail status. Verifying live account state requires full SVM replay.
4. **Consensus churn (`Alpenglow` live Oct 2026 + `Constellation` next)**: Alpenglow (`SIMD-0326`) replaced TowerBFT and PoH with Votor BLS quorum certificates and Rotor (54–150 ms finality: https://x.com/TheWattenhofer/status/2105295508377944454, https://x.com/CanaanLinder/status/2115174966572568589). BLS certificates make lightweight consensus/block-id verification practical in future iterations, though account-state proofs remain absent. Constellation (ex-Spectral, https://x.com/TheWattenhofer/status/2119840085004951725) next introduces Multiple Concurrent Proposers (MCP).
5. **Unstaked P2P hostility**: Stake-weighted Turbine places unstaked peers on lossy leaf layers; `serve_repair` rate-limits unstaked peers; SWQoS throttles unstaked TPU QUIC connections.
6. **Incentive gap**: Wallets and apps accept managed RPC trust, leaving pure light-client maintainers without direct revenue unless they pivot to validators, MEV, or paid RPC/streaming infrastructure.

## Strategic Consequence for `solana-light`

This audit validates `solana-light`'s hybrid architecture: instead of chasing unprovable single-account Merkle proofs, `solana-light` delivers what Solana actually supports at minimal footprint — native P2P Gossip + Repair/Shred decoding, an aggressively optimized read plane (micro-batch coalescing, `base64+zstd`, `dataSlice`, slot-aware LRU cache, WS invalidation, EWMA multi-RPC hedging), and direct current-leader mTLS TPU QUIC writes, while keeping wire codecs compatible with both Agave v3.0 and v4.0/Alpenglow.
