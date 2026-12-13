---
date: 2026-12-13
type: reference
status: validated
related_specs:
  - ./specs/01a270f9d05b7bde-architecture-and-protocol.md
evidence_links:
  - ./stories/01a270f9d05d7216-bootstrap-and-live-validation.md
  - ./01a27139aa9a7f86-solana-light-client-landscape.md
---

# Hardware Requirements: `solana-light` vs Current Solana Clients

## Executive Summary

`solana-light` reduces memory requirements by **~5,000x–13,000x** compared to Agave/Firedancer nodes (measured **19.3–50.1 MiB RAM** vs **256–512+ GB ECC RAM**), eliminates multi-terabyte enterprise NVMe wear (**0 bytes** persistent disk I/O vs **2–4+ TB** high-TBW PCIe NVMe), and runs on any **1-core x86_64 or arm64** host (including a \$4/month VPS, developer laptop, or Raspberry Pi).

> **Important architectural distinction**: `solana-light` achieves this footprint because it is a **hybrid P2P + read-optimized light client with direct leader TPU QUIC writes**, **not** an SVM-executing consensus validator or full archival RPC server. It does not replay AccountsDB or produce trustless single-account inclusion proofs (which Solana's `SIMD-0215` Accounts Lattice Hash does not support; see [landscape audit](./01a27139aa9a7f86-solana-light-client-landscape.md)).

## Side-by-Side Hardware Comparison (December 2026)

| Client | Class / Role | CPU | RAM | Storage (Disk) | Network | OS / Arch | Binary Size | Typical Hosting |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **`solana-light`** | Hybrid light client (UDP Gossip + Repair shreds + coalesced/cached/hedged reads + direct leader mTLS QUIC writes) | **1 vCPU** (any modern x86_64 or arm64; `~12–14%` of 1 core during initial Mainnet Gossip burst, `< 2%` steady state) | **64 MB min / 256 MB rec** (measured `19.3 MiB` pure Mainnet Gossip w/ `3,769` peers; `36.6–50.1 MiB` full daemon) | **10 MB** (binary `6.10 MiB`; **0 B/s** ledger/accounts disk writes; no NVMe required) | **1–10 Mbps** consumer/VPS link (works behind NAT; `--no-gossip` if UDP blocked) | macOS, Linux, Windows; x86_64 or arm64 | **`6.10 MiB`** (`6,398,352 B` stripped) | Laptop, Raspberry Pi, or \$4–\$12/mo micro-VPS |
| **Thin RPC SDK / `solana-cli`** | Stateless JSON-RPC caller (no P2P Gossip, no Repair shreds, no direct QUIC TPU pooling) | 1 vCPU | 32–128 MB | 25–100 MB (no ledger) | 1–10 Mbps HTTP/WSS | macOS, Linux, Windows | `23 MiB` (`solana` 3.0.15 CLI) | Laptop, serverless, micro-VPS |
| **Mithril** (`Overclock-Validator/mithril`) | Go verifying full node / Alpenglow full-state replay (no PoH grinding) | **6+ cores, high clock >= 3.5 GHz** (e.g., AMD Zen 4 Ryzen 5 7640HS) | **16 GB+ RAM** (minimum verifying setup; more for heavy replay) | **>= 1 TB PCIe 4.0 NVMe** (2 NVMe drives preferred: dedicated fast NVMe for AccountsDB + ledger) | 1 Gbps+ | Ubuntu 24.04 LTS (Linux x86_64) | ~50+ MB | Dedicated mini-PC or small bare-metal server |
| **Sig** (`Syndica/sig`) | Zig read-optimized validator client (multi-process shared memory) | **12+ cores** target (24+ cores / >= 3.5 GHz for mainnet validator + XDP) | **< 32 GB** demonstrated for snapshot + index build; **256–512 GB ECC** for full mainnet validator/RPC load | **2 x 1–2 TB enterprise PCIe Gen3/Gen4 NVMe** (high TBW; AccountsDB + Ledger isolated) | 1–10 Gbps symmetric | Linux x86_64 (XDP kernel) | ~40+ MB | High-clock desktop (dev/testing) or bare-metal server (mainnet) |
| **Agave Validator** (`anza-xyz/agave`) | Official Rust consensus validator | **12 cores / 24 threads min**, >= 2.8 GHz base (AMD Gen 3+ / Intel Ice Lake+, SHA + AVX2; AVX-512 helpful) | **256 GB+ ECC RAM** (512 GB motherboard capacity suggested) | **>= 2.5–3 TB enterprise PCIe Gen3 x4+ NVMe** (high TBW; isolated drives: Accounts >= 1 TB, Ledger >= 1 TB, Snapshots >= 500 GB, OS >= 500 GB) | **1 Gbps min / 2–10 Gbps symmetric rec**, public IPv4 | Linux x86_64 | `47 MiB` (`agave-validator` 4.0.1 binary) | Dedicated bare-metal server (~\$400–\$900/mo) |
| **Agave RPC Node** (`anza-xyz/agave`) | Full state + secondary account indexes (`getProgramAccounts`, etc.) | **16 cores / 32 threads min**, >= 2.8 GHz base (SHA + AVX2) | **512 GB–1 TB+ ECC RAM** (required for full in-memory account indexes) | **>= 3–4+ TB enterprise PCIe Gen4 NVMe** (high TBW; separate Accounts, Ledger, Snapshots, OS) | **10 Gbps+ symmetric**, unmetered egress, public IPv4 | Linux x86_64 | `47 MiB` (`agave-validator` 4.0.1 binary) | High-memory bare-metal server (~\$800–\$1,800+/mo) |
| **Firedancer / Frankendancer** (`firedancer-io/firedancer`) | C tile-based high-performance validator | **24 physical cores min** (> 2.8 GHz); **32 physical cores rec** (> 3 GHz, **AVX-512**) with per-tile core pinning | **256 GB min / 512 GB ECC rec** (high-speed DDR5 ECC in production) | **2 TB+ enterprise PCIe Gen3/Gen4 NVMe** (high TBW; isolated OS, Ledger, Accounts) | **1 Gbps min / 10 Gbps+ symmetric rec** + XDP-capable NIC | Linux kernel >= 4.18 (Ubuntu 22.04/24.04 LTS, GCC 10+, built from source) | Source-tuned native tiles | Bare-metal server with XDP NIC (~\$600–\$1,500+/mo) |

## Measured `solana-light` Resource Footprint

All `solana-light` measurements below were captured directly on Apple Silicon (`arm64`, macOS `27.0.1`) using the stripped release binary `target/release/solana-light` (`6,398,352 bytes` / `6.10 MiB`):

| Run Mode | Command & Window | Live Peers | Resident Memory (RSS) | CPU Usage | Disk Writes |
| --- | --- | --- | --- | --- | --- |
| **Mainnet pure UDP Gossip daemon** | `solana-light --cluster mainnet --rpc "" --ws "" serve --bind 127.0.0.1:28896` (`10 s` window) | `3,769` Mainnet-Beta validators (`shred_version: 50093`) | **`19,760 KB` (`19.3 MiB`)** | `14.1%` of 1 core (burst) / `< 1%` idle | `0 bytes` |
| **Mainnet full daemon (Gossip + HTTPS RPC + WSS + cache)** | `solana-light --cluster mainnet serve --bind 127.0.0.1:28897` + live `getBalance` at slot `481,161,091` (`10 s` window) | `3,767` Mainnet-Beta validators + `47` WSS `slotSubscribe` ticks | **`37,504 KB` (`36.6 MiB`)** | `11.7%` of 1 core | `0 bytes` |
| **Localnet full daemon (`solana-test-validator 3.0.15`)** | `solana-light --cluster localnet serve --bind 127.0.0.1:28890` + cold & warm `getBalance` (`~5 s` window) | `1` local validator (`shred_version: 13359`) + `5` WSS ticks | **`51,280 KB` (`50.1 MiB`)** | `< 2%` of 1 core | `0 bytes` |

### Why RAM Scales Cleanly With Cache Size

`solana-light` holds three bounded in-memory structures:
1. **`ClusterTable` (Gossip peers)**: ~`4,000` mainnet `ContactInfo` entries occupy **~2–4 MiB**.
2. **Account LRU cache**: Default cap `16,384` entries (`ReadConfig::max_cache_entries`). Typical SPL/System accounts (`165–512 B`) use **~10–20 MiB** at full occupancy; large program/AMM state accounts (e.g. `10 KB` each) use **~160 MiB** when full.
3. **QUIC + HTTP/2 connection pools**: Pre-warmed mTLS QUIC sessions for upcoming leaders (default `fanout = 4`) plus pooled HTTP/2 keep-alive connections occupy **~5–15 MiB**.

## Recommended Hardware Sizing for `solana-light`

| Deployment Tier | Target Workload | CPU | RAM | Disk | Network |
| --- | --- | --- | --- | --- | --- |
| **Minimal / Edge** | CLI queries, bot sidecar, Raspberry Pi, single-app proxy | 1 vCPU (arm64 or x86_64) | 64–128 MB | 10 MB | 5 Mbps (or `--no-gossip` behind strict NAT) |
| **Standard Service (Recommended)** | Drop-in `solana-light serve` proxy for dApps, trading bots, or indexers (100–5,000 req/s warm) | 2 vCPU | 256–512 MB | 20 MB | 50–100 Mbps, outbound UDP allowed |
| **High-Throughput Read/Write Gateway** | Multi-tenant proxy with 64K+ cached accounts, 3+ hedged RPC upstreams, staked `--identity` SWQoS QUIC fanout | 4 vCPU | 1–2 GB | 50 MB (logs only) | 1 Gbps low-latency near validator region (e.g. Frankfurt, Amsterdam, NY, Tokyo) |

## What You Trade Off vs Running a Full Validator / RPC Node

| Capability | `solana-light` | Agave / Firedancer / Sig / Mithril |
| --- | --- | --- |
| Direct leader transaction submission (mTLS QUIC) | Yes (current + next `K` leaders, optional staked `--identity`) | Yes |
| Live P2P cluster topology (UDP Gossip) | Yes (`3,700+` Mainnet peers in `< 10 s`, zero RPC) | Yes |
| Raw Merkle shred download + FEC + PoH blockhash | Yes (via UDP `ServeRepair`) | Yes (plus Turbine streaming) |
| Low-latency cached/coalesced/hedged account reads | Yes (`0–2 us` warm hits, `12x` batch coalescing) | Local disk/RAM reads (no external RPC) |
| Full SVM execution & trustless state verification | **No** (reads depend on configured / Gossip RPC backends) | **Yes** |
| Heavy secondary indexes (`getProgramAccounts`, full history) | Forwarded to upstream RPCs | **Yes** (Agave RPC w/ 512 GB+ RAM) |
| Consensus voting & block production | **No** | **Yes** (Validators) |

## Primary Sources

- **Anza Agave Validator & RPC Hardware Requirements**: `docs.anza.xyz` (`operations/requirements`) — 12c/24t + 256 GB ECC (validator), 16c/32t + 512 GB ECC (RPC), isolated enterprise PCIe Gen3 x4+ NVMe drives (`Accounts >= 1 TB`, `Ledger >= 1 TB`, `Snapshots >= 500 GB`, `OS >= 500 GB`), 1–10 Gbps symmetric.
- **Firedancer / Frankendancer Official Docs**: `docs.firedancer.io` — 24-core >2.8 GHz / 256 GB RAM / 2 TB PCIe Gen3 NVMe minimum; 32-core >3 GHz AVX-512 / 512 GB ECC RAM / 1+ Gbps XDP NIC recommended; Linux kernel >= 4.18.
- **Mithril Official Repository**: `github.com/Overclock-Validator/mithril` — Ubuntu 24.04 LTS, high-clock >= 3.5 GHz CPU (tested on 6-core AMD Ryzen 5 7640HS), 16 GB+ RAM, >= 1 TB PCIe 4.0 NVMe (2 NVMe drives preferred).
- **Sig Official Repository & Docs**: `github.com/Syndica/sig` — Zig multi-process shared-memory validator; demonstrated < 32 GB RAM for snapshot + index build; production mainnet validator/RPC nodes align with 12–24+ cores, 256–512 GB ECC RAM, dual enterprise NVMe, and 10 Gbps networking.
- **Local binary size measurements (macOS `27.0.1` `arm64`)**: `solana-light` (`6.10 MiB`), `solana` 3.0.15 (`23 MiB`), `agave-validator` 4.0.1 (`47 MiB`), `solana-test-validator` 3.0.15 (`58 MiB`).
