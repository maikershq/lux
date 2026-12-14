<p>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/brand/logo/lux-lockup.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/brand/logo/lux-lockup-on-light.svg">
    <img alt="lux" src="assets/brand/logo/lux-lockup-on-light.svg" height="54">
  </picture>
</p>

**Light as light.** *Solana without the weight.*

[![CI](https://github.com/maikershq/lux/actions/workflows/ci.yml/badge.svg)](https://github.com/maikershq/lux/actions/workflows/ci.yml) ![Rust 1.88+](https://img.shields.io/badge/rust-1.88%2B-orange) ![Binary 7.03 MiB](https://img.shields.io/badge/release%20binary-7.03%20MiB-blue) ![License MIT/Apache-2.0](https://img.shields.io/badge/license-MIT%20%2F%20Apache--2.0-lightgrey) ![Status Mainnet Validated](https://img.shields.io/badge/status-mainnet%20validated-brightgreen)

A **7.03 MiB** pure-Rust Solana hybrid light client and drop-in JSON-RPC sidecar: native UDP Gossip, Alpenglow BLS12-381 shred verification, SIEVE-cached/hedged reads with zero-provider `--p2p-pool`, and pre-warmed direct leader mTLS QUIC writes.

## Capabilities

- **Read engine**: `12x` micro-batch coalescing, `base64+zstd` wire compression, NSDI'24 **SIEVE** byte-weighted cache (`Arc<AccountData>`, local `dataSlice`/`getBalance`, $O(1)$ WS invalidation), local `jsonParsed` (SPL Token / Token-2022, Nonce, AddressLookupTable), adaptive p90 tail hedging, and `--p2p-pool --quorum N` anti-spoof reads with PARP equivocation slashing.
- **Native P2P & Alpenglow**: Eclipse-resistant `/24`-diverse UDP Gossip spy (`4 MiB` buffers, `recv_burst`, batch Ed25519), striped `ServeRepair` + passive UDP multicast shreds (`MulticastShredListener`), `simd-accel` $GF(2^8)$ FEC, `BlockComponent` decoding, and epoch-cached BLS12-381 `BlockFinalizationCert` verification.
- **Direct leader writes**: Agave `tpu-client-next`-tuned mTLS QUIC (`ALPN = "solana-tpu"`, `send_fairness(false)`, `128 * 1_232` initial cwnd), calibrated local `SlotClock`, `1.2 s` leader pre-warming, Legacy/v0/`SIMD-0742` 8 KiB TxV1, WS `signatureSubscribe` + `150 ms` fallback, and optional staked `--identity` SWQoS.
- **Zero Agave bloat**: Standalone Rust wire crates (`lux-wire` + direct `blst`) — no `solana-runtime`, `solana-ledger`, or `rocksdb`.

## Benchmarks

Measured on Apple M4 Max (`rustc 1.99.1`) against live Mainnet-Beta and Agave `3.0.15` ([full benchmark report](docs/stories/01a271dc5f8b7a05-benchmark-report.md)).

| Benchmark | Measured Result | Scope |
| --- | --- | --- |
| Release binary | **`7.03 MiB`** (`7,370,800 B`) | `cargo build --release --bin lux` (stripped, `lto = "thin"`) |
| Mainnet `--p2p-pool --quorum 2` HTTP proxy | `42.93 ms` cold, **`0.13–0.17 ms`** warm p50, **`5,325.9 req/s`** burst | `lux serve` (`3,786` peers, `0` RPCs across `453` warm reqs) |
| Mainnet UDP shreds + BLS12-381 proof | **`856.4 ms`** cold CLI (`352` shreds -> `248` txs, `411` vals / `81.49%` stake) | Live Mainnet slot `481,241,938` (`shreds --verify-cert`) |
| Pre-warmed direct mTLS QUIC transfers | **`0 ms`** handshake, **`< 1 ms`** write, `313 ms` min / `463 ms` p50 confirm | `5/5` WS confirmed, `0` RPC fallback (Agave `3.0.15`) |
| Release hot-path microbenchmarks | `3.9 ns` TxV1 sig (`90.9x`), `0.61 ms` 500-val BLS (`36.4x`), `510.2 MiB/s` FEC, `84 ns` SIEVE (`11.90M ops/s`), `1.76x` batch Ed25519 | `cargo run --release -p lux-cli --example bench_suite` |

## Quick Start

Requires Rust `1.88+`.

```bash
cargo build --release --bin lux

# Drop-in local JSON-RPC proxy + direct leader QUIC writer (zero paid RPC)
./target/release/lux --cluster mainnet --p2p-pool --quorum 2 serve --bind 127.0.0.1:8890

# Pure UDP Mainnet Gossip discovery (zero RPC calls)
./target/release/lux --cluster mainnet --rpc "" --ws "" gossip --wait-secs 5 --limit 10

# Pure UDP Alpenglow shred download + FEC + BLS12-381 finality check
./target/release/lux --cluster mainnet --ws "" shreds <RECENT_SLOT> --verify-cert

# Direct current-leader SOL transfer over mTLS QUIC (TxV1)
./target/release/lux --cluster mainnet transfer --keypair ./payer.json --to <PUBKEY> --lamports 1500000
```

`lux serve` exposes `POST /` (drop-in Solana JSON-RPC for `@solana/kit`, `web3.js`, `solana-cli`), `GET /health`, `GET /metrics`, `GET /v1/peers`, `GET /v1/leaders`, `GET /v1/accounts/{pubkey}`, and `POST /v1/send`. Key flags: `--p2p-pool`, `--quorum <N>`, `--rpc <URL>` (repeatable), `--ws <URL>`, `--no-gossip`, `--identity <KEYPAIR_JSON>`, `--fanout <N>`, `--rpc-fallback`.

## Lux vs Other Maintained Solana Clients

Full breakdown in [Hardware Comparison](docs/01a27155f12f7e64-hardware-requirements-comparison.md) and [Landscape Audit](docs/01a27139aa9a7f86-solana-light-client-landscape.md).

| Client | Class / Lang | Hardware (CPU / RAM / Disk) | Trust Model |
| --- | --- | --- | --- |
| **`lux`** | Hybrid light client + RPC sidecar (Rust) | **1 vCPU / 64–256 MB / 0 B disk I/O** | BLS block finality + `--quorum N` reads |
| **Mithril** | Home verifying full node (Go) | 6+ cores >= 3.5 GHz / 16 GB+ / >= 1 TB NVMe | Full SVM replay |
| **Sig** | Read/RPC validator (Zig) | 12–24+ cores / 32–512 GB / 2–4 TB NVMe | Full SVM replay |
| **Agave / Jito** | Reference validator & full RPC (Rust) | 12–16c / 256 GB–1 TB ECC / 2.5–4 TB NVMe | Full SVM replay |
| **Firedancer** | Tile-based validator (C) | 24–32c AVX-512 / 256–512 GB ECC / 2 TB+ NVMe + XDP | Full SVM replay |

## Workspace

| Crate | Scope |
| --- | --- |
| `lux-wire` | Pure-Rust Solana wire codecs (Gossip CRDS, Repair, Merkle shreds + `simd-accel` FEC, TxV1, `blst` BLS12-381, Ed25519 X.509) |
| `lux-p2p` | `/24`-diverse UDP Gossip spy, `ip_echo` auto-discovery, `ServeRepair` & passive multicast shred assembly |
| `lux-read` | Coalesced `base64+zstd` read engine, NSDI'24 SIEVE cache, WS invalidation, adaptive hedging & PARP quorum |
| `lux-tpu` | Epoch leader tracker, local `SlotClock`, pre-warmed mTLS QUIC pool, direct leader writer |
| `lux-client` | Unified `LuxClient` async facade, cluster presets, and `--p2p-pool` prober |
| `lux-cli` | Single `lux` binary (CLI + Axum JSON-RPC/REST proxy + local `jsonParsed` decoders) |

## Protocol Limits

- **No single-account state proof**: Solana's `SIMD-0215` Accounts Lattice Hash cannot prove individual account bytes; `lux` cryptographically verifies block finality (BLS12-381) and mitigates RPC trust via `--quorum N` + PARP equivocation slashing.
- **Leader schedules**: Fetched once per ~2-day epoch (`getLeaderSchedule`) since Gossip omits epoch stake weights.
- **SWQoS on mainnet**: Pass a staked `--identity` keypair under congestion, or combine `--fanout 4` with `--rpc-fallback`.

## Documentation

[Docs Index](docs/index.md) · [Architecture Spec](docs/specs/01a270f9d05b7bde-architecture-and-protocol.md) · [Frontier Optimizations Spec](docs/specs/01a271d18a4f7b02-frontier-optimizations.md) · [Benchmark Report](docs/stories/01a271dc5f8b7a05-benchmark-report.md) · [Hardware Comparison](docs/01a27155f12f7e64-hardware-requirements-comparison.md) · [Landscape Audit](docs/01a27139aa9a7f86-solana-light-client-landscape.md) · [Brand Identity](docs/01a271c49e8a7012-brand-identity.md) · [Decisions](docs/decisions.md)
