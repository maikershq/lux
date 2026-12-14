<p>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/brand/logo/lux-lockup.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/brand/logo/lux-lockup-on-light.svg">
    <img alt="lux" src="assets/brand/logo/lux-lockup-on-light.svg" height="54">
  </picture>
</p>

**Light as light.** *Solana without the weight.*

![Rust 1.88+](https://img.shields.io/badge/rust-1.88%2B-orange) ![Binary 7.03 MiB](https://img.shields.io/badge/release%20binary-7.03%20MiB-blue) ![License MIT/Apache-2.0](https://img.shields.io/badge/license-MIT%20%2F%20Apache--2.0-lightgrey) ![Status Validated](https://img.shields.io/badge/status-mainnet%20validated-brightgreen)

Super-light Solana client in Rust optimized for low-latency, low-bandwidth data reads, with native UDP Gossip + Repair/Shred capabilities and direct current-leader mTLS QUIC transaction writes.

## Why lux

- **Zero Agave monolith bloat**: Pure Rust wire codecs (`lux-wire`, plus direct `blst` for BLS12-381) instead of pulling `solana-runtime`, `solana-ledger`, `solana-gossip`, `solana-client`, or `rocksdb`. Ships as a single **7.03 MiB** stripped release binary supporting Legacy, v0, and `SIMD-0385` / `SIMD-0742` Transaction V1 (`0x81`, inline priority fee/CU config, up to `8,192` bytes, zero-copy signature extraction).
- **Zero-provider Gossip Swarm (`--p2p-pool`) + Anti-Spoof Quorum (`--quorum N`)**: Optionally runs with zero hardcoded or paid RPC URLs by discovering open validator `rpc`/`rpc_pubsub` peers from UDP Gossip (SSRF-filtered to globally routable IPs), actively probing `getMultipleAccounts(base64+zstd)` capability and tip freshness (`<= 32` slots lag), load-spreading across healthy peers, and cross-verifying account state and `getVatActiveSetRankMap` across `N` independent validators with PARP equivocation slashing.
- **Read-optimized data plane**: Micro-batch request coalescing (`getAccountInfo` -> `getMultipleAccounts`), automatic `base64+zstd` wire compression, local `jsonParsed` decoding (SPL Token / Token-2022, System Nonce, AddressLookupTable) and cached `base64+zstd` proxy passthrough, zero-byte balance reads (`dataSlice {0, 0}`), lock-free-hit NSDI'24 **SIEVE** byte-weighted caching (`Arc<AccountData>`, local slice serving, $O(1)$ WS pubkey invalidation), and pre-serialized `Bytes` adaptive p90 tail-hedged routing (`<= 10%` hedge budget).
- **Native P2P control and Alpenglow BLS-verified shred plane**: Eclipse-resistant `/24`-diverse UDP Gossip CRDS spy (`4 MiB` tuned UDP buffers, `recv_burst`, batch Ed25519 CRDS verification, TCP `ip_echo` `shred_version` discovery, Agave `3.0.x`–`5.0` & Firedancer compatible), multi-peer striped UDP `serve_repair` + passive DoubleZero/TVU UDP multicast shred ingestion (`MulticastShredListener`), per-FEC `chained_merkle_root` consistency checks, cached `simd-accel` $GF(2^8)$ Reed-Solomon FEC recovery, Agave 4.x `BlockComponent` decoding, and epoch-cached BLS12-381 `BlockFinalizationCert` verification (aggregate-PK subtraction + shared pairing).
- **Direct current-leader writes**: Agave `tpu-client-next`-tuned mTLS QUIC (`quinn` + `rustls` RFC 8410 Ed25519 self-signed X.509 cert, ALPN `solana-tpu`, `send_fairness(false)`, `128 * 1_232` initial cwnd, zero-copy `write_chunk`), zero-HTTP-RTT calibrated local `SlotClock` (`SIMD-0525` compatible), continuous `1.2 s` background leader pre-warming, WS `signatureSubscribe` raced against `150 ms` fallback polling, optional staked `--identity` keypair for SWQoS, and optional `tpu_forwards_quic` or RPC fallback.

## Measured Performance and Footprint

Measured on Apple Silicon (`arm64`, macOS `27.0.1`) against `solana-test-validator 3.0.15` (Agave) and live Solana Mainnet-Beta Gossip using the stripped release binary (`target/release/lux`). Full methodology and raw logs are recorded in [Bootstrap and live validation](docs/stories/01a270f9d05d7216-bootstrap-and-live-validation.md).

| Metric | Measured Value | Scope |
| --- | --- | --- |
| Release binary size | `7,370,800 bytes` (`7.03 MiB`) | `cargo build --release --bin lux` (`lto = "thin"`, `strip = "symbols"`, includes `blst`, `simd-accel` RS, batch Ed25519, SIEVE, multicast) |
| Live Mainnet Alpenglow shreds + BLS proof | **`856.4 ms`** cold CLI (`352` shreds -> `237` entries -> `248` txs, `cert_verified: true`, `411` validators, `81.49%` stake) | Live Mainnet slot `481,241,938` (`shreds --verify-cert`, `EpochBlsKeyset` `0.61 ms` microbench / `36.4x` speedup) |
| Live Mainnet `--p2p-pool --quorum 2` HTTP proxy | `42.93 ms` cold, **`0.129–0.173 ms`** warm p50, **`5,325.9 req/s`** burst (`0` RPCs across `453` warm reqs) | `lux serve --p2p-pool --quorum 2` (`3,786` peers, `8` probed RPCs, `9` pre-warmed QUIC conns, USDC `base64`/`base64+zstd`/`jsonParsed`/`getTokenSupply`/`getBalance`) |
| Pre-warmed direct mTLS QUIC transfers (`5/5` WS) | **`handshake_ms = 0`**, **`write_ms = 0`**, `min = 313 ms` / `p50 = 463 ms` confirm | `bench_suite --localnet` against Agave `3.0.15` (`used_rpc_fallback: false`, `confirmed_via_ws: 5/5`) |
| Release hot-path microbenchmarks (`M4 Max`) | `3.9 ns` TxV1 sig (`90.9x`), `0.61 ms` 500-val BLS (`36.4x`), `510.2 MiB/s` FEC, `84 ns` SIEVE (`11.90M ops/s`), `1.76x` batch Ed25519 | `cargo run --release -p lux-cli --example bench_suite` (full tables in [Benchmark Report](docs/stories/01a271dc5f8b7a05-benchmark-report.md)) |
| Live Mainnet `--p2p-pool` daemon RSS | `24,992 KB` (`24.4 MiB`) | `3,770` Gossip peers + `5` probed open RPCs (`36.88 ms` fastest) + `4` live QUIC leader sessions + `--quorum 2` |
| Pure UDP Mainnet-Beta Gossip | `1,009` peers in `5 s` (`3,769` in `10 s`) | Zero RPC calls (`--cluster mainnet --rpc "" --ws ""`) |
| Pure UDP Mainnet Alpenglow shreds | `832` shreds -> `522` entries -> `530` txs -> exact PoH match | Live Mainnet slot `481,166,326` (`--rpc "" --ws "" shreds`), matched `getBlock` `blockhash` + `parentSlot` + `BlockFooterV1` |
| Direct mTLS QUIC transfer | Confirmed in `404 ms` | `used_rpc_fallback: false`, delivered to `tpu_quic` + `tpu_forwards_quic` (localnet Agave `3.0.15`) |
| Cold coalesced read (12 concurrent accounts) | `4.52 ms`, `1` batch (`12.0` req/batch) | `lux bench` (12 accounts, `base64+zstd` `getMultipleAccounts`) |
| Warm cached reads (200 iterations) | `0` RPC calls, `p50 = 0 us`, `p99 = 2 us` | `lux bench --iterations 200` (`94.34%` combined hit rate) |

## Hardware Requirements vs Current Solana Clients

`lux` runs on a single core and under `64 MB` RAM with zero persistent disk writes (unlike full validators that replay AccountsDB on enterprise NVMe). Full sizing tiers, live measurements, and sources are in [Hardware Requirements Comparison](docs/01a27155f12f7e64-hardware-requirements-comparison.md).

| Client | Role | CPU | RAM | Disk | Network |
| --- | --- | --- | --- | --- | --- |
| **`lux`** | Hybrid light client (Gossip + Repair shreds + cached/hedged reads + direct QUIC TPU writes) | **1 vCPU** (x86_64 or arm64) | **64–256 MB** (`19.3–50.1 MiB` measured) | **10 MB** (`0 B/s` ledger I/O) | 1–10 Mbps (NAT-friendly) |
| **Mithril** | Go verifying full node | 6+ cores (>= 3.5 GHz, e.g. Zen 4) | 16 GB+ | >= 1 TB PCIe 4.0 NVMe (2 drives preferred) | 1 Gbps+ |
| **Sig** | Zig validator client | 12–24+ cores (>= 3.5 GHz) | < 32 GB (snapshot/index) / 256–512 GB ECC (mainnet) | 2 x 1–2 TB enterprise NVMe | 1–10 Gbps symmetric |
| **Agave Validator** | Rust consensus validator | 12c / 24t min (>= 2.8 GHz, SHA + AVX2) | 256 GB+ ECC | >= 2.5 TB isolated enterprise NVMe | 1–10 Gbps symmetric |
| **Agave RPC Node** | Full state + secondary indexes | 16c / 32t min (>= 2.8 GHz, SHA + AVX2) | 512 GB–1 TB+ ECC | >= 3–4 TB isolated enterprise NVMe | 10 Gbps+ symmetric |
| **Firedancer / Frankendancer** | C tile-based validator | 24c min / 32c rec (> 3 GHz, AVX-512) | 256 GB min / 512 GB ECC rec | 2 TB+ enterprise NVMe | 1–10 Gbps+ XDP NIC |

## Workspace Layout

| Crate | Responsibility |
| --- | --- |
| `crates/lux-wire` | Zero-bloat Solana wire codecs, Ed25519/SHA-256 primitives, Gossip CRDS, Repair, Merkle Shred + Reed-Solomon FEC + Entry/Tx decoding, RFC 8410 Ed25519 X.509 DER cert generator |
| `crates/lux-p2p` | UDP Gossip spy (`ClusterTable`, TCP `ip_echo` auto-discovery, SSRF-safe public RPC filtering) and UDP `serve_repair` shred fetcher + slot assembler |
| `crates/lux-read` | Coalesced, `base64+zstd`-compressed, sliced, slot-cached, WS-invalidated, EWMA-hedged data read engine |
| `crates/lux-tpu` | Epoch leader schedule tracker, pre-warmed mTLS QUIC TPU connection pool, and direct leader writer |
| `crates/lux-client` | Unified `LuxClient` async facade with `localnet`/`devnet`/`testnet`/`mainnet` presets and NAT fallback |
| `crates/lux-cli` | Single binary (`lux`) providing CLI subcommands and a drop-in local HTTP/JSON-RPC proxy daemon |

## Build and Quick Start

Requires Rust `1.88+`.

```bash
# Build stripped release binary (~7.03 MiB)
cargo build --release --bin lux

# Run full workspace tests and lint checks
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

### CLI Examples

```bash
# Pure UDP Gossip discovery on Mainnet-Beta (zero RPC calls, no API key)
./target/release/lux --cluster mainnet --rpc "" --ws "" gossip --wait-secs 5 --limit 10

# Zero-provider Mainnet reads using probed Gossip validator RPC swarm + 2-validator anti-spoof quorum
./target/release/lux --cluster mainnet --p2p-pool balance 11111111111111111111111111111111
./target/release/lux --cluster mainnet --p2p-pool --quorum 2 account TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA --offset 0 --length 32

# Zero-provider drop-in local JSON-RPC proxy + direct Mainnet leader QUIC writer
./target/release/lux --cluster mainnet --p2p-pool --quorum 2 serve --bind 127.0.0.1:8890

# Pure UDP Mainnet Alpenglow Merkle shred download + FEC + cryptographic BLS12-381 finality check
./target/release/lux --cluster mainnet --rpc "" --ws "" shreds <RECENT_SLOT> --timeout-secs 15
./target/release/lux --cluster mainnet --ws "" shreds <RECENT_SLOT> --verify-cert --timeout-secs 15

# Inspect upcoming leaders and their resolved TPU QUIC sockets
./target/release/lux --cluster localnet leaders --fanout 4

# Zero-RPC Merkle shred download + FEC recovery + PoH blockhash verification
./target/release/lux --cluster localnet --rpc "" --ws "" shreds 42

# Zero-byte SOL balance read (dataSlice {0, 0}) and sliced account read
./target/release/lux --cluster localnet balance <PUBKEY>
./target/release/lux --cluster localnet account <PUBKEY> --offset 0 --length 64

# Send a native SOL transfer directly to the current leader over mTLS QUIC (TxV1 w/ inline priority fee on mainnet, Legacy default on localnet)
./target/release/lux --cluster mainnet transfer \
  --keypair ./payer.json \
  --to <RECIPIENT_PUBKEY> \
  --lamports 1500000 \
  --tx-version v1 \
  --priority-fee-lamports 5000 \
  --compute-unit-limit 1000

# Benchmark concurrent cold coalescing vs warm cache latency
./target/release/lux --cluster localnet bench \
  --account <PUBKEY_1> \
  --account <PUBKEY_2> \
  --iterations 200
```

Global flags support `--p2p-pool` (zero-provider Gossip RPC/WS swarm), `--quorum <N>` (multi-validator anti-spoof consensus), multiple `--rpc <URL>` endpoints (for EWMA load-spreading and tail hedging), `--ws <URL>`, `--gossip <HOST:PORT>`, `--no-gossip` (strict NAT/firewall mode), `--discover-rpcs`, `--identity <KEYPAIR_JSON>` (for staked SWQoS QUIC priority), `--fanout <N>`, and `--rpc-fallback`.

### Local HTTP and Drop-In JSON-RPC Proxy Daemon

Run `lux serve` and point any existing Solana SDK (`@solana/web3.js`, `solana-cli`, wallets, bots) at `http://127.0.0.1:8890`:

```bash
./target/release/lux --cluster mainnet \
  --rpc https://api.mainnet-beta.solana.com \
  --rpc https://your-backup-rpc.example \
  serve --bind 127.0.0.1:8890
```

| Endpoint | Behavior |
| --- | --- |
| `POST /` | Drop-in Solana JSON-RPC proxy: accelerates `getAccountInfo`, `getMultipleAccounts`, `getBalance`, `getSlot`, `getLatestBlockhash` through the coalesced/cached/hedged engine; routes `sendTransaction` directly over leader mTLS QUIC; forwards all other methods through the hedged router |
| `GET /health` | Live gossip peer count, `shred_version`, active QUIC connections, TPU identity, cache hit rate, WS updates, and per-endpoint EWMA health |
| `GET /metrics` | Read-engine counters (`cache_hits`, `cache_misses`, `coalesced_batches`, `avg_batch_size`, `hedged_wins`, `ws_slot_updates`) |
| `GET /v1/peers` | Live `ClusterTable` peers with `tpu_quic`, `serve_repair`, `tvu`, and `version` |
| `GET /v1/leaders?fanout=4` | Current slot and upcoming leaders with resolved TPU QUIC addresses |
| `GET /v1/accounts/{pubkey}?offset=0&length=64` | Sliced, cached account read |
| `POST /v1/send` | Submit `{"txBase64":"...","confirm":true}` directly to the current leader over mTLS QUIC |

### Rust Library Usage

```rust
use std::time::Duration;
use lux_client::{ClusterPreset, Commitment, LuxConfig, Pubkey, ReadOptions, LuxClient};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cfg = LuxConfig::from_preset(ClusterPreset::Localnet);
    let client = LuxClient::connect(cfg).await?;

    let pubkey: Pubkey = "11111111111111111111111111111111".parse()?;
    let (lamports, slot) = client.get_balance(pubkey, Commitment::Confirmed).await?;
    println!("slot={slot} lamports={lamports}");

    let (_account, _slot) = client.get_account(pubkey, ReadOptions::default()).await?;
    let _ = client.wait_for_gossip_peers(1, Duration::from_secs(3)).await;
    client.shutdown();
    Ok(())
}
```

## Protocol Boundaries

`lux` is explicit about Solana's protocol constraints (detailed in [Solana light client landscape audit](docs/01a27139aa9a7f86-solana-light-client-landscape.md)):

- **No compact single-account state proof**: Solana replaced Merkle state roots with `SIMD-0215` (Accounts Lattice Hash) and removed Accounts Delta Hash in `SIMD-0223`, so live tip account reads still rely on RPC backends (mitigated via EWMA multi-endpoint hedging).
- **Leader schedules require one RPC call per epoch**: Gossip carries validator network sockets (`tpu_quic`, `serve_repair`) but not epoch stake weights; `lux` fetches `getLeaderSchedule` once per ~2-day epoch.
- **Unstaked SWQoS contention on mainnet**: Passing a staked `--identity` keypair improves direct QUIC landing rates under congestion; otherwise pair leader fanout (`--fanout 4`) with `--rpc-fallback`.

## Documentation

- [Documentation Index](docs/index.md)
- [Architecture and Protocol Spec](docs/specs/01a270f9d05b7bde-architecture-and-protocol.md) (with PlantUML system context, read pipeline, and leader write diagrams)
- [Zero-Provider P2P Pool and Mainnet Shreds Spec](docs/specs/01a2715cd15c7328-zero-provider-p2p-pool-and-mainnet-shreds.md)
- [Agave v4.5 TxV1, Alpenglow BLS Verification, and Fast Confirm Spec](docs/specs/01a2717e432870f9-txv1-alpenglow-bls-and-fast-confirm.md)
- [Frontier Optimizations Spec (Phases 1–3)](docs/specs/01a271d18a4f7b02-frontier-optimizations.md)
- [Hardware Requirements vs Current Solana Clients](docs/01a27155f12f7e64-hardware-requirements-comparison.md)
- [Bootstrap and Live Validation Story](docs/stories/01a270f9d05d7216-bootstrap-and-live-validation.md)
- [Live Mainnet `--p2p-pool` and Alpenglow Shreds Validation Story](docs/stories/01a271683fd470b9-mainnet-p2p-pool-and-alpenglow-shreds.md)
- [Agave v4.5 TxV1 and Live Alpenglow BLS12-381 Finality Validation Story](docs/stories/01a271852bc17915-agave-v45-txv1-and-alpenglow-bls-verification.md)
- [Production Sidecar Rollout: Local `jsonParsed`, `429` Passthrough, and 7.97 MB Container](docs/stories/01a2719b8d2f74a3-production-sidecar-jsonparsed-and-429.md)
- [Frontier Optimizations Validation Story (Phases 1–3)](docs/stories/01a271d9e4c17a04-frontier-optimizations-validation.md)
- [Benchmark Report (Microbenchmarks + Live Mainnet + Localnet QUIC)](docs/stories/01a271dc5f8b7a05-benchmark-report.md)
- [Solana Light Client Landscape Audit (Dec 2026)](docs/01a27139aa9a7f86-solana-light-client-landscape.md)
- [Brand Identity Guidelines](docs/01a271c49e8a7012-brand-identity.md) (`assets/brand/` vector pack, tokens, 3x3 board, and `1280x640` social card)
- [Architecture Decision Log](docs/decisions.md)
