# solana-light

![Rust 1.88+](https://img.shields.io/badge/rust-1.88%2B-orange) ![Binary 6.10 MiB](https://img.shields.io/badge/release%20binary-6.10%20MiB-blue) ![License MIT/Apache-2.0](https://img.shields.io/badge/license-MIT%20%2F%20Apache--2.0-lightgrey) ![Status Validated](https://img.shields.io/badge/status-live%20validated-brightgreen)

Super-light Solana client in Rust optimized for low-latency, low-bandwidth data reads, with native UDP Gossip + Repair/Shred capabilities and direct current-leader mTLS QUIC transaction writes.

## Why solana-light

- **Zero Agave monolith bloat**: Pure Rust wire codecs (`solana-light-wire`, 57 crates) instead of pulling `solana-runtime`, `solana-ledger`, `solana-gossip`, `solana-client`, or `rocksdb`. Ships as a single **6.10 MiB** stripped release binary.
- **Read-optimized data plane**: Micro-batch request coalescing (`getAccountInfo` -> `getMultipleAccounts`), automatic `base64+zstd` wire compression, zero-byte balance reads (`dataSlice {0, 0}`), slot-aware bounded LRU caching with WebSocket (`slotSubscribe`/`accountSubscribe`) invalidation, and EWMA latency-scored, circuit-broken, tail-hedged routing across configured and Gossip-discovered public RPC peers (with SSRF IP filtering).
- **Native P2P control and shred plane**: Live UDP Gossip CRDS spy with automatic TCP `ip_echo` `shred_version` discovery (`ContactInfo` v2, `SnapshotHashes`, `tpu_quic`, `serve_repair`, and public RPC discovery — compatible with both Agave `3.0.x` and `4.x`/Alpenglow) plus UDP `serve_repair` Merkle shred fetching, Reed-Solomon FEC recovery, and PoH blockhash / `VersionedTransaction` decoding.
- **Direct current-leader writes**: Pre-warmed mTLS QUIC (`quinn` + `rustls` RFC 8410 Ed25519 self-signed X.509 cert, ALPN `solana-tpu`) streaming transactions straight to the current and upcoming leaders (`tpu_quic`), with parallel leader-rotation fanout, optional staked `--identity` keypair support for SWQoS, and optional `tpu_forwards_quic` or RPC fallback.

## Measured Performance and Footprint

Measured on Apple Silicon (`arm64`, macOS `27.0.1`) against `solana-test-validator 3.0.15` (Agave) and live Solana Mainnet-Beta Gossip using the stripped release binary (`target/release/solana-light`). Full methodology and raw logs are recorded in [Bootstrap and live validation](docs/stories/01a270f9d05d7216-bootstrap-and-live-validation.md).

| Metric | Measured Value | Scope |
| --- | --- | --- |
| Release binary size | `6,398,352 bytes` (`6.10 MiB`) | `cargo build --release --bin solana-light` (`lto = "thin"`, `strip = "symbols"`) |
| Live daemon RSS | `19.3 MiB` (UDP Gossip) / `36.6–50.1 MiB` (full proxy) | `solana-light serve` on Mainnet-Beta (`3,767` peers + WSS) and localnet |
| Pure UDP Mainnet-Beta Gossip | `1,009` peers in `5 s` (`3,769` in `10 s`) | Zero RPC calls (`--cluster mainnet --rpc "" --ws ""`) |
| Pure UDP `ServeRepair` shreds | `96` shreds -> `65` entries -> exact PoH match | Zero RPC calls (`shreds <slot>` matched RPC `getBlock` `blockhash`) |
| Direct mTLS QUIC transfer | Confirmed in `404 ms` | `used_rpc_fallback: false`, delivered to `tpu_quic` + `tpu_forwards_quic` |
| Cold coalesced read (12 concurrent accounts) | `4.52 ms`, `1` batch (`12.0` req/batch) | `solana-light bench` (12 accounts, `base64+zstd` `getMultipleAccounts`) |
| Warm cached reads (200 iterations) | `0` RPC calls, `p50 = 0 us`, `p99 = 2 us` | `solana-light bench --iterations 200` (`94.34%` combined hit rate) |

## Hardware Requirements vs Current Solana Clients

`solana-light` runs on a single core and under `64 MB` RAM with zero persistent disk writes (unlike full validators that replay AccountsDB on enterprise NVMe). Full sizing tiers, live measurements, and sources are in [Hardware Requirements Comparison](docs/01a27155f12f7e64-hardware-requirements-comparison.md).

| Client | Role | CPU | RAM | Disk | Network |
| --- | --- | --- | --- | --- | --- |
| **`solana-light`** | Hybrid light client (Gossip + Repair shreds + cached/hedged reads + direct QUIC TPU writes) | **1 vCPU** (x86_64 or arm64) | **64–256 MB** (`19.3–50.1 MiB` measured) | **10 MB** (`0 B/s` ledger I/O) | 1–10 Mbps (NAT-friendly) |
| **Mithril** | Go verifying full node | 6+ cores (>= 3.5 GHz, e.g. Zen 4) | 16 GB+ | >= 1 TB PCIe 4.0 NVMe (2 drives preferred) | 1 Gbps+ |
| **Sig** | Zig validator client | 12–24+ cores (>= 3.5 GHz) | < 32 GB (snapshot/index) / 256–512 GB ECC (mainnet) | 2 x 1–2 TB enterprise NVMe | 1–10 Gbps symmetric |
| **Agave Validator** | Rust consensus validator | 12c / 24t min (>= 2.8 GHz, SHA + AVX2) | 256 GB+ ECC | >= 2.5 TB isolated enterprise NVMe | 1–10 Gbps symmetric |
| **Agave RPC Node** | Full state + secondary indexes | 16c / 32t min (>= 2.8 GHz, SHA + AVX2) | 512 GB–1 TB+ ECC | >= 3–4 TB isolated enterprise NVMe | 10 Gbps+ symmetric |
| **Firedancer / Frankendancer** | C tile-based validator | 24c min / 32c rec (> 3 GHz, AVX-512) | 256 GB min / 512 GB ECC rec | 2 TB+ enterprise NVMe | 1–10 Gbps+ XDP NIC |

## Workspace Layout

| Crate | Responsibility |
| --- | --- |
| `crates/solana-light-wire` | Zero-bloat Solana wire codecs, Ed25519/SHA-256 primitives, Gossip CRDS, Repair, Merkle Shred + Reed-Solomon FEC + Entry/Tx decoding, RFC 8410 Ed25519 X.509 DER cert generator |
| `crates/solana-light-p2p` | UDP Gossip spy (`ClusterTable`, TCP `ip_echo` auto-discovery, SSRF-safe public RPC filtering) and UDP `serve_repair` shred fetcher + slot assembler |
| `crates/solana-light-read` | Coalesced, `base64+zstd`-compressed, sliced, slot-cached, WS-invalidated, EWMA-hedged data read engine |
| `crates/solana-light-tpu` | Epoch leader schedule tracker, pre-warmed mTLS QUIC TPU connection pool, and direct leader writer |
| `crates/solana-light-client` | Unified `SolanaLightClient` async facade with `localnet`/`devnet`/`testnet`/`mainnet` presets and NAT fallback |
| `crates/solana-light-cli` | Single binary (`solana-light`) providing CLI subcommands and a drop-in local HTTP/JSON-RPC proxy daemon |

## Build and Quick Start

Requires Rust `1.88+`.

```bash
# Build stripped release binary (~6.10 MiB)
cargo build --release --bin solana-light

# Run full workspace tests and lint checks
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

### CLI Examples

```bash
# Pure UDP Gossip discovery on Mainnet-Beta (zero RPC calls, no API key)
./target/release/solana-light --cluster mainnet --rpc "" --ws "" gossip --wait-secs 5 --limit 10

# Inspect upcoming leaders and their resolved TPU QUIC sockets
./target/release/solana-light --cluster localnet leaders --fanout 4

# Zero-RPC Merkle shred download + FEC recovery + PoH blockhash verification
./target/release/solana-light --cluster localnet --rpc "" --ws "" shreds 42

# Zero-byte SOL balance read (dataSlice {0, 0}) and sliced account read
./target/release/solana-light --cluster localnet balance <PUBKEY>
./target/release/solana-light --cluster localnet account <PUBKEY> --offset 0 --length 64

# Send a native SOL transfer directly to the current leader over mTLS QUIC (no RPC sendTransaction)
./target/release/solana-light --cluster localnet transfer \
  --keypair ./payer.json \
  --to <RECIPIENT_PUBKEY> \
  --lamports 1500000

# Benchmark concurrent cold coalescing vs warm cache latency
./target/release/solana-light --cluster localnet bench \
  --account <PUBKEY_1> \
  --account <PUBKEY_2> \
  --iterations 200
```

Global flags support multiple `--rpc <URL>` endpoints (for EWMA tail hedging), `--ws <URL>`, `--gossip <HOST:PORT>`, `--no-gossip` (strict NAT/firewall mode), `--discover-rpcs` (adds globally routable Gossip RPC peers), `--identity <KEYPAIR_JSON>` (for staked SWQoS QUIC priority), `--fanout <N>`, and `--rpc-fallback`.

### Local HTTP and Drop-In JSON-RPC Proxy Daemon

Run `solana-light serve` and point any existing Solana SDK (`@solana/web3.js`, `solana-cli`, wallets, bots) at `http://127.0.0.1:8890`:

```bash
./target/release/solana-light --cluster mainnet \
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
use solana_light_client::{ClusterPreset, Commitment, LightClientConfig, Pubkey, ReadOptions, SolanaLightClient};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cfg = LightClientConfig::from_preset(ClusterPreset::Localnet);
    let client = SolanaLightClient::connect(cfg).await?;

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

`solana-light` is explicit about Solana's protocol constraints (detailed in [Solana light client landscape audit](docs/01a27139aa9a7f86-solana-light-client-landscape.md)):

- **No compact single-account state proof**: Solana replaced Merkle state roots with `SIMD-0215` (Accounts Lattice Hash) and removed Accounts Delta Hash in `SIMD-0223`, so live tip account reads still rely on RPC backends (mitigated via EWMA multi-endpoint hedging).
- **Leader schedules require one RPC call per epoch**: Gossip carries validator network sockets (`tpu_quic`, `serve_repair`) but not epoch stake weights; `solana-light` fetches `getLeaderSchedule` once per ~2-day epoch.
- **Unstaked SWQoS contention on mainnet**: Passing a staked `--identity` keypair improves direct QUIC landing rates under congestion; otherwise pair leader fanout (`--fanout 4`) with `--rpc-fallback`.

## Documentation

- [Documentation Index](docs/index.md)
- [Architecture and Protocol Spec](docs/specs/01a270f9d05b7bde-architecture-and-protocol.md) (with PlantUML system context, read pipeline, and leader write diagrams)
- [Hardware Requirements vs Current Solana Clients](docs/01a27155f12f7e64-hardware-requirements-comparison.md)
- [Bootstrap and Live Validation Story](docs/stories/01a270f9d05d7216-bootstrap-and-live-validation.md)
- [Solana Light Client Landscape Audit (Dec 2026)](docs/01a27139aa9a7f86-solana-light-client-landscape.md)
- [Architecture Decision Log](docs/decisions.md)
