# solana-light

![Rust 1.88+](https://img.shields.io/badge/rust-1.88%2B-orange) ![License](https://img.shields.io/badge/license-MIT%20%2F%20Apache--2.0-blue) ![Status](https://img.shields.io/badge/status-active%20development-brightgreen)

Super-light Solana client in Rust optimized for low-latency, low-bandwidth data reads, with native UDP Gossip + Repair/Shred capabilities and direct current-leader TPU QUIC transaction writes.

## Why solana-light

- **Zero Agave monolith bloat**: Pure Rust wire codecs (`solana-light-wire`) instead of pulling `solana-runtime`, `solana-ledger`, `solana-gossip`, `solana-client`, or `rocksdb`.
- **Read-optimized data plane**: Micro-batch coalescing (`getAccountInfo` -> `getMultipleAccounts`), automatic `base64+zstd` wire compression, `dataSlice` projection, slot-aware in-memory LRU caching with WebSocket invalidation, and EWMA latency-scored multi-endpoint hedging across configured and Gossip-discovered public RPC peers.
- **Native P2P control & shred plane**: Live UDP Gossip CRDS spy (`ContactInfo` v2, `SnapshotHashes`, `tpu_quic` and public RPC discovery) plus UDP `serve_repair` Merkle shred fetching, Reed-Solomon FEC recovery, and PoH blockhash / raw transaction decoding.
- **Direct current-leader writes**: Pre-warmed mTLS QUIC (`quinn` + `rustls` Ed25519 self-signed X.509 cert, ALPN `solana-tpu`) streaming transactions straight to the current and upcoming leaders (`tpu_quic`), with leader-rotation fanout and optional `tpu_forwards_quic` / RPC fallback.

## Workspace Layout

| Crate | Responsibility |
| --- | --- |
| `crates/solana-light-wire` | Zero-bloat Solana wire codecs, crypto primitives, Gossip CRDS, Repair, Merkle Shred + FEC + Entry/Tx decoding, Ed25519 X.509 DER cert generator |
| `crates/solana-light-p2p` | UDP Gossip spy (`ClusterTable`) and UDP Repair/Shred fetcher + slot assembler |
| `crates/solana-light-read` | Coalesced, compressed, sliced, slot-cached, WS-invalidated, EWMA-hedged data read engine |
| `crates/solana-light-tpu` | Epoch leader schedule tracker, pre-warmed QUIC TPU pool, and direct leader writer |
| `crates/solana-light-client` | Unified `SolanaLightClient` facade with cluster presets and graceful NAT fallback |
| `crates/solana-light-cli` | Single static binary (`solana-light`) with CLI subcommands and local HTTP/JSON-RPC proxy daemon |

## Documentation

- [Documentation Index](docs/index.md)
- [Architecture and Protocol Spec](docs/specs/01a270f9d05b7bde-architecture-and-protocol.md)
- [Architecture Decision Log](docs/decisions.md)
