---
date: 2026-12-13
type: decisions
status: active
---

# Architecture Decision Log

## 2026-12-13 — Hybrid P2P + Read-Optimized Engine with Direct TPU QUIC Writes

- **Decision**: Implement `solana-light` as a hybrid Rust workspace combining native UDP Gossip + Repair/Shred P2P protocols, a read-optimized multi-source HTTP/2+zstd+WS caching/coalescing/hedging engine, and direct mTLS QUIC leader writes (`ALPN = "solana-tpu"`).
- **Evidence**:
  - Verified against Agave upstream (`anza-xyz/agave` `gossip/`, `core/src/repair/`, `shred/wire-format/`, `tls-utils/`) and Solana SIMD-0215 (Accounts Lattice Hash).
  - Solana has no compact single-account Merkle state proof (SIMD-0052 closed, SIMD-0064 stagnant, SIMD-0215 uses homomorphic lattice hashing); shreds contain only input transactions and PoH hashes, not post-execution account state.
  - Gossip runs in ~20–50 MB RAM without RPC keys and resolves validator `tpu_quic`, `tpu_forwards_quic`, `serve_repair`, and `rpc` addresses directly, while leader schedules still require epoch stake weights (1 small RPC call per 2-day epoch).
- **Rejected alternatives**:
  - *Pure P2P RPC-less light node*: Cannot serve live tip `getAccountInfo`, logs, or tx execution status without running a 256–512 GB SVM validator; unstaked Turbine leaves suffer high mainnet packet loss.
  - *Pure RPC-only SDK without P2P*: Misses live Gossip cluster topology, Gossip public-RPC discovery, and zero-RPC shred/PoH blockhash ingestion.
- **Reversal trigger**: If Solana activates a protocol-level compact account-inclusion proof SIMD or verifiable remote state commitment, add a native trustless state-proof verifier directly into `solana-light-p2p` / `solana-light-read`.

## 2026-12-13 — Zero-Bloat Pure Rust Wire Crates Instead of Agave Monolith Dependencies

- **Decision**: Implement Solana Gossip, Repair, Merkle Shred, Entry/Transaction, and Ed25519 X.509 TLS codecs natively in `solana-light-wire` using minimal Rust crates (`ed25519-dalek`, `sha2`, `bs58`, `quinn`, `rustls` with `ring`, `reed-solomon-erasure`) rather than depending on `solana-gossip`, `solana-client`, `solana-ledger`, or `solana-runtime`.
- **Evidence**: Pulling Agave client/gossip/ledger crates imports 450+ transitive crates, native `rocksdb`/`openssl`, multi-minute builds, and 50–100+ MB binaries, contradicting the super-light client goal. Local `solana-test-validator 3.0.15` allows live byte-for-byte wire verification against real Agave.
- **Rejected alternative**: Wrapping `solana-client` + `solana-tpu-client-next` + `solana-gossip`.
- **Reversal trigger**: If an upcoming Solana hard fork introduces an opaque wire format change whose maintenance cost exceeds wrapping a small isolated Anza wire crate (such as a standalone `agave-shred-wire-format` with minimal dependencies).
