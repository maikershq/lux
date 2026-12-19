# Contributing to `lux`

`lux` stays fast and tiny by enforcing strict zero-bloat engineering rules.

## Local Workflow

The locked workspace requires Rust `1.89+`.

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --release --bin lux
```

Run release microbenchmarks with:

```bash
cargo run --release -p lux-cli --example bench_suite
```

## Engineering Guardrails

- **No Agave monolith crates**: Implement minimal wire codecs in `lux-wire` rather than pulling `solana-runtime`, `solana-ledger`, `solana-client`, or `rocksdb`.
- **Keep files focused**: All Rust source files under `crates/` must stay strictly `< 420 LOC`.
- **Binary size budget**: Keep the stripped release binary `target/release/lux` under `8 MiB`.
- **Conventional commits**: Use concise single-line conventional commit messages (e.g. `feat(read): ...`, `fix(p2p): ...`).
- **Verify against primary sources**: Link exact Solana SIMDs or Agave commits when changing wire layouts or transport tuning.

## Workspace Map

- `crates/lux-wire` — Wire codecs, TxV1, Merkle shreds + FEC, BLS12-381, Ed25519 TLS.
- `crates/lux-p2p` — UDP Gossip spy, `ServeRepair`, and passive multicast shreds.
- `crates/lux-read` — Coalescing, SIEVE cache, WS invalidation, adaptive hedging, quorum.
- `crates/lux-tpu` — Leader schedule, `SlotClock`, pre-warmed mTLS QUIC writes.
- `crates/lux-client` — Unified `LuxClient` facade and `--p2p-pool` prober.
- `crates/lux-das` — Read-only Core, Token Metadata and Bubblegum queries with proof verification.
- `crates/lux-cli` — CLI binary, HTTP/JSON-RPC proxy daemon, local `jsonParsed` decoders.
