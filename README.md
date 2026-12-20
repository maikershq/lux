<p>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/brand/logo/lux-lockup.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/brand/logo/lux-lockup-on-light.svg">
    <img alt="lux" src="assets/brand/logo/lux-lockup-on-light.svg" height="54">
  </picture>
</p>

**Lux is a lightweight Solana client and Digital Asset Standard (DAS) reader written in Rust.** Run without a validator or local ledger. Compressed indexing uses embedded SQLite.

[![CI](https://github.com/maikershq/lux/actions/workflows/ci.yml/badge.svg)](https://github.com/maikershq/lux/actions/workflows/ci.yml) · [Docs](docs/index.md) · [Hardware](docs/01a27155f12f7e64-hardware-requirements-comparison.md) · [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE)

| Run | Use it for | Local endpoint |
| --- | --- | --- |
| [`lux serve`](#solana-rpc-proxy) | Cached account reads and direct transaction delivery to Solana leaders over QUIC | `127.0.0.1:8890` |
| [`lux-das`](#lightweight-das-service) | Core, legacy Token Metadata, programmable NFTs and Bubblegum V1/V2 proofs | `127.0.0.1:8891` |

## Quick start

Use **Rust 1.89+** and run either command from the repository root. Both services accept JSON-RPC at `POST /` and expose `GET /health`. Keep them on a trusted network.

### Solana RPC proxy

```bash
cargo run --locked --release --bin lux -- --cluster mainnet serve
```

Lux batches reads and caches account data. Add `--p2p-pool --quorum 2` before `serve` to discover RPC peers through Gossip and require two matching account responses. Quorum reduces reliance on one peer but cannot prove account state.

The CLI also inspects peers and leaders, recovers shreds and verifies block finality certificates. Run `./target/release/lux --help` for commands.

### Lightweight DAS service

Lux discovers Bubblegum V1 and V2 trees across Solana, replays their transactions into SQLite and generates proofs locally. Use a standard RPC with finalized history. No DAS provider required.

```bash
export LUX_DAS_RPC=https://api.mainnet-beta.solana.com
export LUX_DAS_FULL_CHAIN=true LUX_DAS_INDEX_DB=./assets.db
cargo run --locked --release -p lux-das
```

Check `GET /health` for `local.verifiedChanges` and `local.targetChanges`. While `coverage.partial` is true, lists include verified trees only. Empty results cannot establish absence. For large indexes, [size the disk](docs/stories/01a290b8bb247154-compact-backfill-validation.md) and [fetch matching slots or stream Bubblegum instructions](docs/specs/01a290d445957006-archive-backfill.md#skip-unrelated-history). For a smaller footprint, [select trees](docs/specs/01a29048e4db76f4-local-compressed.md#routes-and-coverage).

```bash
curl -sS http://127.0.0.1:8891/ -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"getAssetsByOwner","params":{"ownerAddress":"AXSV3Vm871L4MXTPc7efEZTdtf3GanejLELz1JFvZK4F","scope":"compressed"}}'
```

- **Read** Core, legacy Token Metadata and compressed NFTs with `getAsset` or `getAssetBatch`.
- **Discover** with `getAssetsByOwner`, `getAssetsByGroup` or `searchAssets`. Lists default to Core. Use `"scope":"compressed"` for up to 16 local results per page.
- **Verify** with `getAssetProof`, `getAssetProofBatch` or `verifyAssetProof`. Lux checks inclusion against finalized roots from your RPC.

<details>
<summary>Run DAS with Docker</summary>

Use the environment above. Mount a persistent directory writable by the container user.

```bash
docker build -f Dockerfile.das -t lux-das .
docker run --rm -e LUX_DAS_RPC -e LUX_DAS_FULL_CHAIN -e LUX_DAS_INDEX_DB=/index/assets.db \
  -v lux-index:/index -p 127.0.0.1:8891:8891 lux-das
```

</details>

## Mainnet measurements

| Workload | Observed result | Reproduce |
| --- | --- | --- |
| RPC proxy, quorum 2, Apple M4 Max, Dec 14, 2026 | 42.93 ms cold and 0.168 ms warm median for base64 `getAccountInfo` | [`lux serve` benchmark](docs/stories/01a271dc5f8b7a05-benchmark-report.md) |
| Chain-wide discovery, Linux x86-64, 1 CPU and 64 MiB limit, Dec 19, 2026 | 9,407 active trees found. Partial backfill, 14.38 MiB peak RSS, 31.5 ms median for two proofs. | [Coverage and timings](docs/stories/01a2906da9e9752f-chain-discovery-validation.md) |
| Offline backfill, Apple M4 Max, Dec 20, 2026 | 16,384 synthetic V1 leaves in 2.63 s median (0.275 s bulk staging, 252.2 B/leaf). SQLite used 58.4% less space. | [Benchmark and assumptions](docs/stories/01a290b8bb247154-compact-backfill-validation.md#offline-comparison) |
| Parallel CAR backfill, Apple M4 Max, Dec 20, 2026 | 78.6 MiB/s (`994 changes/s`) over 256 dense blocks with cached census, `--bulk-staging`, and zero-archive-IO SSD spooling. | [High-throughput backfill](docs/stories/01a295bc4c797242-high-throughput-backfill-benchmarks.md) |

[Architecture](docs/specs/01a270f9d05b7bde-architecture-and-protocol.md) · [Local indexing](docs/specs/01a29048e4db76f4-local-compressed.md) · [DAS methods and errors](docs/specs/01a2901828627fab-mixed-das.md) · [Contributing](CONTRIBUTING.md)
