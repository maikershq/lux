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

Set one or more Bubblegum tree addresses to index compressed NFTs locally. This example uses public mainnet trees. The Solana RPC must serve their finalized transaction history.

```bash
export LUX_DAS_RPC=https://api.mainnet-beta.solana.com
export LUX_DAS_TREES=FTG83dDUReFMssg3YJXzgg76Ei48HuQHRst2exqUD2na,29rBUjHBUcE5kFAs4Bn6tA6E6K3fpFoihNGqXdTveBfS
export LUX_DAS_INDEX_DB=./assets.db
cargo run --locked --release -p lux-das
```

Wait for `GET /health` to show `local.ready: 2`. Fetch a proof from another terminal.

```bash
curl -sS http://127.0.0.1:8891/ -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"getAssetProof","params":{"id":"4ktd3nUKp81sGdmTA6faw9TA21ZQawwwqMGmXEPkC6wD"}}'
```

- **Read** with `getAsset` or `getAssetBatch` (100 IDs, up to 16 compressed). Use `getAssetProof`, `getAssetProofBatch` or `verifyAssetProof` for current proofs.
- **Discover** with `getAssetsByOwner`, `getAssetsByGroup` or `searchAssets`. Lists default to Core. Use `"scope":"compressed"` for local trees, up to 16 results per page. Coverage stops at the configured trees.
- **Trust** the standard RPC for finalized state. Lux checks roots on every proof and local page. Local mode uses one SQLite file and makes no upstream DAS calls. Optional provider-backed discovery stays [separate](docs/specs/01a29048e4db76f4-local-compressed.md#routes-and-coverage).

<details>
<summary>Run DAS with Docker</summary>

Use the RPC and trees above. Mount a persistent directory writable by the container user.

```bash
docker build -f Dockerfile.das -t lux-das .
docker run --rm -e LUX_DAS_RPC -e LUX_DAS_TREES -e LUX_DAS_INDEX_DB=/index/assets.db \
  -v lux-index:/index -p 127.0.0.1:8891:8891 lux-das
```

</details>

## Mainnet measurements

| Workload | Observed result | Reproduce |
| --- | --- | --- |
| RPC proxy, quorum 2, Apple M4 Max, Dec 14, 2026 | 42.93 ms cold and 0.168 ms warm median for base64 `getAccountInfo` | [`lux serve` benchmark](docs/stories/01a271dc5f8b7a05-benchmark-report.md) |
| Local DAS, Linux x86-64, 1 CPU and 64 MiB limit, Dec 19, 2026 | 7.08 MiB peak replay RSS. Two proofs took 33 ms median across three rounds. | [Replay, query timings and rate limits](docs/stories/01a290491b6170ad-local-compressed-validation.md) |

[Architecture](docs/specs/01a270f9d05b7bde-architecture-and-protocol.md) · [Local indexing](docs/specs/01a29048e4db76f4-local-compressed.md) · [DAS methods and errors](docs/specs/01a2901828627fab-mixed-das.md) · [Contributing](CONTRIBUTING.md)
