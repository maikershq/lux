<p>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/brand/logo/lux-lockup.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/brand/logo/lux-lockup-on-light.svg">
    <img alt="lux" src="assets/brand/logo/lux-lockup-on-light.svg" height="54">
  </picture>
</p>

**Lux is a lightweight Solana client and Digital Asset Standard (DAS) reader written in Rust.** Run either service without a local validator, ledger or database.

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

```bash
export LUX_DAS_RPC=https://api.mainnet-beta.solana.com
export LUX_DAS_WITNESS_RPC="$LUX_DAS_RPC"  # Optional. Requires DAS support.
cargo run --locked --release -p lux-das
```

Fetch a compressed NFT proof from another terminal.

```bash
curl -sS http://127.0.0.1:8891/ -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"getAssetProof","params":{"id":"BP3Rs1rno3e1HYBW5NDLJpLLE75evJ5cyU3pnxE8vng1"}}'
```

- **Look up assets** with `getAsset` or `getAssetBatch`. Each batch accepts 1–100 IDs, including up to 16 distinct compressed NFTs.
- **List holdings** with `getAssetsByOwner`, `getAssetsByGroup` or `searchAssets`. Lists default to Core. Set `"scope":"all"` for mixed pages of up to 16 candidates. An empty page cannot prove absence.
- **Fetch proofs** with `getAssetProof` or `getAssetProofBatch` (up to 16 IDs). Lux checks each leaf against the active tree root from `LUX_DAS_RPC` at finalized commitment. Use `verifyAssetProof` to check a supplied asset and proof with that RPC alone.

Lux trusts the state RPC. Compressed lookups, proof retrieval and mixed lists also need a DAS witness provider. The example uses one public endpoint for both roles and may hit rate limits. Treat compressed NFT names and URIs as unverified.

<details>
<summary>Run DAS with Docker instead</summary>

Use the environment variables above.

```bash
docker build -f Dockerfile.das -t lux-das .
docker run --rm -e LUX_DAS_RPC -e LUX_DAS_WITNESS_RPC -p 127.0.0.1:8891:8891 lux-das
```

</details>

## Mainnet measurements

| Workload | Observed result | Reproduce |
| --- | --- | --- |
| RPC proxy, quorum 2, Apple M4 Max, Dec 14, 2026 | 42.93 ms cold and 0.168 ms warm median for base64 `getAccountInfo` | [`lux serve` benchmark](docs/stories/01a271dc5f8b7a05-benchmark-report.md) |
| DAS, Linux x86-64, 1 CPU and 64 MiB limit, Dec 19, 2026 | 5.11 MiB peak RSS and 197 ms median for five mixed assets over three paced rounds | [`bench.py` results and limits](docs/stories/01a290182862724b-mixed-das-validation.md) |

[Architecture](docs/specs/01a270f9d05b7bde-architecture-and-protocol.md) · [Core discovery](docs/specs/01a28ff1d5c573b0-core-das.md) · [DAS methods and errors](docs/specs/01a2901828627fab-mixed-das.md) · [Contributing](CONTRIBUTING.md)
