---
id: 01a2719b8d2f74a3
date: 2026-12-13
type: story
status: validated
---

# Production Sidecar Rollout: Local `jsonParsed`, `429` Passthrough, and 7.97 MB Alpine Container

## Context

To eliminate third-party RPC dependencies (such as Helius) in `fogless.xyz`, `solana-light` needed to operate as a long-lived Docker sidecar (`--cluster mainnet --p2p-pool --quorum 2 serve --bind 0.0.0.0:8890`) answering production web, dossier, MCP, and Metaplex Core holder-sync traffic.

## Changes shipped (`ebe5041`)

- **Local SPL Token & Token-2022 `jsonParsed` decoder (`crates/solana-light-cli/src/json_parsed.rs`, 316 LOC):** Decodes SPL Mint (82 bytes) and Token Account (165 bytes) accounts directly from raw base64 bytes retrieved over the quorum-verified P2P pool, resolving missing mint decimals in a single batched `getMultipleAccounts` call and rendering exact decimal strings (`uiAmountString`). Non-SPL programs fall back transparently to upstream raw JSON-RPC.
- **`getTokenSupply` acceleration (`crates/solana-light-cli/src/rpc_proxy.rs`, 320 LOC):** Serves `getTokenSupply` from the coalesced, cached, quorum-checked mint account via `decode_spl_mint` instead of hitting uncached upstream RPC.
- **Explicit HTTP `429` + `Retry-After` / JSON-RPC `-32429` passthrough (`crates/solana-light-read/src/router.rs`, `server.rs`):** Surfaces upstream rate limits with exact `retry_after_ms` instead of flattening them into generic `-32000` errors.
- **Multi-stage Alpine container (`Dockerfile`):** Rust `1.88-alpine` builder -> stripped non-root `alpine:3.21` image (`7.97 MB` total).

## Live Mainnet production measurements (`mkr`, Hetzner, `2026-12-13`)

| Metric | Measured live value |
| --- | --- |
| Docker image size (`linux/amd64`) | `7.97 MB` |
| Resident memory (`docker stats`) | `19.02–21.93 MiB` (`128 MiB` limit) |
| Gossip mainnet peers discovered | `3,783–3,890` (`quorum: 2`, `65` active QUIC connections) |
| `getSlot` (quorum 2) | `28 ms` |
| `getBalance` (quorum 2) | `49 ms` |
| `getAccountInfo(jsonParsed)` on USDC mint (local decoder) | `28 ms` |
| `getTokenSupply` on USDC mint (cached + local decoder) | `5 ms` |
| `getEpochInfo` | `109 ms` |
| 1,984 Maikers Metaplex Core assets (`20 × getMultipleAccounts` w/ `dataSlice(0, 33)`) | `1,265 ms` (`1,984 / 1,984` ok) |
| Live `fogless-webapp` sidecar calls | `42 served`, `0 fallbacks` |

## Measured capability boundary

Open mainnet Gossip validators consistently serve tip-state reads (`getSlot`, `getBalance`, `getAccountInfo`, `getMultipleAccounts`, `getEpochInfo`, `getLatestBlockhash`, `getTokenSupply`) at quorum 2, while disabling secondary indexes and history (`getTokenAccountsByOwner`, `getTokenLargestAccounts`, `getSignaturesForAddress` return `-32601 Method not found`). Sidecar consumers should route only pure tip-state reads to `--p2p-pool` and keep history/indexes on an archive engine or fallback lane.
