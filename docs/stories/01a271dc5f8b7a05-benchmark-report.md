---
id: 01a271dc5f8b7a05
date: 2026-12-14
type: story
status: done
spec: ../specs/01a271d18a4f7b02-frontier-optimizations.md
---

# Lux Benchmark Report (Microbenchmarks + Live Mainnet-Beta + Localnet QUIC)

## Environment

- **Machine**: Apple M4 Max (`arm64`, `14` cores, `36 GiB` RAM, macOS)
- **Toolchain**: `rustc 1.99.1 (58cf8f9c3 2026-10-13)`
- **Binary**: `./target/release/lux` (`7,370,800 bytes` / `7.03 MiB`, `opt-level = 3`, `lto = "thin"`, `codegen-units = 1`, `strip = "symbols"`)
- **Local validator**: `solana-test-validator 3.0.15` (Agave)
- **Live cluster**: Solana Mainnet-Beta (`shred_version = 50093`, slots `481,241,186`–`481,241,938`, Dec 14, 2026)

## 1. Release Microbenchmarks (`crates/lux-cli/examples/bench_suite.rs`)

Reproduce with `cargo run --release -p lux-cli --example bench_suite`:

| Benchmark | Baseline / Naive | Optimized (`lux` Phases 1–3) | Speedup / Rate |
| --- | --- | --- | --- |
| `SIMD-0742` TxV1 sig extract (`8,087 B`) | `decode_versioned_tx`: `351.8 ns` | `extract_first_signature` (zero-alloc): **`3.9 ns`** | **`90.9x`** |
| Gossip CRDS Ed25519 verify (`n = 32`) | Sequential `verify`: `677.9 us` | `CrdsValue::verify_batch`: **`385.0 us`** | **`1.76x`** |
| Gossip CRDS Ed25519 verify (`n = 64`) | Sequential `verify`: `1,350.7 us` | `CrdsValue::verify_batch`: **`767.0 us`** | **`1.76x`** |
| Merkle shred FEC `(32, 32)` (50% loss: 16 data dropped) | Cold `ReedSolomon::new(32, 32)`: `83.8 us` overhead | Cached `simd-accel` recovery: **`59.0 us`** | **`510.2 MiB/s`** |
| Alpenglow BLS12-381 Fast verify (`500` vals, `410` signers = 82% stake) | Naive per-cert (`verify_block_finalization_cert`): `22.11 ms` | `EpochBlsKeyset` (`epoch_agg_pk - 90 non_signers`): **`0.61 ms`** | **`36.4x`** |
| Alpenglow BLS12-381 Slow verify (`Notar` + `Finalize`) | Two separate pairings + re-validation | `EpochBlsKeyset` shared pairing: **`0.84 ms`** | Sub-ms finality |
| SIEVE `AccountCache` (`10,000` x `1 KiB` entries) | — | Lock-free-hit `get`: **`84 ns`** | **`11.90M ops/s`** |
| SIEVE local `dataSlice {0, 0}` balance from cached full account | Upstream RPC round-trip | Local slice: **`66 ns`** | `0` RPC calls |
| SIEVE WS `invalidate_pubkey` (`10,000` entries) | $O(N)$ shard scan | $O(1)$ `pubkey_index`: **`238 ns`** | Constant time |
| Local `jsonParsed` SPL Mint (`82 B`) | Upstream `jsonParsed` RPC | `try_parse_local`: **`2.73 us`** (`2,728 ns`) | `0` extra RPCs |
| Local `jsonParsed` AddressLookupTable (`32` keys, `1,080 B`) | Upstream `jsonParsed` RPC | `try_parse_local`: **`8.9 us`** | `0` extra RPCs |
| Cached `base64+zstd` proxy response (`1,080 B` account) | Upstream `base64+zstd` RPC | `account_to_rpc_json_encoded`: **`2.1 us`** | `0` extra RPCs |

## 2. Live Solana Mainnet-Beta End-to-End Benchmarks

### 2a. Zero-Provider `--p2p-pool --quorum 2` Coalesced vs SIEVE Warm Reads (`lux bench`)

Command: `./target/release/lux --cluster mainnet --p2p-pool --quorum 2 bench --account <12 Mainnet accounts> --iterations 500` (12 accounts: System, SPL Token, Token-2022, USDC Mint, USDT Mint, wSOL Mint, SysvarRent, Vote, Stake, ALT, ComputeBudget, ATA; slot `481,241,186`).

| Metric | Measured Value | Notes |
| --- | --- | --- |
| Cold concurrent `12` accounts | **`261.24 ms`** | `1` coalesced batch (`avg_batch_size = 12.0`), `hedged_wins = 1`, `rpc_errors = 0` |
| Warm SIEVE reads (`500` iterations) | **`p50 = 0 us`**, **`p99 = 1 us`** | **`0`** upstream RPC calls, `97.66%` hit rate, `107,421 B` cached |
| Operational note on volatile sysvars | `--quorum 2` rejects `SysvarC1ock` / `SysvarRecentB1ockHashes` when two validators answer 1 slot apart | Expected anti-spoof behavior: slot-mutating sysvars differ across adjacent slots |

### 2b. Live Mainnet `lux serve --p2p-pool --quorum 2` HTTP/JSON-RPC Proxy

Live daemon (`--cluster mainnet --p2p-pool --quorum 2 serve`, slot `481,241,694`, `3,786` Gossip peers, `8` probed open validator RPCs, `9` active pre-warmed QUIC leader connections, zero hardcoded/paid RPC URLs) queried on real Mainnet USDC Mint (`EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v`, supply `8,454,399,619.454003`):

| Operation | Measured Latency / Throughput | Upstream RPC Calls |
| --- | --- | --- |
| Cold `getAccountInfo(base64)` (`--quorum 2`) | **`42.93 ms`** | `3` (quorum + hedge) |
| Warm `getAccountInfo(base64)` (`50` HTTP reqs) | **`p50 = 0.168 ms`**, **`p99 = 0.293 ms`** | **`0`** |
| Warm `getAccountInfo(base64+zstd)` (`50` HTTP reqs) | **`p50 = 0.161 ms`**, **`p99 = 0.301 ms`** | **`0`** |
| Warm local `jsonParsed` SPL Mint (`50` HTTP reqs) | **`p50 = 0.173 ms`**, **`p99 = 0.640 ms`** | **`0`** |
| Warm local `getTokenSupply` (`50` HTTP reqs) | **`p50 = 0.170 ms`** | **`0`** |
| Warm local `getBalance` (from cached full account, `50` reqs) | **`p50 = 0.129 ms`** | **`0`** |
| Concurrent burst (`200` `jsonParsed` reqs, `32` threads) | **`5,325.9 req/s`** (`p50 = 3.276 ms`, `p99 = 8.546 ms`) | **`0`** (`453/453` warm hits, `99.78%` hit rate) |
| Live daemon RSS (macOS arm64, 16 KiB pages, 9 QUIC sessions) | **`75.59 MiB`** (`77,408 KB`) | Includes `3,786` peers + Axum HTTP + `9` QUIC rings |

### 2c. Live Mainnet Pure-UDP Alpenglow Shreds + BLS12-381 Verification

Command: `./target/release/lux --cluster mainnet --ws "" shreds 481241938 --verify-cert --timeout-secs 15`

| Metric | Measured Value |
| --- | --- |
| Total cold CLI wall time (Gossip + UDP `ServeRepair` + FEC + `BlockComponent` + `getVatActiveSetRankMap` + BLS verify) | **`856.4 ms`** |
| Slot & decoded payload | Slot `481,241,938` -> `352` shreds -> `237` entries -> `248` transactions (`agave/4.5.0`) |
| Alpenglow `BlockFinalizationCert` | **`cert_verified: true`** (`fast`, parent slot `481,241,937`, **`411` validators**, **`81.49%` stake** = `337.67M SOL`) |

## 3. Direct mTLS QUIC Leader Writes (`solana-test-validator 3.0.15`)

Reproduce with `cargo run --release -p lux-cli --example bench_suite -- --localnet` (5 consecutive SOL transfers after 1.5 s pre-warm against live Agave `3.0.15`, `tpu_quic` + `tpu_forwards_quic`):

| Tx # | `handshake_ms` | `write_ms` | `elapsed_ms` | `confirmed_via_ws` | `quic_targets` | `used_rpc_fallback` |
| --- | --- | --- | --- | --- | --- | --- |
| `0` | **`0`** | **`0`** | **`313 ms`** | **`true`** | `2` | `false` |
| `1` | **`0`** | **`0`** | `397 ms` | **`true`** | `2` | `false` |
| `2` | **`0`** | **`0`** | `472 ms` | **`true`** | `2` | `false` |
| `3` | **`0`** | **`0`** | `469 ms` | **`true`** | `2` | `false` |
| `4` | **`0`** | **`0`** | `463 ms` | **`true`** | `2` | `false` |
| **Summary** | **`0 ms` (5/5 pre-warmed)** | **`< 1 ms` (5/5)** | **`min = 313 ms`, `p50 = 463 ms`** | **`5/5` WS** | **`2/2`** | **`0/5` fallback** |

Background leader pre-warming eliminated the QUIC handshake (`0 ms` on all 5 sends), zero-copy `write_chunk(Bytes)` delivered to both QUIC sockets in `< 1 ms`, and WS `signatureSubscribe` beat the `150 ms` fallback poll on `5/5` transfers (total latency bounded by localnet's `400 ms` PoH slot tick).
