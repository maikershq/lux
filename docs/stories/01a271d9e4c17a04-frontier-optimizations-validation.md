---
id: 01a271d9e4c17a04
date: 2026-12-14
type: story
status: done
spec: ../specs/01a271d18a4f7b02-frontier-optimizations.md
---

# Frontier Optimizations Validation (Phases 1–3)

## Summary

Implemented and verified all three phases of [Frontier Optimizations Spec](../specs/01a271d18a4f7b02-frontier-optimizations.md) across `lux-wire`, `lux-p2p`, `lux-read`, `lux-tpu`, `lux-client`, and `lux-cli`, keeping every non-Markdown source file under `420 LOC` (max `415 LOC`), zero Clippy warnings, `31` passing workspace tests, and the stripped release binary at `7.03 MiB`.

## Shipped Commits

| Phase | Commit | Key Changes |
| --- | --- | --- |
| Phase 1 — Write & Wire Turbo | wire and transport | `SIMD-0742` `MAX_TX_SIZE_V1 = 8_192` + zero-alloc `extract_first_signature`; Agave `tpu-client-next` Quinn tuning (`enable_early_data = false`, `send_fairness(false)`, `initial_window(128 * 1_232)`, `max_concurrent_{uni,bidi}_streams(0)`, bounded `128` conn cap, zero-copy `write_chunk(Bytes)`, `QuicSendStats`); local WS+`Instant` dynamic `SlotClock` (`SIMD-0525` compatible); `1.2 s` background leader pre-warmer; WS `signatureSubscribe` raced against `150 ms` fallback polling. |
| Phase 2 — Read & Crypto Engine | read and verification | `reed-solomon-erasure` `simd-accel` + process-wide cached `ReedSolomon` codec map; epoch-cached `EpochBlsKeyset` + `FinalityCertVerifier` trait + `epoch_agg_pk - non_signers` majority subtraction + shared-pairing `Slow` verification; lock-free-hit NSDI'24 **SIEVE** byte-weighted cache (`16 MiB` default, `Arc<AccountData>`, local `dataSlice`/`getBalance` serving, $O(1)$ WS pubkey index); pre-serialized `Bytes` RPC payloads, rolling p90 adaptive hedging (`<= 10%` budget), `-32601` circuit-breaker isolation, PARP equivocation slashing, and quorum-verified `getVatActiveSetRankMap`. |
| Phase 3 — P2P, Multicast & Proxy | networking and proxy | `ed25519-dalek` `verify_batch` + `CrdsValue::verify_batch` (with per-item fallback); `/24`-subnet-diverse randomized `sample_diverse_gossip_peers`; `Version::new(4, 5, 0)`; `4 MiB` tuned UDP buffers (`socket2`) + non-blocking multi-datagram `recv_burst`; shared `SlotAssembler` enforcing per-FEC `chained_merkle_root` consistency; passive `MulticastShredListener` (DoubleZero Edge / TVU UDP multicast ready); local `jsonParsed` decoders for System Nonce (`80 B`) and AddressLookupTable (`ALT`); direct cached `base64+zstd` / `base58` proxy responses. |

## Verification Results

Measured on Apple Silicon (`arm64`, macOS `27.0.1`, Rust `1.99.1`):

- **Formatting**: `cargo fmt --all -- --check` — passed (`0` diffs).
- **Lint**: `cargo clippy --workspace --all-targets -- -D warnings` — passed (`0` warnings).
- **Tests**: `cargo test --workspace` — **`31 passed, 2 ignored`** across `22` test suites in `0.19 s` (covers `SlotClock`, `QuicSendStats`, WS `signatureSubscribe`, SIEVE eviction & byte cap, local slice serving, adaptive hedging & PARP equivocation slashing, epoch-cached BLS subtraction & shared pairing, cached `simd-accel` RS recovery, `CrdsValue::verify_batch`, `/24` Sybil-resistant gossip sampling, `SlotAssembler` `chained_merkle_root` rejection, `MulticastShredListener` UDP FEC recovery, Nonce/ALT `jsonParsed`, and cached `base64+zstd` proxy).
- **File size discipline**: All `.rs` files under `crates/` strictly `< 420 LOC` (largest: `crates/lux-wire/src/tx.rs` at `415 LOC`).
- **Stripped release binary**: `cargo build --release --bin lux` -> **`7,370,800 bytes`** (**`7.03 MiB`**), strictly under the `8 MiB` target (`+0.51 MiB` vs pre-optimization `6.52 MiB` after adding `simd-accel` RS, `ed25519-dalek/batch`, `socket2`, `zstd` proxy encoding, SIEVE, and multicast shreds).
- **Live Mainnet-Beta pure-UDP smoke test**: `./target/release/lux --cluster mainnet --rpc "" --ws "" gossip --wait-secs 5 --limit 5` discovered **`944` peers** in `5 s` (`shred_version: 50093`, live Agave `4.5.0` and Firedancer `26.11.2` validators) using `4 MiB` tuned UDP sockets, `recv_burst`, `/24`-diverse peer sampling, and `CrdsValue::verify_batch`.
- **Live Mainnet-Beta zero-provider quorum read**: `./target/release/lux --cluster mainnet --p2p-pool --quorum 2 balance 11111111111111111111111111111111` returned `lamports: 1` at live slot `481,239,367` with zero hardcoded RPC URLs via Gossip-discovered validators, SIEVE cache, and PARP quorum verification.

## Deliberately Rejected Traps

Recorded in [Architecture Decision Log](../decisions.md):

1. **QUIC 0-RTT (`enable_early_data`)**: Explicitly disabled in live `anza-xyz/agave` `tpu-client-next` (`#17070`).
2. **`reed-solomon-simd` (Leopard / $GF(2^{16})$)**: Wire-incompatible with Solana's $GF(2^8)$ Merkle shreds.
3. **Unconstrained UDP GSO on single-tx QUIC sends**: Micro-burst pacing degradation shown in `arXiv:2505.09222`.
