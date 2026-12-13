---
date: 2026-12-13
type: success
status: validated
related_specs:
  - ../specs/01a2717e432870f9-txv1-alpenglow-bls-and-fast-confirm.md
  - ../specs/01a2715cd15c7328-zero-provider-p2p-pool-and-mainnet-shreds.md
evidence_links:
  - ../decisions.md
---

# Live Mainnet-Beta Validation: Agave v4.5 TxV1, 150 ms Alpenglow Confirm, and Cryptographic BLS12-381 Finality Verification

## Context

An audit of December 2026 Solana protocol changes (`anza-xyz/agave` `v4.5.0` released Dec 8, `v5.0.0-alpha.2`, and live X signals) identified three concrete gaps in `solana-light`:
1. `transfer` built Legacy transactions instead of `SIMD-0385` Transaction V1 (`0x81`, native inline `TransactionConfigMask`), and `LeaderWriter::send_transaction` still enforced the pre-`SIMD-0296` `1,232`-byte cap.
2. `BlockFooterV1` `BlockFinalizationCert` BLS12-381 signatures were not yet cryptographically verified against Agave `v4.5.0`'s `getVatActiveSetRankMap`.
3. `LeaderWriter::send_and_confirm` polled confirmation every `400 ms` instead of matching Alpenglow's `~150 ms` finality.

## Measured Results (Apple Silicon `arm64`, macOS `27.0.1`, Live Mainnet-Beta)

| Check | Measured Result | Scope / Command |
| --- | --- | --- |
| **Live Mainnet Alpenglow BLS12-381 finality verification** | Slot `481,175,087` (`384` Merkle shreds -> `225` entries -> `228` txs, `agave/4.5.0-rc.1 HarmonicAgave`): embedded `BlockFinalizationCert` for parent slot `481,175,086` (`block_id = Etydtc6VSVjnKHFfnYKYhNkWA5kGU9nvg1AdWyV9bSAb`) **cryptographically verified (`cert_verified: true`)** across **`413` Mainnet validators** (`340,474,016,543,245,131` / `414,352,309,784,754,445` lamports = **`82.17%` stake**, Fast Finalization `>= 80%`) using `blst` BLS12-381 `min_pk` pairing over `BLS_SIG_BLS12381G2_XMD:SHA-256_SSWU_RO_POP_` | `solana-light --cluster mainnet --rpc https://api.mainnet-beta.solana.com --ws "" shreds 481175087 --verify-cert --timeout-secs 15` |
| **`SIMD-0385` TxV1 builder + 4,096 B QUIC path** | `build_v1_system_transfer` produces `0x81`-prefixed TxV1 with inline `TransactionConfigMask` (`compute_unit_limit` always non-zero to avoid SIMD-0385 0-CU default, optional `priority_fee_lamports`), verified Ed25519 signature over `[0x81..tail]`, `max_tx_wire_size = 4,096 B` enforced uniformly in `QuicTpuPool` and `LeaderWriter` | `cargo test -p solana-light-wire --test alpenglow_v45` |
| **Alpenglow fast confirm & Agave v4.4+ status options** | `TpuConfig::confirm_poll_interval = 150 ms` decoupled from `retry_interval = 400 ms`; `fetch_signature_statuses_with_options` supports optional `commitment` and `minContextSlot` | `cargo test -p solana-light-read -p solana-light-tpu` |
| **Dependency & binary footprint** | Direct `blst v0.3.17` added only `6` crates; stripped release binary `target/release/solana-light` = **`6,837,440 bytes` (`6.52 MiB`)** | `cargo build --release --bin solana-light && stat -f %z target/release/solana-light` |
| **Quality gate** | `24/24` workspace unit & integration tests pass, `0` clippy warnings (`-D warnings`), max `.rs` file `416` LOC (`< 420` LOC) | `cargo fmt --all -- --check && cargo clippy --workspace --all-targets -- -D warnings && cargo test --workspace` |

## Operational Observations

- **Mainnet `v4.5.0` rollout and `--p2p-pool --verify-cert`**: `getVatActiveSetRankMap` was introduced in Agave `v4.5.0` (Dec 8, 2026). Testing `--p2p-pool shreds <slot> --verify-cert` against open Gossip RPC peers still running `4.4.x` cleanly returned `rpc error -32601: Method not found` while `api.mainnet-beta.solana.com` (`4.5.0-rc.1`) succeeded immediately. As Gossip validators upgrade to `v4.5.0`, `--p2p-pool --verify-cert` will verify BLS finality certificates with zero hardcoded RPCs too.
- **`SIMD-0385` zero-CU pitfall**: Per `SIMD-0385`, leaving bit `2` (`compute_unit_limit`) unset assigns `0` compute units rather than the Legacy `200,000` default. `build_v1_system_transfer` always sets bit `2` (default `1,000` CUs, overridable via `--compute-unit-limit`) and CLI `transfer` defaults to `v1` on Mainnet/Devnet/Testnet and `legacy` on Localnet (`solana-test-validator 3.0.15` compatibility).
