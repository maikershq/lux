---
date: 2026-12-13
type: spec
status: active
---

# Agave v4.5 Alignment: `SIMD-0385` Transaction V1 Builder, Alpenglow BLS12-381 Finality Verification, and 150 ms Confirmation Polling

## Problem and Goal

Our Dec 2026 Agave `v4.5.0` / `v5.0.0-alpha.2` audit identified three concrete protocol gaps in `solana-light`:

1. **Legacy-only transaction builder**: `build_system_transfer` only produced Legacy transactions, whereas Agave `v4.5.0` CLI emits `SIMD-0385` Transaction V1 (`0x81`, inline `TransactionConfigMask` for native priority fee and compute unit limit, tail signatures, up to `4,096` bytes via `SIMD-0296`) and `LeaderWriter::send_transaction` still checked `PACKET_DATA_SIZE` (`1,232` bytes).
2. **Unverified Alpenglow finality certificates**: `solana-light-wire` parsed `BlockFooterV1` metadata (`bank_hash`, `user_agent`) but ignored `BlockFinalizationCert`. Agave `v4.5.0` exposes `getVatActiveSetRankMap(slot)` returning epoch validator ranks, stakes, and 48-byte compressed BLS12-381 public keys, enabling **cryptographic, trustless verification of Alpenglow block finalization (`>= 80%` fast / `>= 60% + 60%` slow stake)** directly from pure-UDP `ServeRepair` shreds.
3. **Pre-Alpenglow confirmation polling**: `LeaderWriter::send_and_confirm` polled `getSignatureStatuses` every `400 ms` (coupled to QUIC resend cadence), lagging behind Alpenglow's `~150 ms` finality, and did not expose Agave `v4.4+` `getSignatureStatuses` `commitment`/`minContextSlot` support.

## Exact Wire & Cryptographic Specifications

### 1. `SIMD-0385` Transaction V1 Builder (`solana-light-wire::tx`)

- `TxV1Config`:
  - `priority_fee_lamports: Option<u64>` -> sets bits `[0, 1]` (`0b00011`), writes `u64` LE (`8` bytes).
  - `compute_unit_limit: Option<u32>` -> sets bit `[2]` (`0b00100`), writes `u32` LE (`4` bytes). Default for `build_v1_system_transfer` when `None`: `Some(1_000)` because `SIMD-0385` assigns `0` CUs when bit 2 is unset.
  - `loaded_accounts_data_size_limit: Option<u32>` -> sets bit `[3]` (`0b01000`), writes `u32` LE (`4` bytes).
  - `heap_size: Option<u32>` -> sets bit `[4]` (`0b10000`), writes `u32` LE (`4` bytes).
- Wire order: `0x81u8 || LegacyHeader(3B) || config_mask(u32 LE) || lifetime_specifier(32B) || num_ix(u8) || num_keys(u8) || keys(32B*N) || config_values(4B*popcount) || ix_headers(4B*M) || ix_payloads || signatures(64B*S)`.
- Signing payload: Exact byte slice `[0x81 .. end_of_ix_payloads]`; 64-byte Ed25519 signatures appended at tail.
- `max_tx_wire_size(raw: &[u8]) -> usize`: returns `4_096` if `raw.first() == Some(&0x81)` (`SIMD-0296`), else `1_232` (`PACKET_DATA_SIZE`). Used uniformly by both `QuicTpuPool` and `LeaderWriter`.

### 2. Alpenglow `BlockFinalizationCert` Parsing & BLS12-381 Verification (`solana-light-wire::bls`, `block_component`)

- **Wire layout inside `BlockFooterV1`** (verified against `anza-xyz/agave` `entry/src/block_component.rs`):
  - After `user_agent`:
    - `final_cert_present: u8` (`0` = None, `1` = Some):
      - `slot: u64 LE`
      - `block_id: [u8; 32]`
      - `final_aggregate: VotesAggregate` (`signature_compressed: [u8; 96]`, `bitmap_len: u16 LE`, `bitmap: [u8; bitmap_len]`)
      - `notar_aggregate_present: u8` (`0` = None -> **Fast Finalization**, `1` = Some -> **Slow Finalization** with second `VotesAggregate`).
- **Bitmap decoding (`solana-signer-store` Base2)**:
  - Byte `0`: `0x00` (`Version::Base2`), bytes `1..3`: `total_bits: u16 LE` (`<= max_validators`), bytes `3..`: `ceil(total_bits / 8)` bytes, `Lsb0` bit order (`bit i` = `(data[i/8] >> (i%8)) & 1`), unused trailing bits in final byte must be `0`.
  - Finalization certs must be Base2 (Base3 is rejected per `validated_block_finalization.rs`).
- **Signed vote payloads (`anza-xyz/agave` `votor-messages/src/wire.rs`)**:
  - `Notar` (`Notarize` >= 60% stake; `FinalizeFast` >= 80% stake): `[0x01u8] || slot(u64 LE) || block_id(32B) || shred_version(u16 LE)` (`43` bytes).
  - `Finalize` (slow `Finalize` >= 60% stake): `[0x02u8] || slot(u64 LE) || shred_version(u16 LE)` (`11` bytes).
- **BLS12-381 min-pk verification (`blst::min_pk`)**:
  - DST: `b"BLS_SIG_BLS12381G2_XMD:SHA-256_SSWU_RO_POP_"` (matches `solana-bls-signatures/src/hash.rs`).
  - Public keys: 48-byte compressed G1 points (from `getVatActiveSetRankMap` base58 `blsPubkeyCompressed`).
  - Aggregate signature: 96-byte compressed G2 point (`VotesAggregate.signature`).
  - Verification: Decode signer ranks -> sum stake + aggregate G1 pubkeys via `AggregatePublicKey::aggregate` -> check stake threshold (`stake * 100 >= total_stake * 80` for Fast, `>= 60` for both Notar + Finalize in Slow) -> verify BLS pairing via `Signature::fast_aggregate_verify(true, payload, DST, &pks)`.

### 3. Alpenglow Fast Confirmation Polling & `getVatActiveSetRankMap` RPC

- `TpuConfig::confirm_poll_interval`: defaults to `150 ms` (decoupled from `retry_interval = 400 ms` so QUIC re-sends happen every 400 ms while status checks catch `~150 ms` Alpenglow finality immediately).
- `solana-light-read::rpc_meta`:
  - Add `VatActiveSetRankMap` (`epoch`, `total_stake`, `validators: Vec<VatRankEntry>` with decoded 48-byte BLS pubkey) and `fetch_vat_active_set_rank_map(router, slot)`.
  - Add `fetch_signature_statuses_with_options(router, sigs, commitment, min_context_slot)` supporting Agave `v4.4+` config fields.
- CLI:
  - `solana-light shreds <slot> [--verify-cert]`: displays parsed `final_cert` metadata (slot, block_id, fast/slow mode, signer count) and, with `--verify-cert` (when RPC is available), fetches `getVatActiveSetRankMap(slot)` and cryptographically verifies the BLS12-381 aggregate signature + stake threshold!
  - `solana-light transfer [--tx-version legacy|v1] [--priority-fee-lamports N] [--compute-unit-limit N]`: defaults to `v1` on mainnet/devnet/testnet and `legacy` on localnet (compatible with `solana-test-validator 3.0.15`).

## Acceptance Criteria

1. `build_v1_system_transfer` produces a valid `0x81` Transaction V1 that round-trips through `decode_versioned_tx`, verifies Ed25519 signature over `[0x81..tail]`, and sets `compute_unit_limit` + optional `priority_fee_lamports` in `TransactionConfigMask`.
2. `verify_block_finalization_cert` passes deterministic BLS12-381 unit tests (both Fast `>= 80%` and Slow `>= 60%+60%`), rejects tampered signatures, rejects `< 80%`/`< 60%` insufficient stake, and rejects malformed Base2 bitmaps.
3. **Live Mainnet-Beta cryptographic proof**: `solana-light --cluster mainnet --p2p-pool shreds <LIVE_SLOT> --verify-cert` downloads a live Mainnet-Beta Alpenglow block over UDP `ServeRepair`, fetches `getVatActiveSetRankMap`, and outputs `"cert_verified": true` with real Mainnet stake percentage (`>= 80%` or `>= 60%`)!
4. `LeaderWriter` accepts up to `4,096 B` TxV1 payloads, polls confirmation every `150 ms` while resending QUIC every `400 ms`, and passes live localnet transfer E2E.
5. `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, and `cargo test --workspace` pass with every `.rs` file `< 420 LOC`.
