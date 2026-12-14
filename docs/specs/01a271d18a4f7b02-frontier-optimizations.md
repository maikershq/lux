---
id: 01a271d18a4f7b02
date: 2026-12-14
type: spec
status: validated
---

# Frontier Optimizations Spec (Phases 1–3)

## Motivation

Cross-referencing December 2026 Solana SIMDs (`SIMD-0742`, `SIMD-0525`, `SIMD-0317`), live `anza-xyz/agave` `tpu-client-next` code (`#17070`, `#17102`), and 2024–2026 systems/cryptography literature (NSDI'24 SIEVE, `arXiv:2505.09222`, `arXiv:2506.03940`) against `lux` identified concrete latency, CPU, RAM-safety, and security gaps across all five crates while keeping the stripped release binary under `8 MiB` and resident memory around `20 MiB`.

## Phase 1 — Write & Wire Turbo (`lux-wire`, `lux-read`, `lux-tpu`)

1. **`SIMD-0742` `8,192 B` TxV1 + zero-copy signature extraction (`lux-wire/src/tx.rs`)**:
   - Raise `MAX_TX_SIZE_V1` from `4_096` to `8_192` bytes while keeping legacy/v0 at `1_232` bytes.
   - Add `extract_first_signature(raw: &[u8]) -> WireResult<Signature>` with zero heap allocations (supports Legacy, v0, and `0x81` TxV1 tail signatures).
2. **Agave `tpu-client-next` QUIC transport tuning (`lux-tpu/src/quic.rs`)**:
   - Explicitly disable unused TLS early data (`enable_early_data = false`, per Agave `#17070`).
   - Disable round-robin stream interleaving (`send_fairness(false)`, per `quinn-rs/quinn#2002`).
   - Set `CubicConfig::default().initial_window(128 * 1_232)` (`~157 KiB` burst cwnd), `max_concurrent_{uni,bidi}_streams(0)`, `datagram_receive_buffer_size(None)`, bounded pool eviction (`max_connections`), and zero-copy `write_chunk(Bytes)`.
   - Record per-send `handshake_ms` and `write_ms` telemetry.
3. **Zero-HTTP-RTT local slot clock, continuous pre-warmer, and WS `signatureSubscribe` (`lux-tpu`, `lux-read`)**:
   - Maintain a local `(anchor_slot, anchor_instant, slot_duration_ms)` clock calibrated from WS `slotSubscribe` / observed slot deltas (`SIMD-0525` `350 ms -> 200 ms` compatible); `send_transaction` uses interpolated local slot instead of blocking on an HTTP `get_slot` RPC.
   - Spawn a lightweight background leader pre-warmer loop warming `[slot .. slot+fanout+6]` ahead of leader rotation.
   - Add `signatureSubscribe` to `WsInvalidator` and race WS confirmation against the `150 ms` fallback poll in `send_and_confirm`.

## Phase 2 — Read & Crypto Engine (`lux-wire`, `lux-read`, `lux-client`)

1. **SIEVE byte-weighted cache + zero-copy `Arc<AccountData>` + local slice serving (`lux-read`)**:
   - Replace arbitrary `1/8`th `DashMap` bucket dropping with NSDI'24 **SIEVE** (`AtomicBool` visited bit on hits, bounded entry + byte weight cap protecting `~20 MiB` RSS).
   - Store `Arc<AccountData>`, satisfy `dataSlice` / `getBalance` locally when a fresh full account is cached, and replace $O(N)$ WS `retain()` scans with an $O(1)$ secondary pubkey index.
2. **Epoch-cached BLS12-381 aggregate-PK subtraction + shared pairing (`lux-wire/src/bls.rs`, `lux-client`)**:
   - Pre-decompress and subgroup-validate epoch `blst::min_pk::PublicKey` once per epoch into `EpochBlsKeyset` + precomputed `epoch_agg_pk`.
   - Use aggregate-PK subtraction (`epoch_agg_pk - sum(non_signers)`) when majority signs, combine `Slow` (`Notar` + `Finalize`) into one shared `blst::Pairing` final exponentiation, define a `FinalityCertVerifier` trait seam for future PQ certs, and quorum-verify `getVatActiveSetRankMap` across `--quorum N` peers.
3. **Cached `ReedSolomon` + `simd-accel` (`lux-wire/src/shred/fec.rs`)**:
   - Cache `ReedSolomon` codec instances by `(num_data, num_code)` (hot path `(32, 32)`) and enable `reed-solomon-erasure` `features = ["simd-accel"]` (`GF(2^8)` SIMD; explicitly avoiding wire-incompatible `GF(2^16)` Leopard).
4. **Adaptive p90/p95 hedging + PARP equivocation slashing + pre-serialized RPC `Bytes` (`lux-read/src/router.rs`)**:
   - Pre-serialize RPC JSON once to `Bytes`, adapt hedge delay to rolling endpoint latency quantiles with a `<= 10%` hedge budget, quarantine minority dissenting endpoints caught equivocating under `--quorum >= 2`, and prevent `-32601` (`Method not found`) from circuit-breaking healthy endpoints.

## Phase 3 — P2P Hardening, DoubleZero Multicast & Proxy Expansion (`lux-p2p`, `lux-cli`)

1. **Eclipse-resistant Gossip + `SO_RCVBUF` + burst UDP drain + batched Ed25519 CRDS (`lux-p2p`)**:
   - Replace deterministic `.take(8)` peer selection with randomized `/24`-IPv4-subnet-diverse sampling, bump advertised Gossip `Version` to `4.5.0`, enable `ed25519-dalek` `verify_batch` (with per-item fallback), and set `4 MiB` UDP socket buffers (`socket2`) + non-blocking multi-datagram burst draining (`recv_burst`).
2. **Shred `chained_merkle_root` verification + passive DoubleZero UDP multicast (`lux-p2p`)**:
   - Enforce `chained_merkle_root` consistency across data and coding shreds within each FEC set in shared `SlotAssembler` (per-shred Ed25519 Merkle root proof reconstruction left as optional future hardening since finalized blocks are already authenticated via Alpenglow BLS12-381 `BlockFinalizationCert`).
   - Add passive UDP multicast shred listener (`MulticastShredListener::join` / `bind_unicast`) feeding straight into `SlotAssembler` + `FecSetAssembler` + `BlockComponent` + `EpochBlsKeyset`.
3. **Expanded local `jsonParsed` & `base64+zstd` passthrough (`lux-cli`)**:
   - Extend local `jsonParsed` decoding to System Nonce (`80 B`, initialized & uninitialized) and AddressLookupTable (`ALT`) accounts alongside SPL Token / Token-2022 mints & accounts, and honor client `base64+zstd` and `base58` encoding directly from cache.

## Acceptance Criteria

- All non-CSS/non-Markdown source files remain `< 420 LOC`.
- `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, and `cargo test --workspace` pass after each phase.
- Stripped release binary `target/release/lux` stays compact (`< 8 MiB`).
