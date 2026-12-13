---
date: 2026-12-13
type: success
status: validated
related_specs:
  - ../specs/01a270f9d05b7bde-architecture-and-protocol.md
evidence_links:
  - ../01a27139aa9a7f86-solana-light-client-landscape.md
  - ../decisions.md
---

# Bootstrap and Live Validation of `solana-light`

## Context

`solana-light` was built from scratch in Rust as a six-crate workspace (`solana-light-wire`, `solana-light-p2p`, `solana-light-read`, `solana-light-tpu`, `solana-light-client`, `solana-light-cli`) with zero Agave validator/client crate dependencies. Its goal was to deliver a single stripped release binary that optimizes Solana data reads while still writing transactions directly to the current and upcoming leaders over mTLS QUIC (`ALPN = "solana-tpu"`).

## Test Environment

- **Machine**: Apple Silicon (`arm64`), macOS `27.0.1`
- **Rust toolchain**: `rustc 1.99.1`, `cargo 1.99.1`
- **Local validator**: `solana-test-validator 3.0.15 (src:42c10bf3; feat:3604001754, client:Agave)`
- **Mainnet-Beta check**: Live public Solana Mainnet-Beta Gossip (`entrypoint.mainnet-beta.solana.com:8001`, `shred_version = 50093`)
- **Release build flags**: `opt-level = 3`, `lto = "thin"`, `strip = "symbols"`, `panic = "abort"`, `codegen-units = 1`

## Measured Results

Every number below comes from direct command runs against the stripped release binary `target/release/solana-light` built from `main` (`3946733`) on macOS `27.0.1` (`arm64`):

| Metric | Measured Value | Measurement Command / Window |
| --- | --- | --- |
| Stripped release binary size | `6,398,352 bytes` (`6.10 MiB`) | `stat -f %z target/release/solana-light` after `cargo build --release --bin solana-light` |
| Workspace source footprint | `6 crates`, `41 .rs files`, `7,959 LOC` (max file `366 LOC`) | `find crates -name '*.rs' -print0 \| xargs -0 wc -l` |
| Resolved dependency count (`aarch64-apple-darwin`) | `218` workspace packages (`57` crates for `solana-light-wire`) | `cargo metadata --filter-platform aarch64-apple-darwin` and `cargo tree -p solana-light-wire` |
| Pure UDP localnet Gossip bootstrap (`--rpc "" --ws ""`) | `1.50 s`, `1` peer (`version: 3.0.15`, `shred_version: 13359`) | `solana-light --cluster localnet --gossip 127.0.0.1:28001 --rpc "" --ws "" gossip --wait-secs 3` |
| Pure UDP Mainnet-Beta Gossip (`--rpc "" --ws ""`) | `1,009` live validators in `5 s` (`shred_version: 50093`, Agave `4.2.2`–`4.5.0`) | `solana-light --cluster mainnet --rpc "" --ws "" gossip --wait-secs 5 --limit 5` |
| Pure UDP `ServeRepair` Merkle Shred + PoH blockhash | `96` shreds -> `65` entries + `1` tx -> exact PoH match to RPC `getBlock(38, confirmed).blockhash` | `solana-light --cluster localnet --gossip 127.0.0.1:28001 --rpc "" --ws "" shreds 38` |
| Direct mTLS QUIC transfer (no `--rpc-fallback`) | Confirmed in `404 ms`, `quic_delivered: [tpu_quic, tpu_forwards_quic]`, `used_rpc_fallback: false` | `solana-light transfer --lamports 1500000 --timeout-secs 15` |
| Zero-byte balance read (`dataSlice {0, 0}`) | `1,500,000` lamports (`0.0015 SOL`), exact match | `solana-light balance <RECV_PK>` |
| Cold coalesced read (12 concurrent accounts) | `4.52 ms`, `1` coalesced `base64+zstd` batch (`avg_batch_size: 12.0`) | `solana-light bench --account <12 pubkeys> --iterations 200` |
| Warm cached reads (200 iterations) | `0` RPC calls, `p50 = 0 us`, `p99 = 2 us`, `94.34%` overall hit rate | Same `solana-light bench` run |
| Local HTTP + JSON-RPC daemon RSS | `51,280 KB` (`50.1 MiB`) live RSS (`ws_slot_updates: 5`, `ewma_ms: 1.75`, cache hit verified) | `solana-light serve --bind 127.0.0.1:28890` + two JSON-RPC `getBalance` calls + `ps -o rss= -p $DPID` |
| Automated test suite | `16` unit/integration tests pass (`0.37 s`), `2` live validator tests pass (`p2p_live`, `tpu_live`), `0` clippy warnings | `cargo clippy --workspace --all-targets -- -D warnings` and `cargo test --workspace` |

## Key Engineering Wins and Bugs Caught During Live Interop

1. **Agave `skip_pull_shred_version` drop -> TCP `ip_echo` auto-discovery**:
   - *Symptom*: Against live `solana-test-validator 3.0.15`, initial UDP Gossip Ping/Pong verified `20/20` signatures, yet Agave dropped every `PullResponse` (`skip_pull_shred_version=20i`) because our initial `ContactInfo` advertised `shred_version = 0`.
   - *Fix*: Added native 21-byte TCP `ip_echo` probing (`crates/solana-light-p2p/src/gossip.rs`) against the gossip port before pulling, recovering both cluster `shred_version` and external IP automatically.
2. **Post-auth `CrdsFilter` bucket sweep acceleration**:
   - *Symptom*: With `MIN_PULL_REQUEST_MASK_BITS = 6` (64 bloom buckets) and a 150 ms tick, discovering a 1-node localnet validator took up to `9.6 s` in the worst case; unconditionally bursting 8 buckets/tick flooded unauthenticated mock peers before Ping/Pong finished.
   - *Fix*: Tracked `authed_peers: HashSet<SocketAddr>` and burst 8 filter buckets per tick only *after* Ping/Pong auth completes while `table.len() < 4`, bringing 1-node localnet discovery down to `~1.0–1.5 s` and boosting 5-second Mainnet-Beta peer discovery from `176` to `1,009` peers.
3. **SSRF hardening discovered from live Mainnet-Beta gossip**:
   - *Symptom*: Live Mainnet-Beta peer `AcxcceVWVMvNo8JmPndQXbp27vLGxpfdxw5BpwBzSLV` advertised `"rpc": "127.0.0.1:7211"` in its `ContactInfo`. Enabling `--discover-rpcs` on public clusters without IP filtering would let arbitrary gossip peers steer the HTTP router at loopback, RFC1918, or cloud IMDS (`169.254.169.254`) targets.
   - *Fix*: Filtered non-public IPv4/IPv6 (including loopback, private, link-local, CGNAT, and IPv4-mapped IPv6) inside `ClusterTable::public_rpc_urls()` with regression coverage in `crates/solana-light-p2p/tests/p2p_unit.rs`.
4. **Hedged router retry loop after immediate endpoint failure**:
   - *Symptom*: When endpoint #0 failed immediately (`ECONNREFUSED`), the initial hedging branch exited into a sequential loop instead of hedging endpoint #1 against endpoint #2.
   - *Fix*: Wrapped tail hedging inside `while idx < urls.len()` in `crates/solana-light-read/src/router.rs`, verified by failing around a dead endpoint and a 250 ms stalled endpoint in `< 50 ms`.
5. **Rent-exempt minimum in live QUIC transfer test**:
   - *Symptom*: First live QUIC transfer of `123,456` lamports to a fresh keypair landed on-chain via QUIC but failed execution with `InsufficientFundsForRent` (below `890,880` lamports rent-exempt minimum for a 0-byte account).
   - *Fix*: Tested with `1,000,000` (live crate test) and `1,500,000` lamports (CLI release E2E), confirming clean `Ok` execution and exact recipient balance without RPC `sendTransaction`.

## Reusable Patterns

- **Zero-bloat pure Rust Solana wire crate**: Writing self-contained Gossip, Repair, Merkle Shred, Entry/Tx, and RFC 8410 Ed25519 X.509 codecs (`solana-light-wire`, 57 crates) avoids 450+ transitive Agave dependencies and compiles cleanly in seconds.
- **Dual Agave v3.0 + v4.0/Alpenglow CRDS tolerance**: Skipping legacy CRDS variants (`0..=9`, `12..=13`) while parsing `ContactInfo` v2 (`11`, including `SOCKET_TAG_ALPENGLOW = 13`) and `SnapshotHashes` (`10`) lets one binary interoperate cleanly with both `solana-test-validator 3.0.15` and Mainnet-Beta Agave `4.5.0`.
- **Single-batch coalescing + zero-byte balance slicing**: Routing `getBalance` through `dataSlice { offset: 0, length: 0 }` and coalescing concurrent reads into `base64+zstd` `getMultipleAccounts` eliminates account payload transfers for balance queries and collapses bursts into one RPC round trip.

## Known Limits and Follow-Up Checks

- **No trustless single-account state proof**: Due to `SIMD-0215` (Accounts Lattice Hash) and `SIMD-0223`, live account reads remain trust-assumed against the configured or Gossip-discovered RPC endpoints (mitigated operationally via multi-endpoint hedging). Re-evaluate if Solana activates a verifiable state-proof SIMD or Votor/Alpenglow light block-id verification.
- **Mainnet unstaked SWQoS contention**: Unstaked QUIC identities compete in validators' unstaked TPU pool; operators targeting guaranteed mainnet write inclusion should pass a staked `--identity <keypair.json>` or enable `--rpc-fallback` as a safety net.
- **Follow-up**: Add optional Alpenglow Votor BLS certificate verification once public mainnet certificate gossip/RPC endpoints stabilize across validator releases, and add multi-RPC quorum comparison mode (`--quorum N`) for paranoid read cross-checking.
