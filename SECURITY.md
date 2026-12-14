# Security Policy

## Reporting a Vulnerability

Please report security vulnerabilities privately via [GitHub Security Advisories](https://github.com/maikershq/lux/security/advisories/new) rather than opening a public issue.

High-priority areas:

- BLS12-381 signature or Alpenglow `BlockFinalizationCert` verification bypasses (`lux-wire/src/bls.rs`).
- Ed25519 batch verification or Gossip eclipse / SSRF bypasses (`lux-p2p`).
- Quorum consensus / PARP equivocation handling flaws (`lux-read`).
- Untrusted input panics or unbounded memory growth in wire parsers or `lux serve`.

## Explicit Trust Boundaries

`lux` is a hybrid light client, not an SVM-executing validator. Solana's `SIMD-0215` Accounts Lattice Hash does not support compact single-account inclusion proofs; `lux` cryptographically verifies block finality certificates (`--verify-cert`) and mitigates untrusted RPC responses via multi-validator `--quorum N` and equivocation slashing, while live account reads still depend on the configured or Gossip-discovered RPC set.
