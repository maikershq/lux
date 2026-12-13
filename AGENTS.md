# AGENTS.md

Guidance for AI agents working in `solana-light`.

## Purpose

Super-light Solana client in Rust optimized for low-latency, low-bandwidth data reads, with native P2P Gossip and Repair/Shred capabilities plus direct current-leader TPU QUIC transaction writes.

## Git workflow

- Follow `/coding-process`: specs -> tests (TDD) -> implementation -> format -> lint (0 warnings) -> README/docs updates -> commit + push.
- Commit each completed feature immediately as its own delivery unit; do not start the next feature while the current one is uncommitted.
- Stage explicit changed paths only (`git add path/to/file`); never `git add .` or `git add -A`.
- Use single-line conventional commit messages: `feat:`, `fix:`, `refactor:`, `docs:`, `test:`, `chore:`. No multi-line messages, no `Co-Authored-By`, no `--no-verify`.
- Before Git operations that contact SSH remotes, ensure an active `ssh-agent` with the repo-specific SSH key (`github.com-chainsona`).
- Push to `origin` (`git@github.com-chainsona:maikershq/solana-light.git`) and verify the remote contains the commit.

## Code quality rules

- Keep non-CSS/non-Markdown source files under 420 LOC.
- Keep binary and dependency footprint minimal: do not pull `solana-runtime`, `solana-ledger`, `solana-gossip`, `solana-client`, or `rocksdb`.
- Run `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, and `cargo test --workspace` before committing.

## Documentation

- New docs Markdown files use a 16-character UUIDv7 prefix (`<uuid16>-<readable-slug>.md`) under `docs/specs`, `docs/stories`, or `docs/plans`.
- Diagrams use PlantUML rendered to SVG (`.puml` beside `.svg` under `diagrams/<uuid16>/`). No Mermaid, no inline diagram code blocks, zero PlantUML deprecation warning boxes.
- Keep `docs/index.md` updated whenever docs change.
- Record architecture and protocol posture decisions in `docs/decisions.md`.
- Every quoted performance/footprint number must name its measurement (command, window, machine).
