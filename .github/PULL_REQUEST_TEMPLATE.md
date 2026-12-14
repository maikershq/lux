## Summary

- What changed and why:

## Verification

- [ ] `cargo fmt --all -- --check`
- [ ] `cargo clippy --workspace --all-targets -- -D warnings`
- [ ] `cargo test --workspace`
- [ ] All touched `.rs` files remain `< 420 LOC`
- [ ] Stripped release binary (`cargo build --release --bin lux`) stays `< 8 MiB`
- [ ] Relevant spec/story/benchmark docs updated under `docs/`
