<!-- markdownlint-disable MD041 -->
## Summary

<!-- Briefly describe what this PR changes and why. -->

Closes #

## Changes

-

## Verification

- [ ] `cargo fmt --all --check`
- [ ] `cargo clippy --workspace --all-targets --all-features -- -D warnings`
- [ ] `cargo test --workspace`
- [ ] `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps`
- [ ] `nix flake check` (if Nix is available)

## Checklist

- [ ] Preserves the layered crate dependency graph (no upward edges; `sqlson-storage` and `sqlson-parquet` remain decoupled)
- [ ] Public items include doc comments and preserve MSRV 1.85 compatibility
- [ ] Focused unit and/or integration tests cover the change (including parallel-vs-serial parity if executor changed)
- [ ] Updated `README.md`, `ROADMAP.md`, and `CHANGELOG.md` (`[Unreleased]`) where applicable
