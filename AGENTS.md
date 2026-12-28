# AGENTS.md — Contributor & Coding-Agent Guide

This file is the working contract for humans and coding agents collaborating on `sqlson`.

## Architecture Invariants

- **Layered, acyclic crate graph** (do not increase the crate count or add upward dependencies):
  `sqlson-types` -> `{sqlson-lexer, sqlson-parser, sqlson-storage, sqlson-parquet, sqlson-planner}` -> `sqlson-executor` -> `sqlson` -> `sqlson-cli` (plus `sqlson-integration-tests` -> `sqlson`).
- Keep `sqlson-storage` and `sqlson-parquet` completely decoupled from each other and from the planner/executor. Shared seams (`Catalog`, `ScanRequest`, `ScanExpr`, `ScanMorselSource`, `write_atomic`, `validate_csv_delimiter`) live in `sqlson-types`.
- Keep modules focused and trim unnecessary boilerplate rather than adding new crates. Split large files (> 1,000 lines) internally into cohesive submodules when touching them.

## Non-Negotiable Code Rules

- **Safety:** Workspace denies `unsafe_code`, `clippy::unwrap_used`, `clippy::expect_used`, `clippy::panic`, `clippy::undocumented_unsafe_blocks`, `clippy::dbg_macro`, `clippy::todo`, `clippy::unimplemented`, and `missing_docs`.
- Only two narrow `unsafe` boundaries exist (`MappedFile::open` in `sqlson-storage` and `RawMode` in `sqlson-cli`). Do not add new `unsafe` blocks without an explicit design reason and `// SAFETY:` justification.
- **MSRV 1.85 (Edition 2024, resolver 3):** Do not introduce post-1.85 stdlib APIs or bump `parquet`/`arrow-*` past 1.85 compatibility unless intentionally bumping `rust-version` in `Cargo.toml`.
- **Resource bounds:** Persisted decoders, gzip decompression, lexer input/tokens, and terminal escape parsers must enforce explicit bounds against untrusted/corrupt inputs.
- **Atomic writes:** Use `sqlson_types::write_atomic` (`create_new(true)` + `sync_all` + rename + directory sync) rather than ad-hoc temp files.
- **Single version source:** `[workspace.package].version` in root `Cargo.toml` drives all crates and `nix/workspace.nix`.

## Verification Commands

Run `just check` (or individual commands) before opening or updating a PR:

```console
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
nix flake check
```

Additional gates in CI: `cargo +1.85.0 check --workspace --all-targets`, `cargo deny check`, `cargo audit`, `actionlint`, `markdownlint-cli2`, `nixfmt --check`, `statix`, and `deadnix`.

## Testing & Documentation Expectations

- Place focused unit tests next to the implementation (or in a sibling `tests.rs` module when a file grows large) and cross-crate behavioral tests in `crates/sqlson-integration-tests/tests/`.
- Any executor change must preserve parallel-vs-serial parity (verified with `Engine::with_workers(1)` vs default CPUs).
- Any persistence change must test crash/interruption recovery and checksum/corruption rejection.
- Update `README.md`, `ROADMAP.md`, and `CHANGELOG.md` (`[Unreleased]`) when changing user-visible behavior or SQL/CLI surface.

## Workflow & Known Constraints

- Work through GitHub Issues and Pull Requests (`checks.yml` runs on PRs; `release.yml` runs on `v*` tags).
- `.sqlson/` write mode is a single-writer-per-directory design; `DirectoryCatalog` serializes in-process writes across CSV/Parquet overlays.
- Embedded callers running untrusted SQL should configure `Engine::with_copy_policy(CopyPolicy::Disabled)` or `CopyPolicy::ConfinedTo(...)` and `ReadMode::Buffered` if backing files may be mutated externally.
