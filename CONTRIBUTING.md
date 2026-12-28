# Contributing

Thanks for helping improve `sqlson`. The project is a focused Rust workspace, so
changes should stay small, documented, and covered by tests. All contributors
are expected to follow the [Code of Conduct](CODE_OF_CONDUCT.md) and review
[AGENTS.md](AGENTS.md) for architectural and tooling invariants.

## Workflow (Issues & Pull Requests)

1. Open or pick an issue describing the bug or enhancement before large changes.
2. Create a topic branch from `main` and keep commits focused.
3. Open a pull request using the PR template. CI checks
   (`.github/workflows/checks.yml` and `.github/workflows/security.yml`) run on
   pull requests rather than on every direct push to `main`.

## Development setup

The toolchain is selected by `rust-toolchain.toml`; Nix and rustup agree on it.
You can work either inside the Nix development shell or with a local Rust 1.85+
toolchain.

```console
nix develop
just check
nix flake check
```

`just check` runs:

- `cargo fmt --all --check`
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`
- `cargo test --workspace`
- `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps`

`nix flake check` runs formatting, clippy, rustdoc, workspace tests, Nix lints
(`nixfmt`, `statix`, `deadnix`), and the CLI package build inside the Nix
sandbox. Pass `-L` (`--print-build-logs`) if you want Nix to stream full build
and test logs live (useful in CI or when debugging failures).

See [docs/benchmarks.md](docs/benchmarks.md) for running and reporting
benchmarks (`just bench`), and [SECURITY.md](SECURITY.md) for security
reporting and embedding threat-model guidelines.

## Change guidelines

- Keep the dependency graph layered and avoid increasing the crate count:
  `sqlson-types` at the bottom, then lexer, parser, storage, parquet and
  planner, then executor, facade and CLI. Do not add upward edges or couple
  `sqlson-storage` and `sqlson-parquet`.
- All public items require doc comments (`missing_docs = "deny"` at the
  workspace level) and must preserve MSRV `1.85` (Edition 2024).
- Add focused unit tests next to the code (or in a sibling `tests.rs` module)
  and end-to-end tests under `crates/sqlson-integration-tests/tests/` when
  behavior crosses crate boundaries.
- Update `README.md`, `ROADMAP.md` and `CHANGELOG.md` (`[Unreleased]`) when a
  change affects documented behavior, planned work or release notes.
- Keep SQL semantics explicit; if a coercion or cast rule changes, update the
  shared implementation in `sqlson-types` and add boundary tests.

## Versioning and tags

- `version` in the root `Cargo.toml` under `[workspace.package]` is the single
  source of truth for crate versions. All member crates inherit it with
  `version.workspace = true`, and `nix/workspace.nix` derives the Nix package
  version from that file. Do not hard-code the version elsewhere.
- While the project is pre-1.0, minor versions may include breaking internal or
  public API changes, and patch versions are used for fixes and compatible
  improvements. After 1.0, standard SemVer rules apply.
- Release tags use annotated tags named `vMAJOR.MINOR.PATCH`, for example
  `v0.2.0`. Tags are created only from a passing commit on `main`. Never move or
  overwrite an existing release tag; publish a new patch release instead.
- Pushing a `v*` tag triggers `.github/workflows/release.yml`, which verifies
  the tag matches `Cargo.toml`, builds release archives (Linux static musl and
  glibc, macOS arm64, Windows x86_64) compatible with `cargo-binstall`,
  generates `SHA256SUMS.txt`, and publishes a GitHub Release.

## Release checklist

1. Ensure the working tree is clean and up to date with `main`.
2. Update `version` in the root `Cargo.toml`; confirm every member crate uses
   `version.workspace = true`.
3. Move `CHANGELOG.md` entries from `[Unreleased]` into a dated version section
   and update the comparison links.
4. Run all checks:

   ```console
   just check
   just deny
   nix flake check -L
   nix build
   ```

5. Verify the built binary reports the expected version with
   `result/bin/sqlson --version`.
6. Open and merge the release preparation PR (`Release vX.Y.Z`).
7. Create and push an annotated tag on the merged `main` commit:
   `git tag -a vX.Y.Z -m "sqlson vX.Y.Z" && git push origin vX.Y.Z`.
8. Confirm `.github/workflows/release.yml` succeeds and verify the published
   GitHub Release assets and `SHA256SUMS.txt`.
