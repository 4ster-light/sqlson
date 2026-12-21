# Contributing

Thanks for helping improve sqlson. The project is a small Rust workspace, so
changes should stay focused, documented and covered by tests.

## Development setup

The toolchain is selected by `rust-toolchain.toml`; Nix and rustup agree on it.
You can work either inside the Nix development shell or with a local Rust 1.85+
toolchain.

```console
nix develop
cargo test --workspace
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo fmt --all --check
nix flake check -L
```

`nix flake check -L` runs the same formatting, clippy and test checks in the
Nix sandbox plus the CLI package build. Run `cargo fmt --all` before opening a
pull request.

## Change guidelines

- Keep the dependency graph layered: `types` at the bottom, then lexer, parser,
  storage and planner, then executor, facade and CLI. Do not add a dependency
  that points back up the graph.
- Public items in crates with `#![deny(missing_docs)]` need doc comments.
- Add focused unit tests next to the code and end-to-end tests under
  `crates/sqlson-integration-tests/tests/` when behavior crosses crate
  boundaries.
- Update `README.md`, `ROADMAP.md` and `CHANGELOG.md` when a change affects
  documented behavior, planned work or release notes.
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
- Crates are `publish = false`; releases are distributed from the repository
  and Nix flake, so there is no crates.io publish step.

## Release checklist

1. Ensure the working tree is clean and up to date with `main`.
2. Update `version` in the root `Cargo.toml` if needed; confirm every member
   crate uses `version.workspace = true`.
3. Move `CHANGELOG.md` entries from `[Unreleased]` into a dated version section
   and update the comparison links.
4. Run all checks:

   ```console
   cargo fmt --all --check
   cargo clippy --workspace --all-targets --all-features -- -D warnings
   cargo test --workspace
   nix flake check -L
   nix build
   ```

5. Verify the built binary reports the expected version with
   `result/bin/sqlson --version`.
6. Commit the release preparation (for example `Release vX.Y.Z`).
7. Create an annotated tag: `git tag -a vX.Y.Z -m "sqlson vX.Y.Z"`.
8. Push the commit and the tag, then confirm CI is green for the tagged commit.
