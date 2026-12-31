# Task runner for sqlson (humans, CI, and coding agents).
# Run `just --list` to see all available recipes.

set shell := ["bash", "-euo", "pipefail", "-c"]

# List available tasks
default:
    @just --list

# Format Rust code
fmt:
    cargo fmt --all

# Verify Rust formatting
fmt-check:
    cargo fmt --all --check

# Run Clippy with all targets and features, denying warnings (plus zero-Arrow sqlson core)
lint:
    cargo clippy --workspace --all-targets --all-features -- -D warnings
    cargo clippy -p sqlson --no-default-features --all-targets -- -D warnings

# Run all workspace unit, integration, and doc tests (plus zero-Arrow sqlson core)
test:
    cargo test --workspace
    cargo test -p sqlson --no-default-features

# Build workspace docs, failing on broken intra-doc links or warnings
doc:
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
    RUSTDOCFLAGS="-D warnings" cargo doc -p sqlson --no-default-features --no-deps

# Check dependency licenses, bans, and sources (and advisories when online)
deny:
    cargo deny check

# Audit Cargo.lock against RustSec advisories
audit:
    cargo audit

# Verify the declared MSRV (Rust 1.85) compiles
msrv:
    cargo +1.85.0 check --workspace --all-targets

# Run the vectorized execution benchmark (1 worker vs default CPUs)
bench:
    cargo bench -p sqlson-integration-tests --bench vectorized

# Lint Markdown files using .markdownlint.json
lint-md:
    markdownlint-cli2 '**/*.md' '#target'

# Lint GitHub Actions workflows
lint-actions:
    actionlint

# Lint Nix files
lint-nix:
    nixfmt --check flake.nix nix/*.nix
    statix check .
    deadnix --fail .

# Run Nix flake checks (add -L to stream full build logs)
nix-check:
    nix flake check

# Run the full local pre-PR verification gate
check: fmt-check lint test doc
