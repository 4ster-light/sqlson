# Benchmarks

`sqlson` includes a dependency-free end-to-end benchmark in
`crates/sqlson-integration-tests/benches/vectorized.rs` that compares
single-worker (`Engine::with_workers(1)`) against multi-worker execution
(default CPU count) and verifies ordered row-digest parity between both runs.

## Running Benchmarks

```console
just bench
# or:
cargo bench -p sqlson-integration-tests --bench vectorized
```

For reproducible numbers:

1. Run on an idle machine with consistent power/CPU governor settings.
2. Record the CPU model, logical core count, Rust compiler version (`rustc --version`),
   and commit SHA alongside any reported timings.
3. Compare before/after on the **same** commit baseline rather than against
   historical numbers measured on different hardware.
4. Keep the `distinct strings (control)` case near `~1.00x` — it stays serial
   and acts as a sanity check for measurement noise.

## Guidelines for PRs Touching Performance

- Include before/after output from `just bench` in the PR description when
  changing executor operators, morsel scheduling, hash joins, grouping, or
  storage scans.
- Do not assert wall-clock speed-ups in CI (runner contention makes timing
  assertions flaky); assert **semantic parity** between 1 worker and N workers
  in `crates/sqlson-integration-tests/tests/parallel.rs` instead.
