# Changelog

All notable changes to sqlson are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
with pre-1.0 release conventions documented in [CONTRIBUTING.md](CONTRIBUTING.md).

## [Unreleased]

### Added

- Parser expression-nesting depth limit and expression-node budget with tests,
  preventing stack overflow from deeply nested parentheses, unary operators,
  casts, functions and long flat binary chains.
- CHANGELOG, ROADMAP and CONTRIBUTING documents, including the release
  checklist and tag convention.
- `ScanRequest` and `Catalog::scan_with` as a backward-compatible scan
  pushdown seam; the default implementation delegates to `Catalog::scan`, and
  the executor routes scans through it with an opaque predicate hint.
- Shared comparison and int-to-float widening helpers in `sqlson-types`, with
  exact mixed int/float comparisons beyond 2^53 and boundary tests through the
  executor and facade.
- Exact mixed int64/float64 join-key equality and hashing, with unit and
  integration tests covering `±2^53`, `NaN`, `i64::MAX` and residual equality
  agreement.
- Tests for UTF-8 scalar parsing, header/width inference errors, sampling
  limits, duplicate output headers, empty-string cast semantics and cast
  boundary behavior beyond 2^53.

### Changed

- Documentation now accurately describes logical predicate pushdown and the
  executor's `FilterStream`; storage only performs projection pushdown.
- The Nix package version is derived from `Cargo.toml` instead of being
  duplicated in `nix/workspace.nix`.
- CSV mappings are opened once and retained by the table and scan streams, with
  the unsafe mmap boundary isolated in `MappedFile::open` and the
  `unsafe_code` allow scoped to that function only.
- Scalar cast rules are centralized in `Value::cast_to` and shared by the
  executor; comparison and numeric widening are centralized in
  `sqlson-types`; `CastTarget` parsing reuses `DataType::parse`.
- Join-key coercion no longer casts integers to `float64`; `Key` equality and
  hashing now match exact mixed numeric `compare_values` results.
- `Value::parse_scalar` preserves UTF-8 text verbatim, including surrounding
  whitespace, while trimming typed scalar input.
- Output headers are guaranteed unique by disambiguating repeated names with
  `_2`, `_3`, ... suffixes, so JSON output cannot overwrite duplicate keys;
  the facade docs now describe the suffix behavior.
- The REPL derives interactivity from the passed stream/flag instead of
  inspecting process stdin.

### Fixed

- Removed a tautological header-length check in schema inference and clarified
  row-width mismatch error messages.
- Fixed JSON output losing columns when two result headers had the same name.
- Fixed hash joins rounding integer keys to `float64`, which could match
  integers beyond `2^53` to nearby float keys and disagree with exact mixed
  `NaN` and `i64::MAX` boundary comparisons.
- Fixed REPL prompts and banner leaking into non-interactive/captured input
  runs when process stdin happened to be a terminal.

## [0.1.0]

### Added

- Initial 9-crate workspace with lexer, parser, logical/physical planner,
  vectorized executor, mmap CSV storage, embedding facade, CLI and integration
  tests.
- `SELECT` projections, `WHERE`, `GROUP BY`, aggregates, `DISTINCT`, `HAVING`,
  `ORDER BY` expressions/ordinals/aliases, `LIMIT`, `INNER`/`LEFT`/`RIGHT`/`FULL`
  joins, `CAST` and scalar functions.
- CSV schema inference with type overrides, delimiter and sample-row options.
- CLI with table, CSV and JSON output plus a basic REPL, and a Nix flake with
  fmt, clippy, test and package checks.

[Unreleased]: https://github.com/4ster-light/sqlson/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/4ster-light/sqlson/releases/tag/v0.1.0
