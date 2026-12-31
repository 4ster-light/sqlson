# Changelog

All notable changes to sqlson are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
with pre-1.0 release conventions documented in [CONTRIBUTING.md](CONTRIBUTING.md).

## [Unreleased]

## [0.2.0] - 2026-12-31

### Added

- Sandboxed CLI and read-only engine controls: `CsvCatalog::open_read_only`,
  `DirectoryCatalog::open_read_only`, `Engine::open_read_only`,
  `Engine::open_read_only_with`, `Engine::read_only`, `Engine::is_read_only`,
  plus `--read-only`, `--no-copy`, and `--copy-dir DIR` CLI flags.
- Query execution budgets on `ExecutionConfig` and `Engine` (`with_timeout`,
  `with_max_output_rows`, `with_max_memory_bytes`, `with_execution_config`) and
  CLI flags (`--timeout`, `--max-rows`, `--max-memory`), backed by
  `Error::ResourceLimit` with worker-pool cancellation and operator memory
  tracking.
- Streaming `jsonl` (NDJSON) output format (`--format jsonl` / `--mode ndjson` /
  `.mode jsonl` via `Engine::execute_stream`) and structured JSON error
  reporting (`--error-format json`) across one-shot and REPL modes.
- Opt-in row-level CSV lineage columns (`_file` and `_line`) via
  `CsvOptions::with_lineage_columns` and `--lineage`, plus `file:line:column`
  coordinates (`Error::csv_at` and optional `Error::Csv::column`) across CSV
  parse, header, width, UTF-8, and type-cast diagnostics.
- Optional `parquet` Cargo feature on `sqlson` (`default = ["parquet"]`):
  disabling default features (`default-features = false`) compiles the pure-Rust
  CSV engine with zero Apache Arrow or Parquet dependencies, with CI and
  `just check` coverage.
- Design Pillars, Explicit Non-Goals, and `v0.2.0`–`v0.3.0` milestones in
  `ROADMAP.md`, plus sharpened "Why sqlson?", zero-Arrow embedding, and
  sandboxed/agent SQL documentation in `README.md`, `AGENTS.md`, crate
  metadata, and CLI `--help`.
- `CopyPolicy` (`AllowAll`, `Disabled`, `ConfinedTo`) on `Engine` to restrict
  `COPY FROM`/`COPY TO` filesystem access for embedded and agent workloads.
- `CsvOptions::max_decompressed_bytes` (default 512 MiB) to bound `.csv.gz`
  decompression against gzip bombs.
- `SQLSON_TABLE_V2` table checkpoint checksums (keeping `V1` backward-compatible
  decoding) and remaining-byte allocation bounds in `.tbl`/WAL deserialization.
- Lexer input size (`MAX_SQL_BYTES`, 1 MiB) and token count (`MAX_TOKENS`,
  65,536) caps in `sqlson-lexer`.
- Shared `sqlson_types::io` utilities (`write_atomic` using `create_new(true)`,
  `sync_all`, and directory sync; `validate_csv_delimiter`; `csv_quote_field`).
- `AGENTS.md`, `SECURITY.md`, `CODE_OF_CONDUCT.md`, `docs/benchmarks.md`,
  `justfile`, `deny.toml`, `.editorconfig`, `rustfmt.toml`, Dependabot config,
  PR/issue templates, `CODEOWNERS`, `[package.metadata.binstall]` metadata,
  and dedicated `.github/workflows/{checks,security,release}.yml` pipelines.
- `cargoDoc` (`-D warnings`) and `nix-lint` (`nixfmt`, `statix`, `deadnix`)
  checks in `nix/checks.nix`, plus dev tools in `nix/devshell.nix`.

### Changed

- Replaced `.github/workflows/ci.yml` with PR-driven `checks.yml` (with
  `magic-nix-cache-action`, MSRV `1.85` check, cross-platform macOS/Windows
  tests, `actionlint`, and `markdownlint-cli2`).
- Tightened `[workspace.lints]` (`missing_docs`, `undocumented_unsafe_blocks`,
  `dbg_macro`, `todo`, `unimplemented` denied), removed redundant per-module
  test `#![allow(...)]` attributes, and extracted large inline test modules in
  `sqlson-cli` and `sqlson-storage`.
- `History` creates Unix history files with `0600` permissions and compacts
  on-disk history when it exceeds `2 * MAX_HISTORY` lines.
- `DirectoryCatalog` now serializes in-process writes across CSV and Parquet
  overlays with a dedicated write lock.

### Fixed

- Fixed `benches/vectorized.rs` comparing default worker counts against itself
  by pinning the baseline to `Engine::with_workers(1)` and printing raw times.
- Fixed CLI `Float64` formatting collapsing tiny non-zero floats (e.g. `1e-16`)
  to `0.0`.
- Fixed post-commit checkpoint write/remove failures misreporting already-synced
  WAL commits as failed.
- Fixed REPL tab-completion table lists going stale after `CREATE`/`DROP TABLE`,
  naive `;` termination inside quotes/comments, and outdated `.help` text.
- Fixed pathless `-q` queries swallowing SQL syntax errors when `.` contains
  invalid CSV files.
- Fixed UTF-8 BOM stripping (applied only to header column 0, and also in
  `COPY FROM`), invalid CSV delimiter acceptance (`"`, `\n`, `\r`, `\0`),
  unbounded CSI escape parameter collection in the REPL terminal editor, and
  overlong table names exceeding filesystem limits.
- Fixed broken README TOC anchor (`#parquet-tables`) and nonexistent
  `examples/parquet_sales` snippet.

## [0.1.0] - 2026-12-28

### Added

- Initial workspace with lexer, parser, logical/physical planner, vectorized
  executor, mmap/buffered CSV storage, Parquet backend, embedding facade, CLI
  and integration tests (Milestones 0.1–0.10).
- Core SQL surface: `SELECT` projections, `WHERE`, `GROUP BY`, aggregates,
  `DISTINCT`, `HAVING`, `ORDER BY` expressions/ordinals/aliases, `LIMIT`,
  `INNER`/`LEFT`/`RIGHT`/`FULL` joins, `CAST` and scalar functions (`lower`,
  `upper`, `length`, `abs`, `round`, `floor`, `ceil`, `coalesce`).
- CSV schema inference with type overrides, delimiter and sample-row options,
  CLI with table/CSV/JSON output plus a REPL, and a Nix flake with fmt, clippy,
  test and package checks.

- Parquet read parity in `sqlson-parquet`: `DECIMAL128` (precision <= 38, scale
  0..=18), `DATE32`/`DATE64`, and naive/UTC `TIMESTAMP` (s/ms/us/ns) decoding;
  multi-file Parquet table directories and `ParquetCatalog::open_file`;
  aggregated `Catalog::table_statistics` from Parquet row-group metadata; and
  `Catalog::scan_with` / `Catalog::scan_morsels` pushdown with conservative
  row-group pruning, row-level `ScanExpr` filtering and limit enforcement.
- `COPY ... TO/FROM 'file.parquet' [WITH (FORMAT PARQUET)]` (with format
  inferred from a `.parquet` extension when omitted and atomic temp-file
  writes), keeping `sqlson-storage` and `sqlson-executor` free of Parquet
  dependencies.
- Composite `DirectoryCatalog` (re-exported from `sqlson`) so `Engine::open`
  and the CLI auto-discover CSV, `.csv.gz`, and Parquet tables (including
  multi-file subdirectories) together with `.sqlson` write overlays and durable
  drop tombstones over root Parquet tables, rejecting duplicate stems across
  formats. `--parquet` and `Engine::open_parquet` remain as Parquet-only mode.
- Single-file opening (`Engine::open` / `Engine::open_with` for `.csv`,
  `.csv.gz`, `.parquet`) and `Engine::open_empty()` so the CLI supports
  single-file paths and omits `PATH` cleanly for `FROM`-less queries.
- REPL tab completions for `COPY`, `FORMAT`, and `PARQUET`.

- Zero-dependency proleptic Gregorian `Date` (`i32` days since `1970-01-01`) and
  naive/UTC `Timestamp` (`i64` microseconds since `1970-01-01 00:00:00`) types
  in `sqlson-types` (re-exported from `sqlson`), covering `0001-01-01` through
  `9999-12-31` with Euclidean pre-1970 handling, exact cross-type comparisons,
  consistent `Key` equality/hashing across midnight `Date`/`Timestamp` pairs,
  and `Array::Date`/`Array::Timestamp` columns.
- ISO-8601 CSV inference for `date` (`YYYY-MM-DD`) and `timestamp`
  (`YYYY-MM-DD[T ]HH:MM:SS[.f{1..9}][Z]`), promoting `date`+`timestamp` to
  `timestamp` and supporting `--type table.col=utf8` overrides.
- Contextual SQL `DATE '...'` and `TIMESTAMP '...'` literals (keeping `date`
  and `timestamp` unreserved as column names), `CAST(... AS date|timestamp)`,
  date arithmetic (`date + int`, `int + date`, `date - int`, `date - date`),
  `date_trunc`, `extract(field FROM expr)` / `extract('field', expr)` /
  `date_part`, and `Date`/`Timestamp` join-key coercion.
- WAL/checkpoint persistence tags (6 and 7), `COPY TO` CSV formatting, CLI
  table/CSV/JSON formatting, REPL keyword completions, and integration tests in
  `tests/temporal.rs`.

- Everyday SQL expressions and clauses: searched and simple `CASE ... WHEN ... THEN ... [ELSE ...] END`
  with short-circuit branch evaluation, `[NOT] LIKE` / `[NOT] ILIKE` with
  optional contextual `ESCAPE`, `[NOT] BETWEEN ... AND ...`, `[NOT] IN (value, ...)`
  value lists with SQL three-valued null semantics, `OFFSET` (in either
  `LIMIT ... OFFSET ...` or `OFFSET ... LIMIT ...` order), and `FROM`-less
  `SELECT` queries backed by `EmptyRelation` and zero-column `Batch` row counts.
- Scalar string and null helper functions: `substr`/`substring`, `trim`,
  `ltrim`, `rtrim`, `concat`, `replace`, and `nullif`.
- Set operations: `UNION [ALL]`, `INTERSECT [ALL]`, and `EXCEPT [ALL]` with
  standard precedence (`INTERSECT` tighter than `UNION`/`EXCEPT`), parenthesized
  branches, pairwise numeric type promotion, and outer `ORDER BY`, `LIMIT`, and
  `OFFSET`.
- Aggregate modifiers: `DISTINCT` (including `COUNT(DISTINCT expr)`) and
  contextual `FILTER (WHERE predicate)` with projection-pruning preservation.
- End-to-end integration tests in `tests/expressions_and_sets.rs` covering all
  Milestone 0.8 features and parallel-vs-serial parity.

- Parallel morsel-driven execution, enabled by default (one worker per
  available CPU) and configurable with `Engine::with_workers`,
  `Snapshot::execution_config` and `ExecutionConfig`: a shared worker pool
  with bounded in-flight work, ordered result collection, first-error-in-order
  reporting and cancellation on stream drop.
- `Catalog::scan_morsels` / `ScanMorselSource` / `ScanMorsel` (with a default
  `Ok(None)`), CSV record-range morsels, written-table page morsels and
  Parquet row-group morsels; `hash_keys` and the canonical key hash contract
  in `sqlson-types`.
- Parallel paths for filter/project, hash-join probing, grouped aggregation
  and stable sorting, with serial fallbacks; `DISTINCT`, join build,
  single-group aggregates and nested worker subqueries remain serial.
- Differential and concurrency integration tests (`tests/parallel.rs`) and a
  worker-count comparison in the vectorized benchmark.
- `WITH` common table expressions (single and multiple, optional column lists,
  earlier definitions visible to later ones and nested `WITH` scopes), derived
  tables in `FROM`/joins with aliases and optional column lists, and scalar,
  `IN` and `EXISTS` expression subqueries.
- Correlated subqueries, including correlation across nested query blocks and
  references to grouped outer columns, with linear per-subquery correlation
  parameters in the physical plan.
- SQL null semantics for `IN`/`NOT IN` (empty sets, null left operands and
  nulls in subquery results), scalar-subquery cardinality/column validation and
  query-nesting depth limiting.
- Integration tests covering CTE shadowing, derived-table aliases, scalar/IN/
  EXISTS correlation, null semantics, name-resolution errors and unsupported
  feature errors.
- Exact `decimal` type (`DataType::Decimal`, `Value::Decimal`, `Decimal`) backed
  by a scaled `i128` with 38-digit precision and 18-digit scale: parsing,
  formatting, `CAST`, CSV scalar parsing, exact comparisons and ordering
  against `int64`/`decimal`/`float64`, checked arithmetic with rounding
  division, `abs`/`round`/`floor`/`ceil`, aggregates (`sum`, `avg`, `min`,
  `max`), grouping/join keys and `ORDER BY` support, with boundary tests for
  precision, scale, overflow, casting, comparison and nulls.
- Decimal SQL literals and `CAST(... AS decimal)` (with `numeric`/`dec`
  aliases) in the parser and planner, plus exact numeric join keys:
  `int64`/`decimal` pairs coerce to `decimal`, while mixed keys involving
  `float64` compare and hash exactly without lossy widening.
- CSV schema inference detects fixed-point decimal notation as `decimal` and
  promotes `int64`/`decimal`/`float64` mixtures to their common numeric type;
  the rules are documented in the README and storage docs.
- CLI JSON output preserves exact decimal digits via `serde_json`'s
  `arbitrary_precision` feature; table and CSV output use the decimal text
  formatting.
- CSV storage supports gzip-compressed `.csv.gz` files (decompressed once into
  memory at open via `flate2`), multi-file tables named after a direct
  subdirectory of CSV/gzip parts sorted lexicographically, configurable
  exact-match null markers (`CsvOptions::null_markers`,
  `with_null_marker`/`with_null_markers`, CLI `--null-marker`), and optional
  headerless mode (`CsvOptions::has_header`/`with_header`, CLI `--headerless`)
  with generated `column1`, `column2`, ... names.
- Tests for gzip discovery/decompression errors, multi-file ordering, header
  validation and duplicate table names, null-marker inference and scanning,
  headerless inference/scan errors and overrides, and CLI/facade wiring.
- Parquet backend crate `sqlson-parquet` implementing `Catalog` over
  directories of `.parquet` files: metadata-driven schema and nullability
  mapping, projection pushdown into the Parquet reader, nullable column
  decoding into `Batch`/`Value`, and a dedicated `Error::Parquet` error for
  malformed files and unsupported column types.
- `Engine::open_parquet` and the CLI `--parquet` flag for querying Parquet
  directories; CSV directories remain the default and CSV-only options
  (`--delimiter`, `--sample-rows`, `--type`, `--headerless` and
  `--null-marker`) are rejected with `--parquet`.
- Generated Parquet fixture tests in `sqlson-parquet`, the integration suite
  and the CLI, including a shared SQL smoke suite that compares CSV and
  Parquet results. The `parquet` 59.3.3 crate with `arrow-array`/`arrow-schema`
  is pinned to preserve the Rust 1.85 MSRV and bring in the default Parquet
  compression codecs.
- Durable write mode: `CREATE TABLE [IF NOT EXISTS] ... AS SELECT`,
  `CREATE TABLE ... (columns...)`, `INSERT ... VALUES`, `INSERT ... SELECT`,
  `COPY table [(columns)] FROM|TO 'file.csv' [WITH (FORMAT CSV, DELIMITER,
  HEADER)]`, `COPY (SELECT ...) TO` and `DROP TABLE [IF EXISTS]` with a mutable
  catalog. Written tables are stored under `.sqlson` and shadow a root CSV of
  the same name without modifying root CSV files.
- Checksummed append-only WAL (`.sqlson/wal.log`), atomic temporary+rename
  table checkpoints with LSNs, interruption-safe recovery/truncation of partial
  WAL tails, stale-checkpoint replay and durability across reopen.
- Bounded LRU buffer pool for decoded written-table pages
  (`CsvOptions::buffer_pool_pages`) and immutable catalog read snapshots exposed
  through `Engine::snapshot` with consistent per-statement snapshots for
  concurrent readers.
- Facade and CLI support for write statements: `Engine::execute` reports
  affected rows, `Engine::query` accepts writes, `Engine::plan_statement` plans
  them, CLI one-shot and REPL runs execute writes, and `--explain` renders write
  plans.
- Integration and unit tests covering write statements, reopen durability,
  root-CSV overlay inserts, COPY round trips, DROP behavior, interrupted WAL
  tails, stray checkpoint temp files, stale checkpoint replay, buffer pool
  eviction and concurrent snapshot reads.
- `SelectionVector` and late-materialized filtered projection:
  filtered projections evaluate predicates over the full batch, build a
  selection vector, and gather only projection-referenced columns for
  surviving rows.
- `StringDictionary` plus dictionary-encoded text keys for hash joins,
  `GROUP BY` and `DISTINCT`, avoiding per-row owned string keys; float keys
  keep canonical bits while numeric and decimal keys keep exact `Key`
  equality semantics.
- Radix-partitioned hash joins over a columnar materialized build side with
  dictionary-encoded text keys, preserved probe/build row order and
  column-wise outer-join gathering.
- The executor uses cached `Catalog::table_statistics` row counts as a join
  build-size/radix-partition hint alongside join-order build-side selection.
- End-to-end vectorized execution tests and a dependency-free `vectorized`
  benchmark target in `sqlson-integration-tests`.
- CLI quality-of-life features: file-backed REPL history with history navigation
  (`--history-file`, `SQLSON_HISTORY`, and an XDG state default for interactive
  sessions), tab completion for SQL keywords, functions, table names, dot
  commands and `.mode` arguments, `.mode [table|csv|json]` (plus a `--mode`
  alias for `--format`), one-shot `-o/--output FILE`, and REPL
  `.output [FILE|stdout]` redirection with append-within-session semantics.
- CLI and integration tests covering non-interactive invocation, `.mode`,
  `.output`, `--output`, `--history-file`, completion, history and help output.
- Parser expression-nesting depth limit and expression-node budget with tests,
  preventing stack overflow from deeply nested parentheses, unary operators,
  casts, functions and long flat binary chains.
- CHANGELOG, ROADMAP and CONTRIBUTING documents, including the release
  checklist and tag convention.
- `ScanRequest` and `Catalog::scan_with` as a backward-compatible scan
  pushdown seam; the default implementation delegates to `Catalog::scan`, and
  the executor routes scans through it with structured predicate, limit and
  statistics hints.
- Dependency-safe `ScanExpr`, `ScanOperand`, `ScanComparison`, `TableStatistics`
  and `ColumnStatistics` types in `sqlson-types`, plus default
  `Catalog::supports_scan_pushdown` and `Catalog::table_statistics` methods that
  preserve existing catalog implementors.
- Join-order and hash build-side selection for inner joins: maximal inner-join
  regions are flattened, leaf cardinalities come from `Catalog::table_statistics`
  when available with deterministic selectivity heuristics otherwise, and the
  smaller estimated input is placed on the right (build) side. Outer joins and
  `ON` predicates preserve their semantics; physical plans and `EXPLAIN` show
  the selected order and `build=right`.
- CSV-side pushdown of supported comparisons, `IS [NOT] NULL`, boolean
  combinations and limits through `Catalog::scan_with` for single-file,
  multi-part, gzip/buffered, headerless and configured-null-marker tables,
  including exact mixed numeric and decimal comparisons, with residual
  predicates still evaluated by `FilterStream`; cached row/column statistics
  cover all parts and prune CSV scans proven empty when the statistics hint is
  set.
- Unit and integration tests covering executor pushdown requests, CSV
  projection-aware predicate and limit filtering, multi-part/gzip/headerless/
  null-marker pushdown, decimal and mixed numeric comparisons, statistics
  pruning, residual predicates, catalogs that ignore hints and exact mixed
  numeric comparisons.
- Unit and integration tests for statistics-driven join ordering, deterministic
  fallbacks, build-side choice, wildcard column order and outer-join/`ON`
  preservation under reordering.
- Shared comparison and int-to-float widening helpers in `sqlson-types`, with
  exact mixed int/float comparisons beyond 2^53 and boundary tests through the
  executor and facade.
- Exact mixed int64/float64 join-key equality and hashing, with unit and
  integration tests covering `±2^53`, `NaN`, `i64::MAX` and residual equality
  agreement; decimal keys extend the same exact cross-type equality and
  hashing with canonical cross-scale decimal hashes.
- Tests for UTF-8 scalar parsing, header/width inference errors, sampling
  limits, duplicate output headers, empty-string cast semantics and cast
  boundary behavior beyond 2^53.
- Buffered CSV read fallback when a read-only memory map cannot be created,
  plus `ReadMode::Buffered` (`CsvOptions::with_read_mode`) to force buffered
  reads for tests and environments where mapping is unavailable. Mmap remains
  the default path and scans use the same stream interface.

### Changed

- CSV columns containing decimal notation now infer as `decimal` instead of
  `float64`; exponent notation remains `float64` and `--type
  table.column=float64` can restore the previous type when needed.
- CSV table scanning now concatenates multiple parts across gzip or mapped
  sources while retaining each source for the scan lifetime; table discovery
  recognizes `.csv.gz` files and multi-file table directories. Plain CSV
  parts still honor `ReadMode::Auto`/`ReadMode::Buffered` with mmap fallback,
  while gzip parts are always decompressed into memory. `CsvOptions` new
  fields default to the previous header and empty-field-null behavior.
- README documents CSV table naming, multi-file directory conventions,
  headerless generated columns, null-marker matching and the new CLI flags;
  ROADMAP milestone 0.4 tracks the completed CSV formats work.
- Numeric coercion is documented in one place: values keep parsed decimal
  scale for display, comparisons across `int64`/`decimal`/`float64` are exact,
  and arithmetic widens through `int64` -> `decimal` -> `float64`.
- The parser AST now models CTEs, derived tables and expression subqueries; the
  planner carries planned subqueries and outer references in logical
  expressions, and the executor evaluates subqueries with an execution context
  carrying correlation parameters.
- CTE and derived-table subplans are optimized independently while predicate
  pushdown and projection pruning continue to account for columns referenced
  from correlated subqueries.
- Documentation now describes logical predicate pushdown, the structured
  `ScanExpr` hand-off through `Catalog::scan_with`, CSV-side predicate/limit
  and statistics pushdown (across multi-part, gzip/buffered, headerless and
  configured-null-marker tables) and the executor's `FilterStream` for
  residual predicates.
- Documentation now describes CTEs, derived tables, expression subqueries and
  their current limits (non-recursive CTEs, subquery-only `IN`, uncorrelated
  derived tables/CTE bodies, inlined/uncached subquery execution), alongside
  storage-side CSV pushdown through `Catalog::scan_with`.
- `Catalog` gained optional write methods with default implementations that
  return an unsupported error, keeping existing read-only catalogs compatible;
  `CsvCatalog` implements them with durable commits and `CatalogSnapshot`
  provides read-only snapshot scans.
- Documentation now covers write statements, `.sqlson` durability and recovery
  guarantees, buffer pool and snapshots, root-CSV overlay semantics and
  remaining single-writer/WAL-compaction limits.
- Interactive REPL input now uses a minimal raw-mode line editor on Unix
  (scoped `libc` termios handling; `libc` was already in the lockfile) while
  non-terminal input keeps plain line reads with no prompts or banner. History
  persistence is only enabled for interactive sessions or when a history file is
  configured explicitly, and completion is only active in the interactive
  terminal editor.
- The Nix package version is derived from `Cargo.toml` instead of being
  duplicated in `nix/workspace.nix`.
- The executor fuses filtered scans and `Filter` nodes feeding a `Project`
  into a single late-materializing `FilterProjectStream`; aggregate, distinct,
  limit and filter operators use selection vectors.
- Hash joins materialize the build side column by column instead of as owned
  row vectors, and outer-join output is gathered by column without changing
  row order or null semantics.
- `sqlson-types` adds `SelectionVector`, `StringDictionary`, batch gather
  helpers (`Batch::gather`, `Batch::take_selection`, `Array::take_optional`),
  zero-copy `Array::value_ref` and `ArrayBuilder::append_array`, with decimal
  columns supported throughout.
- Documentation describes the vectorized execution paths, selection-vector
  late materialization, radix/dictionary joins and the cached statistics hints.
- Physical plan displays annotate hash joins with `build=right`, and README and
  ROADMAP document the join-order selection rules and statistics seam.
- CSV mappings or buffered copies are retained by the table and scan streams,
  with the unsafe mmap boundary isolated in `MappedFile::open` and the
  `unsafe_code` allow scoped to that function only.
- Scalar cast rules are centralized in `Value::cast_to` and shared by the
  executor; comparison and numeric widening are centralized in
  `sqlson-types`; `CastTarget` parsing reuses `DataType::parse`.
- Join-key coercion no longer casts integers or decimals to `float64`;
  `int64`/`decimal` keys coerce to `decimal`, and `Key` equality and hashing
  now match exact mixed numeric `compare_values` results across `int64`,
  `decimal` and `float64`.
- `Value::parse_scalar` preserves UTF-8 text verbatim, including surrounding
  whitespace, while trimming typed scalar input.
- Output headers are guaranteed unique by disambiguating repeated names with
  `_2`, `_3`, ... suffixes, so JSON output cannot overwrite duplicate keys;
  the facade docs now describe the suffix behavior.
- The REPL derives interactivity from the passed stream/flag instead of
  inspecting process stdin.
- The embedding `Engine` holds an `Arc<dyn Catalog>`, so CSV and Parquet
  backends share the same execution path; `ParquetCatalog` is re-exported from
  the facade and documented in the README and roadmap.

### Fixed

- Removed a tautological header-length check in schema inference and clarified
  row-width mismatch error messages.
- Fixed JSON output losing columns when two result headers had the same name.
- Fixed hash joins rounding integer keys to `float64`, which could match
  integers beyond `2^53` to nearby float keys and disagree with exact mixed
  `NaN` and `i64::MAX` boundary comparisons.
- Fixed REPL prompts and banner leaking into non-interactive/captured input
  runs when process stdin happened to be a terminal.

[Unreleased]: https://github.com/4ster-light/sqlson/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/4ster-light/sqlson/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/4ster-light/sqlson/releases/tag/v0.1.0
