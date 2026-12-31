# Roadmap

This roadmap records design pillars, explicit non-goals, completed milestones,
planned work and acceptance criteria. Version numbers are targets, not
commitments; see [CONTRIBUTING.md](CONTRIBUTING.md) for versioning and tag
conventions.

## Design Pillars

`sqlson` is intentionally scoped around three reinforcing strengths rather than
trying to replicate a general-purpose analytical DBMS:

1. **Lean, readable pure-Rust core:** Layered, acyclic crates with strict safety
   lints (`unsafe_code = "deny"` outside two narrow FFI/mmap boundaries), zero
   C++ dependencies, crystal-clear `EXPLAIN` output, and an optional `parquet`
   Cargo feature (`default-features = false` compiles with zero Arrow or
   Parquet crates). Distributed transparently under `GPL-3.0-or-later`.
2. **Hardened, sandboxed & agent-safe SQL:** Resource-bounded parsing and
   decoding, explicit filesystem policies (`CopyPolicy`), buffered read mode,
   exact `decimal` and cross-type numeric semantics beyond 2^53, and
   deterministic parallel-vs-serial parity—designed for CI checks, Rust apps,
   and AI-agent tool execution.
3. **Messy real-world CSV & CI ergonomics:** Treating CSV directories as
   first-class real-world files with row-level lineage, exact `file:line:column`
   diagnostics, schema-drift tolerance, validation/quarantine modes, and CSV
   sniffing.

## Explicit Non-Goals

To keep the architecture focused and avoid drifting into a mini-DBMS, the
following are intentionally out of scope:

- **Full-DBMS mutations and concurrency:** `.sqlson/` write mode is frozen as a
  safe, non-destructive single-writer scratch overlay over root files. `UPDATE`,
  `DELETE`, `ALTER TABLE`, multi-statement transactions, multi-process write
  coordination, WAL compaction, and incremental checkpoint engines are out of
  scope.
- **Full cost-based query optimization:** Heuristic inner-join ordering and
  catalog row/column statistics remain lightweight; a full Cascades/cost-based
  optimizer is out of scope.
- **Turing-complete SQL / procedural extensions:** `WITH RECURSIVE`, stored
  procedures, triggers, and user-defined procedural languages are out of scope.
- **Client-server protocol or network daemon:** `sqlson` is strictly local and
  embeddable (CLI + Rust library).

## Completed Milestones (`v0.1.0`)

### Milestone 0.1 - CSV SELECT engine (completed)

- [x] Hand-written lexer and recursive-descent parser for the v1 SELECT surface.
- [x] Logical planning, logical predicate pushdown, projection pruning and
      physical expression binding.
- [x] Vectorized batch execution with filters, projections, hash joins, hash
      aggregates, distinct, sort and limit.
- [x] Read-only CSV catalog with header validation, schema inference from the
      first 1000 rows and per-column type overrides.
- [x] `INNER`, `LEFT`, `RIGHT` and `FULL` joins, residual `ON` predicates and
      exact numeric join keys.
- [x] `DISTINCT`, `HAVING`, `CAST`, scalar functions (`lower`, `upper`,
      `length`, `abs`, `round`, `floor`, `ceil`, `coalesce`) and expression
      `ORDER BY`.
- [x] CLI with table, CSV and JSON output, `--explain` and a basic REPL.
- [x] Nix flake with formatting, clippy, test and package checks.

Acceptance criteria: `cargo test --workspace`, `cargo clippy --workspace
--all-targets --all-features -- -D warnings`, `cargo fmt --all --check` and
`nix flake check -L` all pass.

### Milestone 0.2 - Reliability and release hygiene (completed)

- [x] Accurate documentation of logical pushdown and `FilterStream` versus
      storage projection pushdown.
- [x] Parser expression-nesting depth limit with regression tests.
- [x] Single-source version in `Cargo.toml`; Nix package version derived from it.
- [x] Centralized scalar cast rules in `Value::cast_to`, with casting boundary
      tests around ±2^53 and the `int64` range.
- [x] Non-tautological schema inference header validation, clear row-width
      errors and tests for the sampling limit.
- [x] Unique result headers so duplicate names cannot overwrite JSON object keys.
- [x] REPL interactivity determined by the passed stream/flag, not process stdin.
- [x] Retained CSV mmap ownership isolated behind `MappedFile` and documented.
- [x] Buffered read fallback when mmap cannot be created, with a forced
      buffered mode for tests and the same scan/stream interface.
- [x] CHANGELOG, ROADMAP and CONTRIBUTING/release checklist.

Acceptance criteria: every fix has a focused unit or CLI/integration test, and
the full workspace checks above still pass.

### Milestone 0.3 - Catalog scan seam and coercion hardening (completed)

- [x] Introduce a backward-compatible `ScanRequest` (projection plus optional
      predicate, limit and statistics hints) with a default implementation that
      delegates to `Catalog::scan`.
- [x] Push supported predicates, limits and statistics hints into CSV scans
      through `ScanRequest`/`ScanExpr` across multi-part, gzip/buffered,
      headerless and configured-null-marker tables (including decimal and mixed
      numeric comparisons), keeping `FilterStream` for residual predicates.
- [x] Complete int/float comparison without precision loss beyond 2^53 and
      document the numeric coercion matrix in one place.
- [x] Add integration tests for boundary comparisons and casts, including
      empty-string cast semantics.
- [x] Make int/float join-key coercion exact beyond 2^53 and add join boundary
      tests.

Acceptance criteria: existing `Catalog` implementors compile unchanged, CSV
filters can be applied during scanning with no semantic change, and all
numeric boundary tests pass (including exact join keys).

### Milestone 0.4 - Formats and richer tables (completed)

- [x] Parquet backend behind `Catalog`: directory catalog, schema/nullability
      mapping, projection pushdown, generated fixture tests and a shared SQL
      smoke suite compared against CSV.
- [x] Gzip-compressed CSV (`.csv.gz`), multi-file tables from directories,
      configurable null markers and an optional headerless mode. Stems and
      directory names define table names, parts scan in lexicographic order,
      null markers match decoded fields exactly, and headerless columns are
      named `column1`, `column2`, ...; see the README CSV conventions.
- [x] Join-order and build-side selection for inner joins using catalog
      row-count statistics with deterministic cardinality/selectivity fallbacks;
      outer joins and `ON` predicates keep their semantics, and `EXPLAIN` shows
      the chosen order and `build=right` side.
- [x] Decimal type with full numeric coercion: scaled `i128` values with
      38-digit precision and 18-digit scale, decimal literal and CSV text
      parsing, inference and promotion rules, casts, display formatting,
      exact comparisons against `int64`/`float64`, checked arithmetic and
      division, scalar functions, aggregates, `GROUP BY`/`DISTINCT`/join keys
      and `ORDER BY`.

Acceptance criteria: the same SQL smoke suite passes against CSV and Parquet
fixtures; null markers and headerless options have documented CSV behavior;
join-order tests cover build-side choice, reordering and outer-join/`ON`
preservation; decimal arithmetic and casts have boundary tests (precision,
scale, overflow, null propagation, exact mixed-type comparisons and casts).

### Milestone 0.5 - Write mode (completed)

- [x] `CREATE TABLE AS`, `CREATE TABLE`, `INSERT` (values and query),
      `COPY` (CSV from/to) and `DROP TABLE` with a mutable catalog.
- [x] Durable write-ahead log and atomic table checkpoints under `.sqlson`,
      with checksummed WAL records, partial-tail recovery and LSN-based replay.
- [x] Bounded LRU buffer pool for decoded written-table pages.
- [x] Immutable catalog read snapshots with `Engine::snapshot` and per-statement
      snapshots for consistent concurrent readers.
- [x] Integration tests for write statements, reopen durability, interrupted
      WAL/temp-file recovery, stale checkpoints and concurrent snapshot reads.

Acceptance criteria met: committed writes survive reopen, interrupted writes do
not corrupt readable snapshots, and concurrent readers see a consistent
snapshot. Implemented with one writer per directory, an append-only WAL (no
compaction yet) and full-table internal checkpoints; residual limits are noted
under deferred notes.

### Milestone 0.6 - Query language and performance (completed)

- [x] Non-recursive CTEs (single/multiple, optional column lists), derived
      tables in `FROM` with aliases and optional column lists.
- [x] Scalar, `IN` and `EXISTS` expression subqueries, including correlated
      subqueries, nested correlation and SQL null semantics.
- [x] Selection vectors and late materialization for filtered projections.
      `SelectionVector` and optional gathers live in `sqlson-types`; the
      executor fuses a filtered scan or `Filter` with its `Project` so
      predicate-only columns are never copied for rejected rows.
- [x] String dictionaries for text join keys, grouping and `DISTINCT`, backed
      by `StringDictionary` in `sqlson-types`.
- [x] Parallel morsel-driven execution: an optional `Catalog::scan_morsels`
      seam, a shared worker pool with bounded in-flight work and ordered
      result collection, parallel scan morsels (CSV record ranges, written
      pages, Parquet row groups), stateless operators, hash-join probing,
      grouped aggregation and stable sorting, with serial fallbacks and
      `Engine::with_workers`/`ExecutionConfig`. Remaining serial paths are
      listed under deferred notes.
- [x] Radix-partitioned hash joins over a columnar build side, with
      dictionary-encoded text keys, exact numeric/decimal key equality and
      preserved probe/build row order.
- [x] Table and per-column statistics (`TableStatistics`,
      `ColumnStatistics`, `Catalog::table_statistics`) computed lazily and
      cached by the CSV catalog; join-order selection uses them in the planner
      and the executor consumes row counts as a join build-size/radix hint.

Measured on a 4-core development machine with the default worker count
(20 000-row fixture): filter+project 1.05x, string group by 0.91x (dispatch
overhead dominates at this size), distinct control ~1.00x, stable sort 1.07x
and radix+dict join 1.12x. Speed-ups are machine-dependent; thresholds are
tuned from these measurements, not asserted in CI.

Acceptance criteria: subquery results match equivalent flattened queries on the
integration fixtures; vectorized execution is covered by
`crates/sqlson-integration-tests/tests/vectorized.rs` and the benchmark
`cargo bench -p sqlson-integration-tests --bench vectorized`; benchmarks show
measured improvements without changing query results. Finer planner cost
decisions and remaining serial paths are recorded under deferred notes.

### Milestone 0.7 - CLI quality of life (completed)

- [x] File-backed REPL history, with `--history-file` and `SQLSON_HISTORY`
      overrides and an XDG state default for interactive sessions. Non-interactive
      runs only write history when a history file is passed explicitly.
- [x] Tab completion for SQL keywords, aggregate/scalar functions, table names,
      dot commands and `.mode` arguments, plus history navigation and cursor
      editing in the interactive Unix terminal editor.
- [x] `.mode [table|csv|json]` dot command, and a `--mode` alias for `--format`.
- [x] Query results and write confirmations to files with `-o/--output FILE`
      for one-shot runs and `.output [FILE|stdout]` in the REPL (first write
      truncates, subsequent results in the same session append).
- [x] CLI and integration tests covering non-interactive invocation and each new
      command; prompts, editing and history side effects remain optional when
      input is not a terminal.

Acceptance criteria: CLI tests cover non-interactive invocation and each new
command; interactive behavior remains optional when input is not a terminal.

### Milestone 0.8 - Everyday SQL expressions, set operations and richer aggregates (completed)

- [x] Everyday expressions and clauses: `CASE ... WHEN ... THEN ... ELSE ... END`
      (searched and simple forms), `LIKE`/`ILIKE` (with optional `ESCAPE`),
      `BETWEEN ... AND ...`, `IN (value, ...)` value lists with SQL null
      semantics, `OFFSET`, and `FROM`-less `SELECT` queries.
- [x] Scalar string and null helpers: `substr`/`substring`, `trim`/`ltrim`/`rtrim`,
      `concat`, `replace`, and `nullif`.
- [x] Set operations: `UNION [ALL]`, `INTERSECT [ALL]`, and `EXCEPT [ALL]`
      with schema compatibility/type promotion, `ORDER BY`, `LIMIT`, and
      `OFFSET` on combined queries.
- [x] Richer aggregates: `COUNT(DISTINCT expr)` (and `DISTINCT` modifiers on
      other applicable aggregates) and `agg(...) FILTER (WHERE predicate)`.

Acceptance criteria: unit and integration tests cover SQL null semantics,
type coercion, precedence, and edge cases for every new expression, set
operation, and aggregate form; parallel execution matches serial results.

### Milestone 0.9 - Temporal types (`DATE` and `TIMESTAMP`) (completed)

- [x] Pure-Rust, zero-dependency `Date` (`i32` days since Unix epoch) and
      naive/UTC `Timestamp` (`i64` microseconds since Unix epoch) types in
      `sqlson-types`, with parsing, ISO-8601 formatting, exact ordering,
      comparison, hashing, and casting.
- [x] CSV schema inference for unambiguous ISO-8601 dates (`YYYY-MM-DD`) and
      timestamps (`YYYY-MM-DD[T ]HH:MM:SS[.ffffff][Z]`), with `--type`
      overrides (for example `--type table.col=utf8`) to opt out per column.
- [x] SQL temporal literals (`DATE '...'`, `TIMESTAMP '...'`),
      `CAST(... AS date|timestamp)`, temporal comparisons, date/timestamp
      arithmetic, and `date_trunc` / `extract` functions.
- [x] Durable write-mode support for `DATE` and `TIMESTAMP` columns in WAL
      records and table checkpoints, plus CLI table/CSV/JSON formatting.

Acceptance criteria: boundary tests cover leap years, pre-1970 epochs,
sub-second precision, overflow/parse errors, CSV inference/override behavior,
sorting/grouping/joining on temporal keys, and write-mode reopen durability.

### Milestone 0.10 - Parquet parity, unified directory catalog and CLI file ergonomics (completed)

- [x] Parquet read parity: map Parquet `DECIMAL`, `DATE32`/`DATE64`, and
      `TIMESTAMP` columns into sqlson's `decimal`/`date`/`timestamp` types;
      expose row-group `Catalog::table_statistics`; implement `Catalog::scan_with`
      for row-group predicate pruning and limit pushdown; and support
      multi-file Parquet table directories alongside single `.parquet` files.
- [x] Parquet import and export via `COPY`: `COPY ... TO 'file.parquet' WITH
      (FORMAT PARQUET)` and `COPY ... FROM 'file.parquet' WITH (FORMAT PARQUET)`
      (including inferring format from `.parquet` extension where unambiguous),
      using atomic temporary-file writes.
- [x] Unified mixed-format directory catalog: keep `sqlson-storage` and
      `sqlson-parquet` decoupled and introduce a composite `DirectoryCatalog`
      in the `sqlson` facade so `Engine::open` auto-discovers CSV, `.csv.gz`,
      and Parquet tables in the same directory alongside `.sqlson` write mode
      (rejecting duplicate table stems across formats). Keep `--parquet` and
      `Engine::open_parquet` as a Parquet-only mode.
- [x] Single-file and optional-path CLI/Engine ergonomics: accept a single
      `.csv`, `.csv.gz`, or `.parquet` file directly (table named after the
      file stem) in addition to directories, and allow omitting the path for
      `FROM`-less queries.

Acceptance criteria: CSV and Parquet share the same SQL smoke suite including
decimals, dates, and timestamps; row-group pruning and statistics tests verify
skipped row groups; `COPY` round-trips CSV <-> Parquet losslessly; mixed
directories support cross-format joins and write overlays; and single-file /
pathless CLI invocations are covered by CLI tests.

> **Release status:** `v0.1.0` was tagged after Milestones 0.1–0.10 completed.
> Subsequent hardening, bug fixes, and workflow/release-automation improvements
> are tracked under `[Unreleased]` in [CHANGELOG.md](CHANGELOG.md).

## Planned Milestones (`v0.2.0`+)

### Milestone 0.11 (`v0.2.0`) - Lean embedding, sandboxed CLI & CSV lineage (completed)

- [x] Optional `parquet` Cargo feature on `sqlson` (`default = ["parquet"]`):
      embedders using `default-features = false` compile the CSV engine with
      zero Apache Arrow or Parquet dependencies, enforced in `just check` and
      CI.
- [x] Sandboxed CLI and read-only engine controls: expose `--read-only`,
      `--no-copy`, and `--copy-dir DIR` on `sqlson-cli` (and `Engine::read_only`
      / `Engine::open_read_only*` on the facade) so CI scripts and AI-agent tool
      runners get the same write/filesystem boundaries as Rust embedders.
- [x] Query execution budgets: configurable wall-clock timeout, maximum output
      row cap, and operator/materialization memory cap on `ExecutionConfig` and
      CLI flags (`--timeout`, `--max-rows`, `--max-memory`), cancelling
      worker-pool tasks cleanly on limit breach.
- [x] Machine-readable output and diagnostics: add `jsonl` (NDJSON) streaming
      output format (`--format jsonl` / `--mode ndjson` / `.mode jsonl`) and
      structured JSON error reporting (`--error-format json`) for CI pipelines
      and agent callers.
- [x] Row-level CSV lineage and precise diagnostics: expose opt-in `_file` and
      `_line` lineage columns on CSV scans (`--lineage` /
      `CsvOptions::with_lineage_columns`) and include exact `file:line:column`
      source coordinates in CSV parse, width, and type-cast errors.

Acceptance criteria: `cargo tree -p sqlson --no-default-features` contains no
`arrow-*` or `parquet` crates; CLI sandboxing flags block catalog mutations and
unauthorized `COPY` paths in integration tests; timeout and row/memory caps
abort cleanly across both serial and parallel execution; `jsonl` output and
structured errors are covered by CLI tests; and `_file`/`_line` lineage plus
`file:line:column` diagnostics are verified across single-file, multi-part, and
gzip CSV inputs.

### Milestone 0.12 (`v0.3.0`) - Messy CSV ergonomics & CI validation

- [ ] Multi-file CSV schema-drift handling: opt-in `union_by_name` mode for
      multi-file CSV directories that aligns columns by header name, fills
      missing columns with `NULL`, and widens compatible column types across
      parts.
- [ ] Validation and quarantine mode for CI: strict validation command/flag and
      quarantine mode that collects malformed, width-mismatched, or unparseable
      rows with `file`, `line`, `column`, and `reason` diagnostics instead of
      aborting on the first bad row.
- [ ] CSV sniffing and encoding resilience: opt-in delimiter and header
      auto-detection, plus configurable non-UTF-8 / lossy decoding fallback
      (for example Windows-1252 / Latin-1 exports) without compromising the
      strict UTF-8 default.

Acceptance criteria: multi-file schema-drift tests cover reordered headers,
added/dropped columns, and cross-file numeric/text promotion with parallel
parity; quarantine mode produces deterministic reject reports without losing
valid rows and returns non-zero CI exit codes in strict validation mode; and
sniffing/encoding tests cover mixed-delimiter and non-UTF-8 fixtures while
keeping default strict behavior unchanged.

## Architectural & Implementation Notes

- Parallel execution preserves serial semantics: rows are concatenated in
  input order, the first error in input order wins, a satisfied `LIMIT` never
  surfaces errors from skipped rows, and batch boundaries may differ from a
  single-worker run. These paths remain serial: `DISTINCT`, join build,
  single-group or order-sensitive aggregation, expression evaluation/text
  interning, nested query execution inside workers, and scans without morsels
  (catalogs that do not implement `scan_morsels`, or a Parquet file with a
  single row group). Parquet row-group granularity limits speed-up on small
  files. Parallelism defaults to one worker per available CPU;
  `Engine::with_workers(1)` restores the serial baseline.
- Execution uses exact cached statistics row counts as join-order estimates
  and as a join build-size/radix hint; finer predicate selectivity and cost
  decisions remain future work. Storage-side CSV predicate, limit and
  statistics pushdown is implemented as documented above.
- CSV scan pushdown is implemented for comparisons, `IS [NOT] NULL`, boolean
  combinations, limits and statistics hints through `ScanRequest`/`ScanExpr`
  across single-file, multi-part, gzip/buffered, headerless and
  configured-null-marker tables, with statistics covering every part; written
  tables honor the same scan hints and statistics. `FilterStream` remains for
  residual predicates (functions, casts, arithmetic) and for catalogs that do
  not advertise pushdown support.
- Parquet scans push column projection, `ScanExpr` predicates (with
  row-group pruning from Parquet metadata statistics) and limits into the
  Parquet reader through `Catalog::scan_with`, and `scan_morsels` prunes row
  groups too (ignoring `limit` per the morsel contract). `ParquetCatalog`
  exposes `Catalog::table_statistics` when every row group has complete
  metadata, so join-order estimates use Parquet row counts when available.
  Columns with missing, truncated or deprecated statistics are treated
  conservatively (never pruned falsely).
- The Parquet backend decodes through Apache Arrow Rust and supports boolean,
  signed integers up to 64 bits, unsigned integers up to 32 bits, float/double,
  `Decimal128` (precision <= 38, scale 0..=18), `Date32`/`Date64`, naive and
  UTC `Timestamp` (s/ms/us/ns), UTF-8 and null columns. Non-UTC timestamps,
  out-of-range decimals, binary, `uint64` and nested columns are rejected with
  a Parquet error.
- Mmap remains the default plain-CSV read path with a buffered fallback when
  mapping fails, while `.csv.gz` parts are decompressed into memory at open.
  `ReadMode::Buffered` forces buffered reads for plain CSV in tests and
  environments where mapping is unavailable. Plain files must still not be
  modified or truncated while an engine is open; buffered mode is not a
  snapshot-isolation mechanism for write mode.
- Write mode is intentionally frozen as a safe single-writer scratch overlay:
  writes from multiple processes to one directory are not coordinated, the WAL
  is append-only with no compaction, and each checkpoint stores a full table
  image rather than incremental pages. Write statements never modify root CSVs:
  they write internal tables under `.sqlson/tables` that shadow a root CSV of
  the same name, and `DROP TABLE` is recorded in the WAL. Expanding write mode
  into `UPDATE`, `DELETE`, `ALTER TABLE`, or multi-statement transactions is an
  explicit non-goal.
- Type overrides still apply to CSV discovery; written tables retain the types
  stored when they were created, and internal checkpoints are not a stable
  user-editable format.
- Query-language limits: `WITH` is non-recursive (`WITH RECURSIVE` is rejected),
  and derived tables/CTE
  bodies cannot correlate with enclosing query columns (`LATERAL` is not
  implemented). CTE and derived subplans are inlined per reference, so a CTE
  referenced several times is executed once per reference. Correlated
  subqueries re-execute their subplan per outer row; caching/decorrelation is
  future performance work.
