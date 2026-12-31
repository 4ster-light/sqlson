# sqlson

[![Checks](https://img.shields.io/github/actions/workflow/status/4ster-light/sqlson/checks.yml?style=flat-square&label=Checks)](https://github.com/4ster-light/sqlson/actions/workflows/checks.yml)
[![License: GPLv3](https://img.shields.io/badge/license-GPLv3-blue?style=flat-square)](LICENSE)
[![Rust 1.85+](https://img.shields.io/badge/rust-1.85%2B-dea584?logo=rust&logoColor=white&style=flat-square)](rust-toolchain.toml)
[![Nix flake](https://img.shields.io/badge/Nix-flake-5277C3?logo=nixos&logoColor=white&style=flat-square)](flake.nix)

A pure-Rust, resource-bounded SQL engine and CLI for querying directories (or
single files) of CSV and optional Parquet data. No server, no import step, no
C++ bindings, and no schema definitions.

Plain and gzip-compressed CSV files, multi-file CSV and Parquet table
directories, configurable null markers, headerless files, and mixed CSV+Parquet
directories work out of the box. Exact fixed-point `decimal` inference prevents
silent float rounding on financial and export data; write statements persist
into a non-destructive `.sqlson` overlay while leaving root files untouched;
and Rust embedders can opt out of Apache Arrow/Parquet entirely via
`default-features = false`.

## Table of Contents

- [Why sqlson?](#why-sqlson)
- [Quick start](#quick-start)
- [Install and run](#install-and-run)
- [Embedding](#embedding)
- [SQL surface](#sql-surface)
- [Write mode and snapshots](#write-mode-and-snapshots)
- [How it works](#how-it-works)
- [Layout](#layout)
- [Development](#development)
- [CSV conventions and limits](#csv-conventions-and-limits)
- [Parquet tables and mixed directories](#parquet-tables-and-mixed-directories)
- [Roadmap](#roadmap)
- [Contributing](#contributing)
- [License](#license)

## Why sqlson?

`sqlson` is intentionally scoped around three things rather than trying to be
another general-purpose analytical DBMS:

- **Lean, readable pure-Rust core:** Layered, acyclic crates with
  `unsafe_code = "deny"` (outside two narrow mmap/termios boundaries), zero C++
  dependencies, clear `EXPLAIN` plans, and an optional `parquet` Cargo feature
  (`default-features = false` drops Apache Arrow and Parquet completely).
- **Hardened & agent-safe SQL:** Explicit `CopyPolicy` filesystem sandboxing,
  `ReadMode::Buffered` for mutable directories, bounded lexer/parser/gzip/checkpoint
  decoders, deterministic parallel-vs-serial parity, and exact `decimal` +
  mixed-numeric comparison/join semantics beyond 2^53—built for CI checks,
  internal Rust tools, and AI-agent SQL execution.
- **CSV-first, non-destructive ergonomics:** Point at a directory and query
  immediately; root CSV/Parquet files are never modified (scratch writes live
  under `.sqlson/`), with `v0.2`–`v0.3` focused on row-level lineage
  (`_file`/`_line`), schema drift, quarantine/validation for CI, and CSV
  sniffing.

| Aspect | `sqlson` | DuckDB | DataFusion | CSV CLIs (`qsv`/`xsv`) |
|---|---|---|---|---|
| Runtime / language | Pure Rust (MSRV 1.85), zero C++ | C++ engine (+ bindings) | Pure Rust (Arrow ecosystem) | Rust / CLI utilities |
| Dependency footprint | Tiny core (`default-features = false`); optional Arrow/Parquet | Heavy C++ binary / build | Large Arrow + DataFusion tree | Small CLI binary |
| Default decimal precision | Exact `decimal` inferred; exact mixed numeric joins > 2^53 | `DOUBLE` unless configured | Explicit / Arrow types | Mostly string / float |
| Untrusted / agent SQL safety | Built-in `CopyPolicy`, bounded lexer/parser/gzip, minimal `unsafe` | Broad extensions / filesystem access | Embedder-configured | Not SQL |
| Scope & non-goals | Local CSV/Parquet SQL + frozen `.sqlson/` scratch overlay | Full analytical DBMS | Full extensible query engine | Fast non-SQL CSV transforms |
| License | `GPL-3.0-or-later` | MIT | Apache-2.0 | MIT / Unlicense |

### When not to choose `sqlson`

- If you need a permissive MIT/Apache-2.0 library for proprietary software
  embedding (`sqlson` is `GPL-3.0-or-later`—well suited for CLI/CI use,
  copyleft apps, internal services, and self-hosted agent runtimes).
- If you need a full analytical DBMS with `UPDATE`/`DELETE`, transactions,
  remote S3/HTTP object stores, or terabyte-scale out-of-core execution—use
  DuckDB or DataFusion.

## Quick start

Point sqlson at a directory and every `.csv` or `.csv.gz` file in it becomes
a table named after the file stem; a subdirectory of CSV files becomes a
multi-file table named after the directory. `examples/sales` is a two-file
directory (`sales.csv`, `regions.csv`):

```console
$ sqlson examples/sales -q "
    SELECT region, count(*) AS sales, sum(amount) AS total
    FROM sales
    GROUP BY region
    ORDER BY total DESC"
region | sales | total
-------+-------+------
east   | 2     | 53.0
south  | 2     | 22.25
north  | 3     | 22.0
west   | 1     | 4.75
```

Joins work the same way:

```console
$ sqlson examples/sales -q "
    SELECT s.region, r.manager, sum(s.amount) AS total
    FROM sales s JOIN regions r ON s.region = r.code
    GROUP BY s.region, r.manager
    ORDER BY total DESC"
region | manager | total
-------+---------+------
east   | alan    | 53.0
south  | grace   | 22.25
north  | ada     | 22.0
west   | edsger  | 4.75
```

## Install and run

### Prebuilt binaries

Download a release archive (`x86_64` Linux static musl/glibc, `aarch64` macOS,
or `x86_64` Windows) and verify with `SHA256SUMS.txt` from the
[GitHub Releases](https://github.com/4ster-light/sqlson/releases) page, or
install via `cargo-binstall`:

```console
cargo binstall --git https://github.com/4ster-light/sqlson sqlson-cli
```

### Nix

```console
nix profile add github:4ster-light/sqlson
# or run without installing:
nix run github:4ster-light/sqlson -- examples/sales -q "SELECT count(*) FROM sales"
```

### Cargo (from source)

```console
cargo install --git https://github.com/4ster-light/sqlson sqlson-cli
```

### From a local checkout

```console
nix build              # result/bin/sqlson
nix run . -- examples/sales -q "SELECT count(*) FROM sales"
cargo run -p sqlson-cli -- examples/sales -q "SELECT count(*) FROM sales"
```

Without `-q`, the CLI starts a shell:

```console
$ sqlson examples/sales
sqlson 0.2.0 - .help for commands, .quit to exit
sqlson> .schema sales
sales.sale_id int64 null
sales.region utf8 null
sales.product utf8 null
sales.amount decimal null
sales.units int64 null
sales.closed boolean null
sqlson> SELECT * FROM sales LIMIT 2;
sale_id | region | product | amount | units | closed
--------+--------+---------+--------+-------+-------
1       | north  | widget  | 10.5   | 2     | false
2       | south  | gizmo   | 7.0    | 1     | true
```

Output formats are `table` (default), `csv`, `json` and `jsonl` (the flag is
also available as `--mode`):

```console
$ sqlson examples/sales -f json -q "SELECT region, sum(amount) AS total FROM sales GROUP BY region"
[
  {
    "region": "east",
    "total": 53.0
  },
  ...
]
```

Write one-shot query results or write confirmations to a file with `-o/--output`:

```console
sqlson examples/sales -f csv -o results.csv -q "SELECT region, sum(amount) AS total FROM sales GROUP BY region"
```

For streaming CI and agent pipelines, use `-f jsonl` (alias `--mode ndjson`)
to stream one compact JSON object per row without buffering the entire result,
and `--error-format json` to emit structured JSON error objects on stderr (with
`kind`, `message`, and coordinates such as `path`, `line`, and `column`):

```console
sqlson examples/sales -f jsonl --error-format json --read-only --no-copy \
    --timeout 5s --max-rows 10000 --max-memory 64MiB \
    -q "SELECT region, sum(amount) AS total FROM sales GROUP BY region"
```

Use `--lineage` to expose virtual `_file` (`utf8`) and `_line` (`int64`)
columns on CSV tables (single-file, multi-part, and `.csv.gz`), and
`--copy-dir DIR` to confine `COPY FROM`/`COPY TO` access to one directory.

In the REPL, `.mode table|csv|json|jsonl` switches the result format and `.mode`
on its own reports the current format. `.output FILE` redirects subsequent query
results and write confirmations to a file (`.output stdout` or `.output -`
resets it), and `.output` on its own reports the current destination. Multiple
results written to the same file are appended after the first truncation.

Interactive sessions persist history to `$SQLSON_HISTORY`, otherwise
`$XDG_STATE_HOME/sqlson/history` (or `~/.local/state/sqlson/history`); use
`--history-file FILE` to choose another location. Up/Down recall history, Tab
completes SQL keywords, table names and dot commands, and Ctrl-C cancels the
current line. Piped/non-interactive input emits no prompts or banner and does
not write history unless `--history-file` is passed explicitly.

Column types are inferred from the first 1000 rows (`--sample-rows` changes the
sample size). Rows after the sample are not inspected during inference; if a
later row does not fit the inferred type, the scan reports a CSV error. Override
a type when the data is ambiguous:

```console
sqlson examples/sales --type sales.units=float64 -q "SELECT sum(units) FROM sales"
sqlson examples/sales --delimiter ';' -q "SELECT * FROM sales"
```

Gzip-compressed files are discovered automatically. A directory of CSV files
is exposed as one multi-file table, headerless files can be queried with
`--headerless` (columns are named `column1`, `column2`, ...), and extra null
markers are accepted with repeated `--null-marker` flags:

```console
sqlson data --headerless --null-marker NULL -q "SELECT column1 FROM events"
sqlson data --null-marker NA --null-marker NULL -q "SELECT count(*) FROM events"
```

## Embedding

### Zero-Arrow pure-Rust core vs. Parquet support

By default, the `sqlson` crate enables its `parquet` feature (pulling in
`sqlson-parquet` and Apache Arrow). To embed the lean, zero-Arrow pure-Rust CSV
engine, disable default features in `Cargo.toml`:

```toml
[dependencies]
# Lean pure-Rust CSV core (zero Arrow / Parquet / C++ dependencies)
sqlson = { git = "https://github.com/4ster-light/sqlson", default-features = false }
```

```rust
use sqlson::Engine;

let engine = Engine::open("examples/sales")?;
let result = engine.query(
    "SELECT region, sum(amount) AS total FROM sales GROUP BY region ORDER BY total DESC",
)?;
for row in result.rows() {
    println!("{}: {:?}", row[0], row[1]);
}
```

### Sandboxed / AI-agent embedding

When executing untrusted or agent-generated SQL over local CSV directories,
open read-only (`Engine::open_read_only*` or `Engine::read_only`), disable or
confine `COPY` filesystem access, use `ReadMode::Buffered` if files may be
modified concurrently, and set execution budgets (timeout, output row cap, and
operator memory cap) alongside worker limits (see [SECURITY.md](SECURITY.md)
for the full threat model):

```rust
use std::time::Duration;
use sqlson::{CopyPolicy, CsvOptions, Engine, ReadMode};

let options = CsvOptions::default()
    .with_read_mode(ReadMode::Buffered)
    .with_lineage_columns(true);
let engine = Engine::open_read_only_with("examples/sales", options)?
    .with_copy_policy(CopyPolicy::Disabled)
    .with_timeout(Duration::from_secs(5))
    .with_max_output_rows(10_000)
    .with_max_memory_bytes(64 * 1024 * 1024)
    .with_workers(2);

// Exact decimal aggregation with zero float rounding; writes and COPY are rejected.
let result = engine.query("SELECT region, sum(amount) FROM sales GROUP BY region")?;
for row in result.rows() {
    println!("{row:?}");
}
```

### CI / CSV validation snippet

Because `sqlson` ships as a single static binary with exact `decimal`
arithmetic and JSON output, it fits cleanly into CI checks without spinning up
a database or Python environment:

```console
$ sqlson examples/sales -f json -q "
    SELECT count(*) AS invalid_rows
    FROM sales
    WHERE amount <= 0 OR region IS NULL"
```

`Engine::query_stream` returns the output schema and a stream of columnar
batches for consumers that do not want to materialize the whole result.
`Engine::plan` exposes the physical plan, and `Engine::explain` renders it,
including the selected join order and hash build side (for example
`HashJoin (INNER) build=right`).

For a directory of `.parquet` files (for example `data/warehouse`, with the
default `parquet` feature enabled), use `Engine::open_parquet`:

```rust
use sqlson::Engine;

let engine = Engine::open_parquet("data/warehouse")?;
let result = engine.query("SELECT region, sum(amount) AS total FROM sales GROUP BY region")?;
for row in result.rows() {
    println!("{}: {:?}", row[0], row[1]);
}
```

`Engine::execute` runs either a query or a write statement and reports the
affected row count for writes. `Engine::query` also accepts write statements,
returning an empty result after the write commits. `Engine::snapshot` captures
an immutable read version for consistent multi-query reads:

```rust
use sqlson::{Engine, ExecutionResult};

let engine = Engine::open("examples/sales")?;
let before = engine.snapshot()?;
match engine.execute("CREATE TABLE north AS SELECT region, amount FROM sales WHERE region = 'north'")? {
    ExecutionResult::Write { rows_affected } => println!("created with {rows_affected} rows"),
    ExecutionResult::Query(_) => unreachable!(),
}
let still_empty = before.query("SELECT count(*) FROM north");
assert!(still_empty.is_err()); // the table did not exist in the old snapshot
let rows = engine.query("SELECT count(*) FROM north")?;
println!("{:?}", rows.rows().next());
```

## SQL surface

Supported:

- `SELECT [DISTINCT]` expressions, aliases, `*` and `FROM`-less `SELECT`
- `WITH` common table expressions, single or multiple in definition order,
  with optional explicit column lists; later CTEs can reference earlier ones
- `FROM` tables and derived tables `(SELECT ...) [AS] alias [(columns)]` with
  `INNER`, `LEFT`, `RIGHT` or `FULL JOIN`
- Set operations: `UNION [ALL]`, `INTERSECT [ALL]` and `EXCEPT [ALL]`
  (`INTERSECT` binds tighter than `UNION`/`EXCEPT`, parenthesized branches
  supported)
- Expression subqueries: scalar `(SELECT ...)`, `[NOT] IN (SELECT ...)` and
  `[NOT] EXISTS (SELECT ...)`, including correlated references to enclosing
  query scopes and nested correlation
- `ON` conditions mixing equality keys with any other predicates
- `WHERE` and `HAVING` with `AND`, `OR`, `NOT`, comparisons, `IS [NOT] NULL`,
  `[NOT] BETWEEN`, `[NOT] IN (value, ...)`, `[NOT] LIKE`/`ILIKE` (with
  optional `ESCAPE`), searched/simple `CASE ... WHEN ... THEN ... [ELSE ...] END`
  and arithmetic
- `GROUP BY` with `count`, `sum`, `avg`, `min`, `max`, aggregate `DISTINCT`
  (e.g. `count(DISTINCT expr)`) and `FILTER (WHERE ...)`
- `ORDER BY` output columns, output aliases, one-based ordinals or any
  expression over the query inputs, `ASC`/`DESC`
- `LIMIT` and `OFFSET`
- `CAST` and the scalar functions `lower`, `upper`, `length`, `abs`, `round`,
  `floor`, `ceil`, `coalesce`, `substr`/`substring`, `trim`, `ltrim`, `rtrim`,
  `concat`, `replace`, `nullif`, `date_trunc`, `extract`/`date_part`
- Exact `decimal` values with decimal literals, `CAST(... AS decimal)`,
  arithmetic, comparisons, aggregate functions and `ORDER BY`
- Calendar `date` and naive/UTC `timestamp` values with `DATE '...'` and
  `TIMESTAMP '...'` literals, `CAST(... AS date|timestamp)`, ISO-8601 CSV
  inference (override with `--type table.col=utf8`), exact cross-type
  comparisons/joins, date arithmetic (`date ± int`, `date - date`),
  `date_trunc`, `extract` and durable write-mode persistence
- `CREATE TABLE [IF NOT EXISTS] name AS SELECT ...` and
  `CREATE TABLE [IF NOT EXISTS] name (column type [NOT NULL], ...)`
- `INSERT INTO name [(columns)] VALUES (...), ...` and
  `INSERT INTO name [(columns)] SELECT ...`
- `COPY name [(columns)] FROM 'file.csv|file.parquet' [WITH (...)]`,
  `COPY name [(columns)] TO 'file.csv|file.parquet' [WITH (...)]` and
  `COPY (SELECT ...) TO 'file.csv|file.parquet' [WITH (...)]`
- `DROP TABLE [IF EXISTS] name`

`COPY` supports `WITH (FORMAT CSV|PARQUET, DELIMITER 'x', HEADER true|false)`.
When `FORMAT` is omitted, a `.parquet` extension selects Parquet and anything
else defaults to CSV. `DELIMITER` (a single ASCII character) and `HEADER` apply
to CSV only.

Not implemented: `WITH RECURSIVE`, `UPDATE`, `DELETE`, `ALTER TABLE`,
multi-statement transactions, and correlated derived tables/`LATERAL` (derived
table and CTE bodies can use visible CTEs but cannot reference outer query
columns). These are rejected with a clear message. Scalar and `IN` subqueries
must return one column, and a scalar subquery returns `NULL` for zero rows and
raises an error for more than one row.

## Write mode and snapshots

Writes are durable and directory-local. Root `.csv` files are never modified
by write statements: new and updated tables are stored in `.sqlson/tables`,
using a compact internal format that preserves exact column types, nullability
and values. A written table shadows a root CSV with the same name, so
`INSERT INTO sales ...` overlays `sales.csv` without altering it; `DROP TABLE`
is also recorded durably. Removing the `.sqlson` directory returns the
directory to its original read-only CSV view. Parquet engines are read-only and
reject write statements.

```console
$ sqlson examples/sales -q "CREATE TABLE north AS
    SELECT region, amount FROM sales WHERE region = 'north'"
$ sqlson examples/sales -q "INSERT INTO north VALUES ('north', 99.5)"
$ sqlson examples/sales -q "SELECT count(*) FROM north"
```

Durability works as follows:

- Each write statement is one atomic commit. Its change is appended to
  `.sqlson/wal.log`, checksummed and `fsync`ed before it becomes visible.
- Table checkpoints under `.sqlson/tables` are written through a synced
  temporary file and atomic rename. They record the WAL LSN they include.
- On open, checkpoint LSNs and the WAL are replayed in order. A partial or
  corrupt trailing WAL record from an interrupted write is ignored and
  truncated, and temporary checkpoint files are ignored. Committed statements
  survive reopen; an interrupted statement never becomes visible.
- `.sqlson/wal.log` is append-only in this release (there is no WAL compaction
  or background checkpointing). Each table checkpoint is a full table image,
  which is simple and safe but rewrites the table on each insert.
- Decoded pages of written tables are kept in a bounded LRU buffer pool
  (`CsvOptions::buffer_pool_pages`). Active scans hold an `Arc` to their page,
  so eviction does not affect in-flight reads.

Every query runs against an immutable catalog snapshot. `Engine::snapshot`
exposes this directly, and normal `Engine::query`/`execute` calls capture a
snapshot at statement start. A statement that scans a table after another
statement commits sees either the old committed version or the new one, never
a partially applied write. Multiple readers can run concurrently with one
writer; writes from multiple processes against the same directory are not
coordinated, so use a single writer process per directory.

`COPY FROM` matches CSV columns to an existing table by header name (or
positionally with `HEADER false` or an explicit column list). When the target
table does not exist, `COPY FROM` creates it from the CSV header and inferred
types; `HEADER true` is required in that case. `COPY TO` writes atomically
through a temporary file and rename.

## How it works

```mermaid
graph TD
    cli["sqlson-cli<br/>clap CLI, REPL, output formats"]
    facade["sqlson<br/>Engine and QueryResult"]
    executor["sqlson-executor<br/>vectorized batch operators"]
    planner["sqlson-planner<br/>logical to physical, pushdown, join order, pruning"]
    parser["sqlson-parser<br/>AST and recursive descent"]
    lexer["sqlson-lexer<br/>SQL tokens"]
    storage["sqlson-storage<br/>retained mmap/buffered CSV, gzip/multi-file, inference, overrides, pushdown, statistics, WAL, checkpoints, buffer pool, snapshots"]
    parquet["sqlson-parquet<br/>Parquet catalog, schema mapping, projection scan"]
    types["sqlson-types<br/>values, decimals, schema, batches, Catalog trait"]

    cli --> facade
    facade --> executor
    facade --> planner
    facade --> storage
    facade --> parquet
    executor --> planner
    executor --> types
    planner --> parser
    planner --> types
    parser --> lexer
    parser --> types
    lexer --> types
    storage --> types
    parquet --> types
```

`sqlson-types` defines the shared vocabulary: values, schemas, errors, columnar
batches and the `Catalog` trait that keeps storage and execution apart.
Storage backends implement `Catalog`, which hands out schema information,
optional row/column statistics and a `BatchStream` per table; the executor only
knows those traits, so CSV and Parquet share the same execution path. Optional
write methods have default implementations returning an unsupported error for
read-only catalogs, while `CsvCatalog` implements durable commits and read-only
snapshots.

A query goes through four stages:

1. **Parse** into an AST (hand-written lexer and recursive-descent parser, with
   expression-nesting, query-nesting and node-budget limits).
2. **Plan** into a logical plan, then apply logical predicate pushdown,
   inner-join ordering/build-side selection and projection pruning so filters
   are attached to the earliest scan or join input, only referenced columns are
   decoded, and the smaller estimated inner-join input is the hash build side.
   CTEs and derived tables become independently optimized aliased subplans;
   expression subqueries carry their own logical plans and resolve enclosing
   column references by scope depth.
3. **Bind** expressions to column positions, producing a physical plan. Outer
   references inside a correlated subquery become correlation parameters of
   that subquery.
4. **Execute** in batches of 1024 rows: retained mmap (or buffered) CSV,
   written-table or Parquet scan, filter stream, projection, hash join, hash
   aggregate, distinct, sort, limit. Filters build `SelectionVector`s, and
   filtered projections are late-materialized so only columns referenced by
   the projection are gathered for surviving rows. Joins materialize the build
   side column by column, dictionary-encode text keys and partition the build
   table into radix buckets; grouping and `DISTINCT` also compare dictionary
   codes for text columns. Table and column statistics (row count, null count,
   min/max) are exposed by the catalog and row counts are used by the executor
   as join build-size hints. Uncorrelated subqueries run once per outer batch;
   correlated subqueries run per outer row with the bound parameter values.
   Write statements plan their source query and atomically commit through the
   catalog; `COPY TO` streams rows to a temporary CSV file.

Execution can use a shared worker pool, configured with `Engine::with_workers`
or `ExecutionConfig` (one worker per available CPU by default; one worker runs
every operator serially). Parallel operators split work into independent tasks
and keep the serial contract: outputs are concatenated in input order, the
first error in input order is the one reported, and dropping a result stream or
satisfying a `LIMIT` cancels outstanding work without surfacing errors from
skipped rows. Batch boundaries are not part of the contract.

Parallel paths: CSV scans split into record-range morsels found with the same
record reader as a serial scan (quoted newlines, CRLF, quotes, null markers and
gzip included), written tables split by page range, and Parquet scans split by
row group (a single-row-group file scans serially). Filter, filter-project and
project evaluate batches as ordered tasks; hash joins build serially and probe
in parallel against the shared build side; grouped aggregation routes rows by
group-key hash to partitions that each worker accumulates in input order, then
merges groups by first-seen position; and stable sorting sorts chunks
independently and merges them with chunk order as the tie-breaker. Catalogs opt
in through `Catalog::scan_morsels`, which defaults to `Ok(None)` so existing
catalogs keep working. `DISTINCT`, join build, single-group/order-sensitive
aggregates and nested subqueries inside workers stay serial.

Join-order selection treats maximal inner-join regions as reorderable and
estimates leaf cardinalities from `Catalog::table_statistics` when available
(CSV catalogs report lazily cached exact row/column statistics over all parts)
or deterministic selectivity heuristics otherwise. Outer joins stay barriers:
their operands and `ON` predicates keep their semantic order, while inner joins
nested inside either input can still be optimized. The chosen order and
`build=right` hash side are shown by `Engine::explain`.

Predicate pushdown starts in the logical optimizer, which attaches `WHERE`
conjuncts to the earliest scan or join input. Before scanning, the executor
splits each scan's filters into a dependency-safe `ScanExpr` payload (defined
in `sqlson-types`, so storage never depends on the planner) for supported
comparisons, `IS [NOT] NULL` and boolean combinations, and residual predicates
that stay in `FilterStream`. It sends projection, predicate, limit and
statistics hints through `Catalog::scan_with`. The default `scan_with`
delegates to `Catalog::scan` so existing catalogs keep working, and the
executor retains its own filters and limit for catalogs that do not advertise
pushdown. `CsvCatalog` evaluates pushed predicates and limits while decoding
projected rows across every part of a table (mapped, buffered, gzip,
headerless or with configured null markers), and consults cached row/column
statistics over all parts when the hint is set to prune scans whose predicate
cannot match. `FilterStream` still evaluates residual predicates such as
function calls, arithmetic or subquery/correlated expressions, and a filtered
scan or `Filter` feeding a `Project` is fused into `FilterProjectStream` so
late materialization avoids gathering predicate-only columns for rejected
rows. Hash aggregation and `DISTINCT` dictionary-encode text keys, while hash
joins use radix partitions over a columnar build side with exact
`int64`/`float64`/`decimal` key equality and preserved probe/build order.

## Layout

| Crate                      | Responsibility                               | Depends on                                |
|----------------------------|----------------------------------------------|-------------------------------------------|
| `sqlson-types`             | Values, decimals, schema, errors, batches, selection vectors, dictionaries, `Catalog` | nothing internal                          |
| `sqlson-lexer`             | SQL tokens                                   | types                                     |
| `sqlson-parser`            | AST and recursive-descent parser             | lexer, types                              |
| `sqlson-storage`           | Retained mmap/buffered CSV catalog, gzip/multi-file tables, inference, overrides, pushdown, statistics, WAL, checkpoints, buffer pool, snapshots | types                                     |
| `sqlson-parquet`           | Parquet catalog, schema mapping, projection scan | types                                     |
| `sqlson-planner`           | Logical/physical plans, logical pushdown, join order, pruning | parser, types                             |
| `sqlson-executor`          | Vectorized operators and write execution     | planner, types                            |
| `sqlson`                   | Embedding facade (`Engine`, `Snapshot`, `QueryResult`) | storage, parquet, planner, executor, parser, types |
| `sqlson-cli`               | clap CLI, REPL, output formats               | sqlson                                    |
| `sqlson-integration-tests` | End-to-end tests over generated CSV and Parquet fixtures | sqlson                           |

Only the facade and CLI depend on more than one layer; the dependency graph is
acyclic and shallow. Storage and executor have no path to the CLI.

## Development

```console
nix develop
just check           # fmt-check, clippy, workspace tests and rustdoc
just bench           # vectorized benchmark (see docs/benchmarks.md)
nix flake check      # fmt, clippy, doc, test, nix-lint and package build (add -L for live logs)
```

The flake uses flake-parts modules (one per concern under `nix/`), crane for
Rust builds and rust-overlay so `rust-toolchain.toml` selects the toolchain for
both Nix and rustup.

## CSV conventions and limits

### Tables and files

- A direct `<name>.csv` or `<name>.csv.gz` file is a single-file table named
  `<name>`. The suffix match is case-insensitive.
- A direct subdirectory `<name>/` containing one or more `.csv` or `.csv.gz`
  files is a multi-file table named `<name>`. Its parts are scanned in
  lexicographic filename order, and nested subdirectories inside it are
  ignored. Other files and directories are ignored.
- Two sources that resolve to the same table name (for example `events.csv`
  and `events/`, or `events.csv` and `events.csv.gz`) are a duplicate-table
  error.
- All parts of a multi-file table must have the same header names and order
  when headers are enabled, or the same field count when headerless. Schema
  inference samples up to `sample_rows` records across the parts in scan order.
- Files must be UTF-8 and comma separated by default; `--delimiter` or
  `CsvOptions::delimiter` selects another single-byte delimiter.
- Plain `.csv` files are memory-mapped read-only once when the catalog opens
  and the mapping is retained for the engine's lifetime and by active scans.
  If a mapping cannot be created, the file bytes are read into memory instead
  and served through the same scan interface.
  `CsvOptions::with_read_mode(ReadMode::Buffered)` forces buffered reads for
  tests or environments where mapping is unavailable. `.csv.gz` files are
  decompressed into memory once when the catalog opens. Do not modify or
  truncate plain backing files while an engine is open; concurrent truncation
  can fault mapped pages.
- Write statements never modify root CSV files; they store written tables under
  `.sqlson/tables`, shadowing a root CSV of the same name. Written tables use
  the internal `.sqlson` format and are not meant to be edited by hand.
  `--type` overrides still apply to CSV discovery; written tables retain the
  types stored when they were created.

### Headers, nulls and types

- The first record is a header by default; names must be non-empty and unique.
  Disable headers with `CsvOptions::with_header(false)` (set `has_header` to
  `false`) or `--headerless`. Headerless files generate columns `column1`,
  `column2`, ... with the field count taken from the first data record, and an
  empty headerless file is an error.
- Every column is nullable. By default an empty field is `NULL`; the null
  marker set is matched exactly and case-sensitively against the decoded field
  text (so a quoted `"NULL"` also matches a `NULL` marker).
- `CsvOptions::with_null_marker(marker)` adds a marker to the default set, as
  does each CLI `--null-marker TEXT` flag. `CsvOptions::with_null_markers(...)`
  replaces the set, so passing an empty iterator keeps empty fields as `""` in
  `utf8` columns. Fields matching a marker are skipped during type inference
  and become `NULL` when scanned.
- Types are inferred as `boolean`, `int64`, `decimal`, `float64` or `utf8`.
  Integer fields become `int64`; decimal notation with a decimal point and no
  exponent (within the decimal bounds below) becomes `decimal`; exponent
  notation and other float text become `float64`. Columns promote by common
  numeric type: `int64` mixed with `decimal` becomes `decimal`, any numeric
  mixture with `float64` becomes `float64`, and any other mixture becomes
  `utf8`; all-null columns become `utf8`.
- `decimal` values are scaled `i128` numbers with at most 38 significant digits
  and at most 18 fractional digits. Decimal text accepts a sign, a decimal
  point and an optional base-10 exponent; values keep their parsed scale for
  display. Addition and subtraction align operands to the larger scale,
  multiplication adds scales, and division rounds half away from zero to at
  most 18 fractional digits and strips trailing zeros; operations that exceed
  the precision/scale bounds return an overflow error. Comparisons between
  `int64`, `decimal` and `float64` are exact; arithmetic widens through
  `int64` -> `decimal` -> `float64`.
- Type overrides apply after inference (`CsvOptions::overrides`, `--type`),
  including generated `column1` names in headerless mode.
- With `SELECT DISTINCT`, `ORDER BY` must reference selected columns.
- Join keys must be comparable; `int64`/`decimal` keys coerce to `decimal`
  (which represents every `int64` exactly), while mixed numeric keys involving
  `float64` compare and hash exactly without lossy widening, so integers and
  decimals beyond `2^53` are not rounded to float keys. Arithmetic still
  widens through `int64` -> `decimal` -> `float64`.

## Parquet tables and mixed directories

`Engine::open` and the CLI auto-discover `.csv`, `.csv.gz`, `.parquet` files
and multi-file CSV/Parquet subdirectories together in the same directory using
`DirectoryCatalog` (duplicate table stems across formats are rejected). You can
also pass a single `.csv`, `.csv.gz` or `.parquet` file directly (read-only,
named after its stem), or omit the path for `FROM`-less queries such as
`sqlson -q "SELECT 1 + 1"`.

Pass `--parquet` to the CLI or call `Engine::open_parquet` to restrict
discovery to `.parquet` files only (read-only, ignoring CSV and `.sqlson`):

```console
$ sqlson --parquet data/warehouse -q "
    SELECT region, count(*) AS sales, sum(amount) AS total
    FROM sales
    GROUP BY region
    ORDER BY total DESC"
```

Every `.parquet` file directly inside the directory becomes a table named
after its file stem, and a direct subdirectory containing `.parquet` files
becomes a multi-file table named after the directory (scanned in lexicographic
order). The schema is read from the Parquet metadata rather than inferred:

| Parquet / Arrow type | sqlson type |
|----------------------|-------------|
| `BOOLEAN` | `boolean` |
| `INT8`/`INT16`/`INT32`/`INT64` | `int64` |
| `UINT8`/`UINT16`/`UINT32` | `int64` |
| `FLOAT`/`DOUBLE` | `float64` |
| `DECIMAL128(p <= 38, 0 <= s <= 18)` | `decimal` |
| `DATE32`/`DATE64` | `date` |
| `TIMESTAMP` (naive or UTC) | `timestamp` |
| UTF-8 strings (`Utf8`/`LargeUtf8`/`Utf8View`) | `utf8` |
| Arrow `Null` | `null` |

Required fields become non-nullable sqlson columns and optional fields become
nullable columns; null values are preserved in decoded batches. Unsupported
types (for example non-UTC timestamps, out-of-range decimals, binary, `uint64`,
lists, structs and maps) are rejected when the catalog opens with a clear
Parquet error.

Scans push column projection, `ScanExpr` predicates (with row-group pruning
from Parquet metadata statistics) and limits into the Parquet reader;
`ParquetCatalog::table_statistics` exposes aggregated row/column statistics
when every row group has complete metadata. Files are decoded by the Apache
Arrow Rust `parquet` crate with its default codecs enabled (Snappy, brotli,
gzip/zlib, LZ4 and Zstandard). `--delimiter`, `--sample-rows`, `--type`, `--headerless`, `--null-marker`, and
`--lineage` apply to CSV sources only and are rejected with `--parquet` or when
opening a single `.parquet` file.

## Roadmap

Milestones 0.1 through 0.10 shipped in `v0.1.0`, and Milestone 0.11 shipped in
`v0.2.0` (zero-Arrow optional `parquet` feature, sandboxed CLI/read-only
controls, query execution budgets, streaming `jsonl` + `--error-format json`,
and CSV `_file`/`_line` lineage with `file:line:column` diagnostics). Planned
`v0.3.0` work focuses on multi-file schema drift, CI validation/quarantine, and
CSV sniffing—while explicitly keeping `.sqlson/` write mode frozen as a scratch
overlay rather than expanding into a full DBMS. See [ROADMAP.md](ROADMAP.md)
for the Design Pillars, Explicit Non-Goals, milestone checklists, and
acceptance criteria.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for the Issues & PRs workflow,
development checks, release checklist and versioning/tag conventions,
[AGENTS.md](AGENTS.md) for the contributor & coding-agent contract,
[SECURITY.md](SECURITY.md) for vulnerability reporting and threat-model notes,
and [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) for community standards. Release
notes live in [CHANGELOG.md](CHANGELOG.md).

## License

sqlson is distributed under the GNU General Public License, version 3 or later. See [LICENSE](LICENSE).
