# sqlson

[![CI](https://img.shields.io/github/actions/workflow/status/4ster-light/sqlson/ci.yml?branch=main&event=push&style=flat-square&label=Checks)](https://github.com/4ster-light/sqlson/actions/workflows/ci.yml)
[![License: GPLv3](https://img.shields.io/badge/license-GPLv3-blue?style=flat-square)](LICENSE)
[![Rust 1.85+](https://img.shields.io/badge/rust-1.85%2B-dea584?logo=rust&logoColor=white&style=flat-square)](rust-toolchain.toml)
[![Nix flake](https://img.shields.io/badge/Nix-flake-5277C3?logo=nixos&logoColor=white&style=flat-square)](flake.nix)

Query a directory of CSV or Parquet files with SQL. No server, no import step, no schema definitions. Plain and gzip-compressed CSV files, multi-file table directories and read-only Parquet files are supported.

## Table of Contents

- [Quick start](#quick-start)
- [Install and run](#install-and-run)
- [Embedding](#embedding)
- [SQL surface](#sql-surface)
- [How it works](#how-it-works)
- [Layout](#layout)
- [Development](#development)
- [CSV conventions and limits](#csv-conventions-and-limits)
- [Parquet tables](#parquet-tables)
- [Roadmap](#roadmap)
- [Contributing](#contributing)
- [License](#license)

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

```console
nix build              # result/bin/sqlson
nix run . -- examples/sales -q "SELECT count(*) FROM sales"
cargo run -p sqlson-cli -- examples/sales -q "SELECT count(*) FROM sales"
```

Without `-q`, the CLI starts a shell:

```console
$ sqlson examples/sales
sqlson 0.1.0 - .help for commands, .quit to exit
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

Output formats are `table` (default), `csv` and `json`:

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

`Engine::query_stream` returns the output schema and a stream of columnar
batches for consumers that do not want to materialize the whole result.
`Engine::plan` exposes the physical plan, and `Engine::explain` renders it.

For a directory of `.parquet` files, use `Engine::open_parquet`:

```rust
use sqlson::Engine;

let engine = Engine::open_parquet("examples/parquet_sales")?;
let result = engine.query("SELECT region, sum(amount) AS total FROM sales GROUP BY region")?;
for row in result.rows() {
    println!("{}: {:?}", row[0], row[1]);
}
```

## SQL surface

Supported:

- `SELECT [DISTINCT]` expressions, aliases and `*`
- `WITH` common table expressions, single or multiple in definition order,
  with optional explicit column lists; later CTEs can reference earlier ones
- `FROM` tables and derived tables `(SELECT ...) [AS] alias [(columns)]` with
  `INNER`, `LEFT`, `RIGHT` or `FULL JOIN`
- Expression subqueries: scalar `(SELECT ...)`, `[NOT] IN (SELECT ...)` and
  `[NOT] EXISTS (SELECT ...)`, including correlated references to enclosing
  query scopes and nested correlation
- `ON` conditions mixing equality keys with any other predicates
- `WHERE` and `HAVING` with `AND`, `OR`, `NOT`, comparisons, `IS [NOT] NULL`
  and arithmetic
- `GROUP BY` with `count`, `sum`, `avg`, `min`, `max`
- `ORDER BY` output columns, output aliases, one-based ordinals or any
  expression over the query inputs, `ASC`/`DESC`
- `LIMIT`
- `CAST` and the scalar functions `lower`, `upper`, `length`, `abs`, `round`,
  `floor`, `ceil`, `coalesce`
- Exact `decimal` values with decimal literals, `CAST(... AS decimal)`,
  arithmetic, comparisons, aggregate functions and `ORDER BY`

Not implemented: `WITH RECURSIVE`, `UNION`, write statements, `IN` value lists
(`IN` takes a subquery), and correlated derived tables/`LATERAL` (derived table
and CTE bodies can use visible CTEs but cannot reference outer query columns).
These are rejected with a clear message. Scalar and `IN` subqueries must return
one column, and a scalar subquery returns `NULL` for zero rows and raises an
error for more than one row.

## How it works

```mermaid
graph TD
    cli["sqlson-cli<br/>clap CLI, REPL, output formats"]
    facade["sqlson<br/>Engine and QueryResult"]
    executor["sqlson-executor<br/>vectorized batch operators"]
    planner["sqlson-planner<br/>logical to physical, logical pushdown, pruning"]
    parser["sqlson-parser<br/>AST and recursive descent"]
    lexer["sqlson-lexer<br/>SQL tokens"]
    storage["sqlson-storage<br/>retained mmap/buffered CSV, gzip/multi-file, inference, overrides, pushdown, statistics"]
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
batches and the two traits that keep storage and execution apart. Storage
backends implement `Catalog`, which hands out schema information and a
`BatchStream` per table; the executor only knows those traits, so CSV and
Parquet share the same execution path.

A query goes through four stages:

1. **Parse** into an AST (hand-written lexer and recursive-descent parser, with
   expression-nesting, query-nesting and node-budget limits).
2. **Plan** into a logical plan, then apply logical predicate pushdown and
   projection pruning so filters are attached to the earliest scan or join
   input and only referenced columns are decoded. CTEs and derived tables become
   independently optimized aliased subplans; expression subqueries carry their
   own logical plans and resolve enclosing column references by scope depth.
3. **Bind** expressions to column positions, producing a physical plan. Outer
   references inside a correlated subquery become correlation parameters of
   that subquery.
4. **Execute** in batches of 1024 rows: retained mmap (or buffered) CSV or
   Parquet scan, filter stream, projection, hash join, hash aggregate,
   distinct, sort, limit. Uncorrelated subqueries run once per outer batch;
   correlated subqueries run per outer row with the bound parameter values.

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
function calls, arithmetic or subquery/correlated expressions.

## Layout

| Crate                      | Responsibility                               | Depends on                                |
|----------------------------|----------------------------------------------|-------------------------------------------|
| `sqlson-types`             | Values, schema, errors, batches, `Catalog`   | nothing internal                          |
| `sqlson-lexer`             | SQL tokens                                   | types                                     |
| `sqlson-parser`            | AST and recursive-descent parser             | lexer, types                              |
| `sqlson-storage`           | Retained mmap/buffered CSV catalog, gzip/multi-file tables, inference, overrides, pushdown, statistics | types                                     |
| `sqlson-parquet`           | Parquet catalog, schema mapping, projection scan | types                                     |
| `sqlson-planner`           | Logical/physical plans, logical pushdown, pruning | parser, types                             |
| `sqlson-executor`          | Vectorized operators                         | planner, types                            |
| `sqlson`                   | Embedding facade (`Engine`, `QueryResult`)   | storage, parquet, planner, executor, parser, types |
| `sqlson-cli`               | clap CLI, REPL, output formats               | sqlson                                    |
| `sqlson-integration-tests` | End-to-end tests over generated CSV and Parquet fixtures | sqlson                           |

Only the facade and CLI depend on more than one layer; the dependency graph is
acyclic and shallow. Storage and executor have no path to the CLI.

## Development

```console
nix develop
cargo test --workspace
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo fmt --all --check
nix flake check      # fmt, clippy and test checks in the Nix sandbox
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

## Parquet tables

Pass `--parquet` to the CLI or call `Engine::open_parquet` to read a directory
of `.parquet` files instead of CSV:

```console
$ sqlson --parquet data/warehouse -q "
    SELECT region, count(*) AS sales, sum(amount) AS total
    FROM sales
    GROUP BY region
    ORDER BY total DESC"
```

Every `.parquet` file directly inside the directory becomes a table named
after its file stem; subdirectories and non-Parquet files are ignored, and
duplicate stems are rejected. The schema is read from the Parquet metadata
rather than inferred:

| Parquet / Arrow type | sqlson type |
|----------------------|-------------|
| `BOOLEAN` | `boolean` |
| `INT8`/`INT16`/`INT32`/`INT64` | `int64` |
| `UINT8`/`UINT16`/`UINT32` | `int64` |
| `FLOAT`/`DOUBLE` | `float64` |
| UTF-8 strings (`Utf8`/`LargeUtf8`/`Utf8View`) | `utf8` |
| Arrow `Null` | `null` |

Required fields become non-nullable sqlson columns and optional fields become
nullable columns; null values are preserved in decoded batches. Unsupported
types (for example timestamps, dates, Parquet decimal columns, binary,
`uint64`, lists, structs and maps) are rejected when the catalog opens with a
clear Parquet error.

Scans push the projected column list into the Parquet reader, so unreferenced
columns are not decoded. Predicate pushdown is still logical: pushed filters
are evaluated by the executor's filter stream, and the `ScanRequest` limit and
statistics hints are not yet used. Files are decoded by the Apache Arrow Rust
`parquet` crate with its default codecs enabled (Snappy, brotli, gzip/zlib,
LZ4 and Zstandard). CSV remains the default; `--delimiter`, `--sample-rows`,
`--type`, `--headerless` and `--null-marker` apply to CSV directories only and
are rejected together with `--parquet`.

## Roadmap

Implemented in the current 0.1 line: `SELECT` projections and filters,
`INNER`/`LEFT`/`RIGHT`/`FULL` joins with residual `ON` predicates, aggregates,
`GROUP BY`, `HAVING`, `DISTINCT`, `ORDER BY` expressions, `LIMIT`, `CAST`, the
scalar functions `lower`, `upper`, `length`, `abs`, `round`, `floor`, `ceil`
and `coalesce`, the `decimal` type with full numeric coercion, `WITH` CTEs,
derived tables, and scalar/`IN`/`EXISTS` subqueries including correlated
subqueries, gzip, multi-file directory, configurable-null-marker and headerless
CSV storage, CSV-side predicate, limit and statistics pushdown through the
`ScanRequest` seam, and a read-only Parquet backend behind `Catalog`.

Planned next milestones (details, completed items and acceptance criteria are
in [ROADMAP.md](ROADMAP.md)):

1. Join-order selection.
2. Write mode (`CREATE TABLE AS`, `INSERT`, `COPY`) with a mutable catalog.
3. WAL and a buffer pool for write mode, with read snapshots.
4. Execution performance: selection vectors and late materialization, string
   dictionaries, parallel morsel-driven execution, radix joins, statistics.
5. CLI quality of life: history, completion, `.mode`, writing results to files.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for development checks, release checklist
and versioning/tag conventions. Release notes live in [CHANGELOG.md](CHANGELOG.md).

## License

sqlson is distributed under the GNU General Public License, version 3 or later. See [LICENSE](LICENSE).
