# sqlson

[![CI](https://img.shields.io/github/actions/workflow/status/4ster-light/sqlson/ci.yml?branch=main&event=push&style=flat-square&label=Checks)](https://github.com/4ster-light/sqlson/actions/workflows/ci.yml)
[![License: GPLv3](https://img.shields.io/badge/license-GPLv3-blue?style=flat-square)](LICENSE)
[![Rust 1.85+](https://img.shields.io/badge/rust-1.85%2B-dea584?logo=rust&logoColor=white&style=flat-square)](rust-toolchain.toml)
[![Nix flake](https://img.shields.io/badge/Nix-flake-5277C3?logo=nixos&logoColor=white&style=flat-square)](flake.nix)

Query a directory of CSV files with SQL. No server, no import step, no schema definitions.

## Table of Contents

- [Quick start](#quick-start)
- [Install and run](#install-and-run)
- [Embedding](#embedding)
- [SQL surface](#sql-surface)
- [How it works](#how-it-works)
- [Layout](#layout)
- [Development](#development)
- [CSV conventions and limits](#csv-conventions-and-limits)
- [Roadmap](#roadmap)
- [Contributing](#contributing)
- [License](#license)

## Quick start

Point sqlson at a directory and every `.csv` file in it becomes a table named
after the file stem. `examples/sales` is a two-file directory (`sales.csv`,
`regions.csv`):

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

## SQL surface

Supported:

- `SELECT [DISTINCT]` expressions, aliases and `*`
- `FROM` one table with `INNER`, `LEFT`, `RIGHT` or `FULL JOIN`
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

Not implemented: subqueries, `UNION` and any write statement. The parser and
planner reject these with a clear message.

## How it works

```mermaid
graph TD
    cli["sqlson-cli<br/>clap CLI, REPL, output formats"]
    facade["sqlson<br/>Engine and QueryResult"]
    executor["sqlson-executor<br/>vectorized batch operators"]
    planner["sqlson-planner<br/>logical to physical, logical pushdown, pruning"]
    parser["sqlson-parser<br/>AST and recursive descent"]
    lexer["sqlson-lexer<br/>SQL tokens"]
    storage["sqlson-storage<br/>retained mmap CSV with buffered fallback, inference, overrides"]
    types["sqlson-types<br/>values, decimals, schema, batches, Catalog trait"]

    cli --> facade
    facade --> executor
    facade --> planner
    facade --> storage
    executor --> planner
    executor --> types
    planner --> parser
    planner --> types
    parser --> lexer
    parser --> types
    lexer --> types
    storage --> types
```

`sqlson-types` defines the shared vocabulary: values, schemas, errors, columnar
batches and the two traits that keep storage and execution apart. Storage
implements `Catalog`, which hands out schema information and a `BatchStream`
per table; the executor only knows those traits, so a different file format can
be added without touching the executor.

A query goes through four stages:

1. **Parse** into an AST (hand-written lexer and recursive-descent parser, with
   expression-nesting depth and node-budget limits).
2. **Plan** into a logical plan, then apply logical predicate pushdown and
   projection pruning so filters are attached to the earliest scan or join
   input and only referenced columns are decoded.
3. **Bind** expressions to column positions, producing a physical plan.
4. **Execute** in batches of 1024 rows: retained mmap (or buffered) CSV scan,
   filter stream, projection, hash join, hash aggregate, distinct, sort, limit.

Predicate pushdown is logical today: the executor builds a `ScanRequest` with
the projected columns and attaches filters as an opaque predicate hint, then
calls `Catalog::scan_with`. The default `scan_with` delegates to
`Catalog::scan` with the projection, and the executor's `FilterStream`
evaluates filters pushed into a scan. Storage-side predicate, limit and
statistics pushdown through that seam is tracked in [ROADMAP.md](ROADMAP.md).

## Layout

| Crate                      | Responsibility                               | Depends on                                |
|----------------------------|----------------------------------------------|-------------------------------------------|
| `sqlson-types`             | Values, schema, errors, batches, `Catalog`   | nothing internal                          |
| `sqlson-lexer`             | SQL tokens                                   | types                                     |
| `sqlson-parser`            | AST and recursive-descent parser             | lexer, types                              |
| `sqlson-storage`           | Retained mmap CSV catalog with buffered fallback, inference, overrides | types                                     |
| `sqlson-planner`           | Logical/physical plans, logical pushdown, pruning | parser, types                             |
| `sqlson-executor`          | Vectorized operators                         | planner, types                            |
| `sqlson`                   | Embedding facade (`Engine`, `QueryResult`)   | storage, planner, executor, parser, types |
| `sqlson-cli`               | clap CLI, REPL, output formats               | sqlson                                    |
| `sqlson-integration-tests` | End-to-end tests over generated CSV fixtures | sqlson                                    |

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

- The first record is a header; headerless files are not supported.
- An empty field is `NULL`; every column is nullable.
- Types are inferred as `boolean`, `int64`, `decimal`, `float64` or `utf8`.
  Integer fields become `int64`; decimal notation with a decimal point and no
  exponent (within the decimal bounds below) becomes `decimal`; exponent
  notation and other float text become `float64`. Columns promote by common
  numeric type: `int64` mixed with `decimal` becomes `decimal`, any numeric
  mixture with `float64` becomes `float64`, and any other mixture becomes
  `utf8`; all-empty columns become `utf8`.
- `decimal` values are scaled `i128` numbers with at most 38 significant digits
  and at most 18 fractional digits. Decimal text accepts a sign, a decimal
  point and an optional base-10 exponent; values keep their parsed scale for
  display. Addition and subtraction align operands to the larger scale,
  multiplication adds scales, and division rounds half away from zero to at
  most 18 fractional digits and strips trailing zeros; operations that exceed
  the precision/scale bounds return an overflow error. Comparisons between
  `int64`, `decimal` and `float64` are exact; arithmetic widens through
  `int64` -> `decimal` -> `float64`.
- Files must be UTF-8, comma separated by default, and directly inside the
  directory (subdirectories are ignored).
- Each CSV file is memory-mapped read-only once when the catalog opens and the
  mapping is retained for the engine's lifetime and by active scans. If a
  mapping cannot be created, the file bytes are read into memory instead and
  served through the same scan interface.
  `CsvOptions::with_read_mode(ReadMode::Buffered)` forces buffered reads for
  tests or environments where mapping is unavailable. Do not modify or truncate
  backing files while an engine is open; concurrent truncation can fault mapped
  pages.
- With `SELECT DISTINCT`, `ORDER BY` must reference selected columns.
- Join keys must be comparable; `int64`/`decimal` keys coerce to `decimal`
  (which represents every `int64` exactly), while mixed numeric keys involving
  `float64` compare and hash exactly without lossy widening, so integers and
  decimals beyond `2^53` are not rounded to float keys. Arithmetic still
  widens through `int64` -> `decimal` -> `float64`.

## Roadmap

Implemented in the current 0.1 line: `SELECT` projections and filters,
`INNER`/`LEFT`/`RIGHT`/`FULL` joins with residual `ON` predicates, aggregates,
`GROUP BY`, `HAVING`, `DISTINCT`, `ORDER BY` expressions, `LIMIT`, `CAST`, the
scalar functions `lower`, `upper`, `length`, `abs`, `round`, `floor`, `ceil`
and `coalesce`, and the `decimal` type with full numeric coercion.

Planned next milestones (details, completed items and acceptance criteria are
in [ROADMAP.md](ROADMAP.md)):

1. Join-order selection.
2. Parquet backend behind `Catalog`; gzip CSV, multi-file tables, null markers,
   headerless option, and storage-side predicate/statistics pushdown through the
   `ScanRequest` seam.
3. Write mode (`CREATE TABLE AS`, `INSERT`, `COPY`) with a mutable catalog.
4. WAL and a buffer pool for write mode, with read snapshots.
5. CTEs and subqueries, then correlated subqueries.
6. Execution performance: selection vectors and late materialization, string
   dictionaries, parallel morsel-driven execution, radix joins, statistics.
7. CLI quality of life: history, completion, `.mode`, writing results to files.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for development checks, release checklist
and versioning/tag conventions. Release notes live in [CHANGELOG.md](CHANGELOG.md).

## License

sqlson is distributed under the GNU General Public License, version 3 or later. See [LICENSE](LICENSE).
