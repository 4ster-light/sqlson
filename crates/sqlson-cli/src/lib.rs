//! Command line interface for sqlson.
//!
//! The binary is a thin wrapper around [`run`]; the real work happens in the
//! `sqlson` facade. `run_with` exists so tests can drive the CLI with captured
//! input and output.

#![deny(missing_docs)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

mod completion;
mod history;
mod output;
mod repl;
mod terminal;

use std::io::{BufRead, IsTerminal, Write};
use std::path::{Path, PathBuf};

use anyhow::Context as _;
use sqlson::{CsvOptions, Engine, ExecutionResult, PlannedStatement};

use crate::history::History;
pub use crate::output::OutputFormat;
use crate::output::OutputTarget;

/// Query directories or files of CSV and Parquet data with SQL.
#[derive(Debug, clap::Parser)]
#[command(
    name = "sqlson",
    version,
    about = "Query and write directories or files of CSV and Parquet data with SQL",
    long_about = "Runs SQL statements directly over .csv, .csv.gz and .parquet files in a directory \
                  (or a single .csv, .csv.gz or .parquet file). There is no server and no loading step: \
                  point it at a directory to auto-discover CSV and Parquet tables together (including \
                  multi-file CSV and Parquet subdirectories), or pass a single file to query it as a \
                  read-only table named after its stem. Omit PATH for FROM-less queries (for example \
                  `sqlson -q \"SELECT 1 + 1\"`). Pass --parquet to restrict discovery to Parquet files. \
                  Write statements (CREATE TABLE AS, INSERT, COPY, DROP TABLE) persist into the \
                  directory's .sqlson folder while leaving root CSV and Parquet files untouched."
)]
pub struct Cli {
    /// Directory or single .csv/.csv.gz/.parquet file to query (defaults to '.' when omitted for table queries).
    #[arg(value_name = "PATH")]
    pub path: Option<PathBuf>,

    /// Read .parquet files only (ignore CSV files and .sqlson write overlays).
    #[arg(long)]
    pub parquet: bool,

    /// Run one query and exit instead of starting the REPL.
    #[arg(short, long, value_name = "SQL")]
    pub query: Option<String>,

    /// Result format for one-shot queries and the REPL.
    #[arg(
        short,
        long,
        value_enum,
        default_value = "table",
        visible_alias = "mode"
    )]
    pub format: OutputFormat,

    /// Write query output to FILE instead of standard output.
    #[arg(short, long, value_name = "FILE")]
    pub output: Option<PathBuf>,

    /// File used to persist REPL history.
    #[arg(long, value_name = "FILE")]
    pub history_file: Option<PathBuf>,

    /// Override a column type, for example --type sales.amount=float64.
    #[arg(long = "type", value_name = "TABLE.COLUMN=TYPE")]
    pub types: Vec<String>,

    /// Field delimiter used by the CSV files.
    #[arg(long, value_name = "CHAR")]
    pub delimiter: Option<String>,

    /// Number of rows sampled when inferring column types.
    #[arg(long, value_name = "ROWS")]
    pub sample_rows: Option<usize>,

    /// Treat each CSV file as headerless; columns are named column1, column2, ...
    #[arg(long)]
    pub headerless: bool,

    /// Additional field value treated as SQL NULL (repeatable). Empty fields
    /// are treated as NULL by default.
    #[arg(long = "null-marker", value_name = "TEXT")]
    pub null_markers: Vec<String>,

    /// Print the physical plan instead of running the query.
    #[arg(long)]
    pub explain: bool,
}

/// Runs the CLI against the process standard streams.
pub fn run(cli: Cli) -> anyhow::Result<()> {
    let stdin = std::io::stdin();
    let interactive = stdin.is_terminal();
    let mut input = stdin.lock();
    let stdout = std::io::stdout();
    let mut out = stdout.lock();
    let stderr = std::io::stderr();
    let mut err = stderr.lock();
    let history_path = resolve_history_path(&cli, interactive);
    run_with_streams_inner(
        cli,
        &mut out,
        &mut err,
        &mut input,
        interactive,
        history_path,
    )
}

/// Runs the CLI with explicit streams.
///
/// Explicit streams are treated as non-interactive: the REPL emits no banner
/// or prompts, because interactivity is a property of the passed stream rather
/// than of the process standard input. [`run`] enables prompts when process
/// stdin is a terminal. History is only persisted when `--history-file` is
/// passed; [`run`] additionally uses the default history location for
/// interactive sessions.
pub fn run_with(
    cli: Cli,
    out: &mut dyn Write,
    err: &mut dyn Write,
    input: &mut dyn BufRead,
) -> anyhow::Result<()> {
    run_with_streams(cli, out, err, input, false)
}

fn run_with_streams(
    cli: Cli,
    out: &mut dyn Write,
    err: &mut dyn Write,
    input: &mut dyn BufRead,
    interactive: bool,
) -> anyhow::Result<()> {
    let history_path = cli.history_file.clone();
    run_with_streams_inner(cli, out, err, input, interactive, history_path)
}

fn run_with_streams_inner(
    cli: Cli,
    out: &mut dyn Write,
    err: &mut dyn Write,
    input: &mut dyn BufRead,
    interactive: bool,
    history_path: Option<PathBuf>,
) -> anyhow::Result<()> {
    let has_csv_flags = cli.delimiter.is_some()
        || cli.sample_rows.is_some()
        || !cli.types.is_empty()
        || cli.headerless
        || !cli.null_markers.is_empty();
    let csv_only_msg = "--delimiter, --sample-rows, --type, --headerless and --null-marker apply to CSV directories only";

    let engine = if cli.parquet {
        if has_csv_flags {
            anyhow::bail!("{csv_only_msg}");
        }
        let target_path = cli.path.as_deref().unwrap_or_else(|| Path::new("."));
        Engine::open_parquet(target_path)
            .with_context(|| format!("failed to open {}", target_path.display()))?
    } else if let Some(path) = &cli.path {
        let is_parquet_file = path.is_file()
            && path
                .extension()
                .and_then(|ext| ext.to_str())
                .is_some_and(|ext| ext.eq_ignore_ascii_case("parquet"));
        if is_parquet_file && has_csv_flags {
            anyhow::bail!("{csv_only_msg}");
        }
        Engine::open_with(path, build_options(&cli)?)
            .with_context(|| format!("failed to open {}", path.display()))?
    } else {
        let use_empty = if !has_csv_flags {
            cli.query.as_deref().is_some_and(|sql| {
                let empty = Engine::open_empty();
                matches!(
                    empty.plan_statement(sql),
                    Ok(PlannedStatement::Query(_) | PlannedStatement::CopyTo { .. })
                )
            })
        } else {
            false
        };
        if use_empty {
            Engine::open_empty()
        } else {
            let dot = Path::new(".");
            Engine::open_with(dot, build_options(&cli)?)
                .with_context(|| format!("failed to open {}", dot.display()))?
        }
    };

    let mut target = match &cli.output {
        Some(path) => OutputTarget::file(path.clone()),
        None => OutputTarget::stdout(),
    };
    let write_context = match &cli.output {
        Some(path) => format!("failed to write {}", path.display()),
        None => "failed to write output".to_string(),
    };

    if let Some(query) = &cli.query {
        if cli.explain {
            let plan = engine.explain(query)?;
            target
                .write_text(out, &plan)
                .with_context(|| write_context.clone())?;
        } else {
            match engine.execute(query)? {
                ExecutionResult::Query(result) => {
                    target
                        .write_result(out, &result, cli.format)
                        .with_context(|| write_context.clone())?;
                }
                ExecutionResult::Write { rows_affected } => {
                    target
                        .write_text(out, &format!("{rows_affected} row(s) affected"))
                        .with_context(|| write_context.clone())?;
                }
            }
        }
        return Ok(());
    }

    let (history, history_error) = History::load(history_path);
    if let Some(error) = history_error {
        writeln!(err, "warning: could not read history: {error}")?;
    }
    let terminal = interactive && cfg!(unix);
    repl::run(
        &engine,
        repl::ReplOptions {
            format: cli.format,
            output: target,
            history,
            interactive,
            terminal,
        },
        out,
        err,
        input,
    )
}

fn resolve_history_path(cli: &Cli, interactive: bool) -> Option<PathBuf> {
    if let Some(path) = &cli.history_file {
        return Some(path.clone());
    }
    if !interactive {
        return None;
    }
    default_history_path()
}

fn default_history_path() -> Option<PathBuf> {
    if let Some(path) = std::env::var_os("SQLSON_HISTORY") {
        if !path.is_empty() {
            return Some(PathBuf::from(path));
        }
    }
    if let Some(state) = std::env::var_os("XDG_STATE_HOME") {
        if !state.is_empty() {
            return Some(PathBuf::from(state).join("sqlson").join("history"));
        }
    }
    std::env::var_os("HOME")
        .filter(|home| !home.is_empty())
        .map(|home| {
            PathBuf::from(home)
                .join(".local")
                .join("state")
                .join("sqlson")
                .join("history")
        })
}

fn build_options(cli: &Cli) -> anyhow::Result<CsvOptions> {
    let mut options = CsvOptions::default().with_header(!cli.headerless);
    if let Some(delimiter) = &cli.delimiter {
        match delimiter.as_bytes() {
            [byte] => options.delimiter = *byte,
            _ => anyhow::bail!("--delimiter must be a single ASCII character"),
        }
    }
    if let Some(rows) = cli.sample_rows {
        options.sample_rows = rows.max(1);
    }
    for spec in &cli.types {
        options.overrides.insert_spec(spec)?;
    }
    for marker in &cli.null_markers {
        if !options.null_markers.contains(marker) {
            options.null_markers.push(marker.clone());
        }
    }
    Ok(options)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use arrow_array::{Float64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
    use clap::Parser;
    use parquet::arrow::ArrowWriter;
    use std::io::Cursor;
    use std::sync::Arc;

    fn fixture() -> tempfile::TempDir {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(
            directory.path().join("sales.csv"),
            "region,amount\nnorth,10.5\nsouth,7\neast,22\n",
        )
        .unwrap();
        directory
    }

    fn parquet_fixture() -> tempfile::TempDir {
        let directory = tempfile::tempdir().unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("region", ArrowDataType::Utf8, false),
            ArrowField::new("amount", ArrowDataType::Float64, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["north", "south", "east"])),
                Arc::new(Float64Array::from(vec![Some(10.5), Some(7.0), None])),
            ],
        )
        .unwrap();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(directory.path().join("sales.parquet")).unwrap(),
            schema,
            None,
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        directory
    }

    fn run_cli(args: &[&str]) -> (String, String) {
        let cli = Cli::parse_from(std::iter::once("sqlson").chain(args.iter().copied()));
        let mut out = Vec::new();
        let mut err = Vec::new();
        let mut input = Cursor::new(Vec::new());
        run_with(cli, &mut out, &mut err, &mut input).unwrap();
        (
            String::from_utf8(out).unwrap(),
            String::from_utf8(err).unwrap(),
        )
    }

    fn run_repl(directory: &tempfile::TempDir, args: &[&str], input: &str) -> (String, String) {
        let cli = Cli::parse_from(
            std::iter::once("sqlson")
                .chain([directory.path().to_str().unwrap()])
                .chain(args.iter().copied()),
        );
        let mut out = Vec::new();
        let mut err = Vec::new();
        let mut cursor = Cursor::new(input.as_bytes().to_vec());
        run_with(cli, &mut out, &mut err, &mut cursor).unwrap();
        (
            String::from_utf8(out).unwrap(),
            String::from_utf8(err).unwrap(),
        )
    }

    #[test]
    fn runs_a_query_with_csv_output() {
        let directory = fixture();
        let (out, err) = run_cli(&[
            directory.path().to_str().unwrap(),
            "-q",
            "SELECT region, amount FROM sales ORDER BY amount",
            "-f",
            "csv",
        ]);
        assert_eq!(out, "region,amount\nsouth,7\nnorth,10.5\neast,22\n");
        assert!(err.is_empty(), "{err}");
    }

    #[test]
    fn runs_a_query_with_json_output() {
        let directory = fixture();
        let (out, err) = run_cli(&[
            directory.path().to_str().unwrap(),
            "-q",
            "SELECT count(*) AS n FROM sales",
            "-f",
            "json",
        ]);
        assert!(out.contains("\"n\": 3"), "{out}");
        assert!(err.is_empty(), "{err}");
    }

    #[test]
    fn mode_flag_alias_selects_the_output_format() {
        let directory = fixture();
        let (out, err) = run_cli(&[
            directory.path().to_str().unwrap(),
            "-q",
            "SELECT region FROM sales ORDER BY region",
            "--mode",
            "csv",
        ]);
        assert_eq!(out, "region\neast\nnorth\nsouth\n");
        assert!(err.is_empty(), "{err}");
    }

    #[test]
    fn prints_an_aligned_table() {
        let directory = fixture();
        let (out, _) = run_cli(&[
            directory.path().to_str().unwrap(),
            "-q",
            "SELECT region FROM sales ORDER BY region",
        ]);
        assert!(out.contains("region"), "{out}");
        assert!(out.contains("east"), "{out}");
        assert!(out.contains("south"), "{out}");
    }

    #[test]
    fn explains_a_query() {
        let directory = fixture();
        let (out, _) = run_cli(&[
            directory.path().to_str().unwrap(),
            "-q",
            "SELECT region FROM sales WHERE amount > 1",
            "--explain",
        ]);
        assert!(out.contains("Scan sales"), "{out}");
        assert!(out.contains("filter"), "{out}");
    }

    #[test]
    fn decimal_outputs_preserve_precision() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(
            directory.path().join("prices.csv"),
            "v\n123456789012345678901234567890.123456\n",
        )
        .unwrap();
        let (json, err) = run_cli(&[
            directory.path().to_str().unwrap(),
            "-q",
            "SELECT v FROM prices",
            "-f",
            "json",
        ]);
        assert!(err.is_empty(), "{err}");
        assert!(
            json.contains("123456789012345678901234567890.123456"),
            "{json}"
        );

        let (csv, err) = run_cli(&[
            directory.path().to_str().unwrap(),
            "-q",
            "SELECT v FROM prices",
            "-f",
            "csv",
        ]);
        assert!(err.is_empty(), "{err}");
        assert_eq!(csv, "v\n123456789012345678901234567890.123456\n");
    }

    #[test]
    fn reports_query_errors() {
        let directory = fixture();
        let cli = Cli::parse_from([
            "sqlson",
            directory.path().to_str().unwrap(),
            "-q",
            "SELECT nope FROM sales",
        ]);
        let mut out = Vec::new();
        let mut err = Vec::new();
        let mut input = Cursor::new(Vec::new());
        assert!(run_with(cli, &mut out, &mut err, &mut input).is_err());
    }

    #[test]
    fn json_output_keeps_duplicate_headers_distinct() {
        let directory = fixture();
        let (out, err) = run_cli(&[
            directory.path().to_str().unwrap(),
            "-q",
            "SELECT region AS r, amount AS r FROM sales ORDER BY amount LIMIT 1",
            "-f",
            "json",
        ]);
        assert!(err.is_empty(), "{err}");
        let value: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(
            value[0]["r"],
            serde_json::Value::String("south".to_string())
        );
        assert_eq!(value[0]["r_2"].as_f64(), Some(7.0));
    }

    #[test]
    fn one_shot_output_flag_writes_to_a_file() {
        let directory = fixture();
        let output_path = directory.path().join("result.csv");
        let (out, err) = run_cli(&[
            directory.path().to_str().unwrap(),
            "-q",
            "SELECT region FROM sales ORDER BY region",
            "-f",
            "csv",
            "-o",
            output_path.to_str().unwrap(),
        ]);
        assert!(out.is_empty(), "{out}");
        assert!(err.is_empty(), "{err}");
        assert_eq!(
            std::fs::read_to_string(&output_path).unwrap(),
            "region\neast\nnorth\nsouth\n"
        );
    }

    #[test]
    fn one_shot_output_flag_writes_explain_output_to_a_file() {
        let directory = fixture();
        let output_path = directory.path().join("plan.txt");
        let (out, err) = run_cli(&[
            directory.path().to_str().unwrap(),
            "-q",
            "SELECT region FROM sales",
            "--explain",
            "-o",
            output_path.to_str().unwrap(),
        ]);
        assert!(out.is_empty(), "{out}");
        assert!(err.is_empty(), "{err}");
        let plan = std::fs::read_to_string(&output_path).unwrap();
        assert!(plan.contains("Scan sales"), "{plan}");
    }

    #[test]
    fn explicit_streams_do_not_inherit_process_tty_interactivity() {
        let directory = fixture();
        let cli = Cli::parse_from(["sqlson", directory.path().to_str().unwrap(), "-f", "csv"]);
        let mut out = Vec::new();
        let mut err = Vec::new();
        let mut input = Cursor::new(b"SELECT count(*) AS n FROM sales;\n.quit\n".to_vec());
        run_with_streams(cli, &mut out, &mut err, &mut input, false).unwrap();
        let out = String::from_utf8(out).unwrap();
        assert!(out.contains("n\n3"), "{out}");
        assert!(!out.contains("sqlson>"), "{out}");
        assert!(!out.contains("for commands"), "{out}");

        let cli = Cli::parse_from(["sqlson", directory.path().to_str().unwrap()]);
        let mut out = Vec::new();
        let mut err = Vec::new();
        let mut input = Cursor::new(b".quit\n".to_vec());
        run_with_streams(cli, &mut out, &mut err, &mut input, true).unwrap();
        let out = String::from_utf8(out).unwrap();
        assert!(out.contains("for commands"), "{out}");
        assert!(out.contains("sqlson>"), "{out}");
        assert!(err.is_empty());
    }

    fn gzip_bytes(text: &str) -> Vec<u8> {
        use flate2::Compression;
        use flate2::write::GzEncoder;
        use std::io::Write;

        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(text.as_bytes()).unwrap();
        encoder.finish().unwrap()
    }

    #[test]
    fn supports_headerless_and_null_marker_options() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("events.csv"), "1,NULL\n2,north\n").unwrap();
        let (out, err) = run_cli(&[
            directory.path().to_str().unwrap(),
            "-q",
            "SELECT column1, column2 FROM events ORDER BY column1",
            "-f",
            "csv",
            "--headerless",
            "--null-marker",
            "NULL",
        ]);
        assert_eq!(out, "column1,column2\n1,\n2,north\n");
        assert!(err.is_empty(), "{err}");
    }

    #[test]
    fn queries_gzip_and_multi_file_tables() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(
            directory.path().join("sales.csv.gz"),
            gzip_bytes("region,amount\nnorth,10\nsouth,7\n"),
        )
        .unwrap();
        let north = directory.path().join("north");
        std::fs::create_dir(&north).unwrap();
        std::fs::write(north.join("part-1.csv"), "region,manager\nnorth,ada\n").unwrap();
        std::fs::write(
            north.join("part-2.csv.gz"),
            gzip_bytes("region,manager\nsouth,grace\n"),
        )
        .unwrap();
        let (out, err) = run_cli(&[
            directory.path().to_str().unwrap(),
            "-q",
            "SELECT s.region, n.manager FROM sales s JOIN north n ON s.region = n.region \
             ORDER BY s.region",
            "-f",
            "csv",
        ]);
        assert_eq!(out, "region,manager\nnorth,ada\nsouth,grace\n");
        assert!(err.is_empty(), "{err}");
    }

    #[test]
    fn queries_parquet_directories_with_flag() {
        let directory = parquet_fixture();
        let (out, err) = run_cli(&[
            directory.path().to_str().unwrap(),
            "--parquet",
            "-q",
            "SELECT region, amount FROM sales ORDER BY amount",
            "-f",
            "csv",
        ]);
        assert_eq!(out, "region,amount\nsouth,7.0\nnorth,10.5\neast,\n");
        assert!(err.is_empty(), "{err}");
    }

    #[test]
    fn parquet_flag_rejects_csv_only_options() {
        let directory = parquet_fixture();
        for csv_only in [
            vec!["--delimiter", ";"],
            vec!["--sample-rows", "10"],
            vec!["--type", "sales.amount=float64"],
            vec!["--headerless"],
            vec!["--null-marker", "NULL"],
        ] {
            let mut args = vec!["sqlson", directory.path().to_str().unwrap(), "--parquet"];
            args.extend(csv_only);
            args.extend(["-q", "SELECT count(*) FROM sales"]);
            let cli = Cli::parse_from(args);
            let mut out = Vec::new();
            let mut err = Vec::new();
            let mut input = Cursor::new(Vec::new());
            let error = run_with(cli, &mut out, &mut err, &mut input).unwrap_err();
            assert!(
                error.to_string().contains("CSV directories only"),
                "{error}"
            );
        }
    }

    #[test]
    fn reads_statements_from_the_repl_input() {
        let directory = fixture();
        let cli = Cli::parse_from(["sqlson", directory.path().to_str().unwrap(), "-f", "csv"]);
        let mut out = Vec::new();
        let mut err = Vec::new();
        let mut input =
            Cursor::new(b"SELECT region FROM sales ORDER BY region;\n.tables\n.quit\n".to_vec());
        run_with(cli, &mut out, &mut err, &mut input).unwrap();
        let out = String::from_utf8(out).unwrap();
        assert!(out.contains("east"), "{out}");
        assert!(out.contains("sales"), "{out}");
        assert!(err.is_empty(), "{}", String::from_utf8_lossy(&err));
    }

    #[test]
    fn write_statements_persist_across_cli_invocations() {
        let directory = fixture();
        let path = directory.path().to_str().unwrap();
        let (create_out, err) = run_cli(&[
            path,
            "-q",
            "CREATE TABLE north AS SELECT region, amount FROM sales WHERE region = 'north'",
        ]);
        assert!(create_out.contains("1 row(s) affected"), "{create_out}");
        assert!(err.is_empty(), "{err}");

        let (insert_out, err) = run_cli(&[path, "-q", "INSERT INTO north VALUES ('north', 99.5)"]);
        assert!(insert_out.contains("1 row(s) affected"), "{insert_out}");
        assert!(err.is_empty(), "{err}");

        let (out, err) = run_cli(&[
            path,
            "-f",
            "csv",
            "-q",
            "SELECT region, amount FROM north ORDER BY amount",
        ]);
        assert!(err.is_empty(), "{err}");
        assert_eq!(out, "region,amount\nnorth,10.5\nnorth,99.5\n");

        let (explain_out, err) = run_cli(&[
            path,
            "--explain",
            "-q",
            "INSERT INTO north VALUES ('north', 1.0)",
        ]);
        assert!(explain_out.contains("InsertValues north"), "{explain_out}");
        assert!(err.is_empty(), "{err}");
    }

    #[test]
    fn repl_executes_write_statements() {
        let directory = fixture();
        let cli = Cli::parse_from(["sqlson", directory.path().to_str().unwrap(), "-f", "csv"]);
        let mut out = Vec::new();
        let mut err = Vec::new();
        let mut input = Cursor::new(
            b"CREATE TABLE repl AS SELECT region FROM sales LIMIT 1;\n\
              INSERT INTO repl VALUES ('added');\n\
              SELECT region FROM repl ORDER BY region;\n.quit\n"
                .to_vec(),
        );
        run_with(cli, &mut out, &mut err, &mut input).unwrap();
        let out = String::from_utf8(out).unwrap();
        assert!(out.contains("1 row(s) affected"), "{out}");
        assert!(out.contains("added"), "{out}");
        assert!(out.contains("north"), "{out}");
        assert!(err.is_empty(), "{}", String::from_utf8_lossy(&err));
    }

    #[test]
    fn mode_command_switches_formats_and_reports_current_mode() {
        let directory = fixture();
        let input = "\
.mode csv
SELECT region FROM sales ORDER BY region;
.mode json
SELECT count(*) AS n FROM sales;
.mode
.mode nope
.mode
.mode table
SELECT region FROM sales ORDER BY region LIMIT 1;
.quit
";
        let (out, err) = run_repl(&directory, &[], input);
        assert!(out.contains("region\neast\nnorth\nsouth\n"), "{out}");
        assert!(out.contains("\"n\": 3"), "{out}");
        assert_eq!(out.matches("json\n").count(), 2, "{out}");
        assert!(out.contains("region\n------\neast"), "{out}");
        assert!(
            err.contains("unknown mode 'nope'"),
            "expected invalid mode error, got {err}"
        );
    }

    #[test]
    fn output_command_redirects_and_resets_query_results() {
        let directory = fixture();
        let output_path = directory.path().join("repl-results.csv");
        let input = format!(
            "\
.mode csv
.output {}
SELECT region FROM sales ORDER BY region LIMIT 1;
SELECT region FROM sales ORDER BY region DESC LIMIT 1;
.output
.output stdout
SELECT count(*) AS n FROM sales;
.quit
",
            output_path.display()
        );
        let (out, err) = run_repl(&directory, &[], &input);
        assert!(err.is_empty(), "{err}");
        assert!(
            out.contains(output_path.to_str().unwrap()),
            "expected .output to print the current destination: {out}"
        );
        assert!(out.contains("n\n3"), "{out}");
        assert!(!out.contains("east\nsouth"), "{out}");
        let written = std::fs::read_to_string(&output_path).unwrap();
        assert_eq!(written, "region\neast\nregion\nsouth\n");
    }

    #[test]
    fn output_command_redirects_write_responses() {
        let directory = fixture();
        let output_path = directory.path().join("repl-write.txt");
        let input = format!(
            "\
.output {}
CREATE TABLE repl_out AS SELECT region FROM sales LIMIT 1;
.output stdout
SELECT region FROM repl_out;
.quit
",
            output_path.display()
        );
        let (out, err) = run_repl(&directory, &[], &input);
        assert!(err.is_empty(), "{err}");
        assert!(out.contains("north"), "{out}");
        assert!(!out.contains("row(s) affected"), "{out}");
        assert_eq!(
            std::fs::read_to_string(&output_path).unwrap(),
            "1 row(s) affected\n"
        );
    }

    #[test]
    fn history_file_records_commands_and_statements() {
        let directory = fixture();
        let history_path = directory.path().join("state").join("history");
        let args = ["--history-file", history_path.to_str().unwrap()];
        let input = "\
.mode csv
SELECT region
  FROM sales
  ORDER BY region
  LIMIT 1;
.quit
";
        let (out, err) = run_repl(&directory, &args, input);
        assert!(err.is_empty(), "{err}");
        assert!(out.contains("region\neast"), "{out}");
        assert_eq!(
            std::fs::read_to_string(&history_path).unwrap(),
            ".mode csv\nSELECT region FROM sales ORDER BY region LIMIT 1;\n"
        );

        // Running again loads the existing history and does not duplicate a
        // consecutive identical statement.
        let (_, err) = run_repl(
            &directory,
            &args,
            "SELECT region FROM sales ORDER BY region LIMIT 1;\n.quit\n",
        );
        assert!(err.is_empty(), "{err}");
        assert_eq!(
            std::fs::read_to_string(&history_path).unwrap(),
            ".mode csv\nSELECT region FROM sales ORDER BY region LIMIT 1;\n"
        );
    }

    #[test]
    fn non_interactive_repl_does_not_write_history_without_a_flag() {
        let directory = fixture();
        let cli = Cli::parse_from(["sqlson", directory.path().to_str().unwrap()]);
        assert!(resolve_history_path(&cli, false).is_none());

        let input = "SELECT count(*) AS n FROM sales;\n.quit\n";
        let (out, err) = run_repl(&directory, &["-f", "csv"], input);
        assert!(out.contains("n\n3"), "{out}");
        assert!(err.is_empty(), "{err}");
        assert!(!directory.path().join(".sqlson_history").exists());
        assert!(!directory.path().join("history").exists());
    }

    #[test]
    fn one_shot_output_flag_handles_decimal_results_and_write_responses() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(
            directory.path().join("prices.csv"),
            "v\n123456789012345678901234567890.123456\n",
        )
        .unwrap();
        let query_path = directory.path().join("result.csv");
        let (out, err) = run_cli(&[
            directory.path().to_str().unwrap(),
            "-q",
            "SELECT v FROM prices",
            "-f",
            "csv",
            "-o",
            query_path.to_str().unwrap(),
        ]);
        assert!(out.is_empty(), "{out}");
        assert!(err.is_empty(), "{err}");
        assert_eq!(
            std::fs::read_to_string(&query_path).unwrap(),
            "v\n123456789012345678901234567890.123456\n"
        );

        let write_path = directory.path().join("write.txt");
        let (out, err) = run_cli(&[
            directory.path().to_str().unwrap(),
            "-q",
            "CREATE TABLE prices_copy AS SELECT v FROM prices",
            "-o",
            write_path.to_str().unwrap(),
        ]);
        assert!(out.is_empty(), "{out}");
        assert!(err.is_empty(), "{err}");
        assert_eq!(
            std::fs::read_to_string(&write_path).unwrap(),
            "1 row(s) affected\n"
        );
    }

    #[test]
    fn queries_single_csv_gzip_and_parquet_files() {
        let dir = tempfile::tempdir().unwrap();
        let csv_path = dir.path().join("orders.csv");
        std::fs::write(&csv_path, "id,amount\n1,10.5\n2,20.0\n").unwrap();
        let (out, err) = run_cli(&[
            csv_path.to_str().unwrap(),
            "-q",
            "SELECT count(*) AS n FROM orders",
            "-f",
            "csv",
        ]);
        assert!(err.is_empty(), "{err}");
        assert_eq!(out, "n\n2\n");

        let gz_path = dir.path().join("archive.csv.gz");
        std::fs::write(&gz_path, gzip_bytes("k,v\na,5\n")).unwrap();
        let (out, err) = run_cli(&[
            gz_path.to_str().unwrap(),
            "-q",
            "SELECT k, v FROM archive",
            "-f",
            "csv",
        ]);
        assert!(err.is_empty(), "{err}");
        assert_eq!(out, "k,v\na,5\n");

        let parquet_dir = parquet_fixture();
        let pq_path = parquet_dir.path().join("sales.parquet");
        let (out, err) = run_cli(&[
            pq_path.to_str().unwrap(),
            "-q",
            "SELECT count(*) AS n FROM sales",
            "-f",
            "csv",
        ]);
        assert!(err.is_empty(), "{err}");
        assert_eq!(out, "n\n3\n");

        let cli = Cli::parse_from([
            "sqlson",
            pq_path.to_str().unwrap(),
            "--delimiter",
            ";",
            "-q",
            "SELECT count(*) FROM sales",
        ]);
        let mut out = Vec::new();
        let mut err = Vec::new();
        let mut input = Cursor::new(Vec::new());
        let error = run_with(cli, &mut out, &mut err, &mut input).unwrap_err();
        assert!(
            error.to_string().contains("CSV directories only"),
            "{error}"
        );
    }

    #[test]
    fn pathless_fromless_query_runs_without_opening_cwd() {
        let (out, err) = run_cli(&["-q", "SELECT 1 + 2 AS total", "-f", "csv"]);
        assert!(err.is_empty(), "{err}");
        assert_eq!(out, "total\n3\n");
    }

    #[test]
    fn queries_mixed_csv_and_parquet_directory_without_flag() {
        let dir = parquet_fixture();
        std::fs::write(
            dir.path().join("regions.csv"),
            "code,name\nnorth,North\nsouth,South\neast,East\n",
        )
        .unwrap();
        let (out, err) = run_cli(&[
            dir.path().to_str().unwrap(),
            "-q",
            "SELECT r.name, s.amount FROM sales s JOIN regions r ON s.region = r.code ORDER BY r.name",
            "-f",
            "csv",
        ]);
        assert!(err.is_empty(), "{err}");
        assert_eq!(out, "name,amount\nEast,\nNorth,10.5\nSouth,7.0\n");
    }
}
