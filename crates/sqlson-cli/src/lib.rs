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
    about = "Pure-Rust SQL engine over directories or files of CSV and Parquet data",
    long_about = "Runs exact-decimal SQL directly over .csv, .csv.gz and .parquet files in a directory \
                  (or a single .csv, .csv.gz or .parquet file). There is no server, no C++ runtime, \
                  and no loading step: point it at a directory to auto-discover CSV and Parquet tables \
                  together (including multi-file CSV and Parquet subdirectories), or pass a single file \
                  to query it as a read-only table named after its stem. Omit PATH for FROM-less queries \
                  (for example `sqlson -q \"SELECT 1 + 1\"`). Pass --parquet to restrict discovery to \
                  Parquet files. Scratch write statements (CREATE TABLE AS, INSERT, COPY, DROP TABLE) \
                  persist into the directory's .sqlson overlay while leaving root files untouched."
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
    let csv_only_msg = "--delimiter, --sample-rows, --type, --headerless and --null-marker apply to CSV sources only";

    let engine = if cli.parquet {
        if has_csv_flags {
            anyhow::bail!("{csv_only_msg}");
        }
        let target_path = cli.path.as_deref().unwrap_or_else(|| Path::new("."));
        Engine::open_parquet(target_path)
            .with_context(|| format!("failed to open {}", target_path.display()))?
    } else if let Some(path) = &cli.path {
        let is_parquet_file = path.is_file() && sqlson::parquet_table_name(path).is_some();
        if is_parquet_file && has_csv_flags {
            anyhow::bail!("{csv_only_msg}");
        }
        Engine::open_with(path, build_options(&cli)?)
            .with_context(|| format!("failed to open {}", path.display()))?
    } else {
        let use_empty = if !has_csv_flags {
            if let Some(sql) = cli.query.as_deref() {
                let empty = Engine::open_empty();
                match empty.plan_statement(sql) {
                    Ok(PlannedStatement::Query(_) | PlannedStatement::CopyTo { .. }) => true,
                    Err(error @ sqlson::Error::Syntax { .. }) => return Err(error.into()),
                    _ => false,
                }
            } else {
                false
            }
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
            [byte] => options.delimiter = sqlson::validate_csv_delimiter(*byte)?,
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
mod tests;
