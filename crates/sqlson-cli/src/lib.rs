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
use std::time::Duration;

use anyhow::Context as _;
use sqlson::{
    CopyPolicy, CsvOptions, Engine, ExecutionConfig, ExecutionResult, PlannedStatement,
    StreamExecutionResult,
};

use crate::history::History;
pub use crate::output::{ErrorFormat, OutputFormat};
use crate::output::{OutputTarget, write_error};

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

    /// Expose virtual `_file` and `_line` lineage columns on CSV tables.
    #[arg(long)]
    pub lineage: bool,

    /// Open in read-only mode (reject catalog writes and avoid modifying .sqlson).
    #[arg(long)]
    pub read_only: bool,

    /// Disable SQL COPY FROM and COPY TO statements.
    #[arg(long, conflicts_with = "copy_dir")]
    pub no_copy: bool,

    /// Restrict SQL COPY paths to files inside DIR.
    #[arg(long, value_name = "DIR", conflicts_with = "no_copy")]
    pub copy_dir: Option<PathBuf>,

    /// Limit wall-clock execution time per query (for example 500ms, 5s, 2m).
    #[arg(long, value_name = "DURATION")]
    pub timeout: Option<String>,

    /// Maximum number of output rows a query may emit.
    #[arg(long, value_name = "ROWS")]
    pub max_rows: Option<usize>,

    /// Operator and materialization memory cap (for example 64MiB, 100MB, 1048576).
    #[arg(long, value_name = "SIZE")]
    pub max_memory: Option<String>,

    /// Format used when reporting errors.
    #[arg(long, value_enum, default_value = "text")]
    pub error_format: ErrorFormat,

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
    let error_format = cli.error_format;
    let result = run_session(cli, out, err, input, interactive, history_path);
    if let Err(error) = &result {
        if error_format == ErrorFormat::Json {
            let _ = write_error(err, error, error_format);
        }
    }
    result
}

fn run_session(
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
        || !cli.null_markers.is_empty()
        || cli.lineage;
    let csv_only_msg = "--delimiter, --sample-rows, --type, --headerless, --null-marker and --lineage apply to CSV sources only";

    let copy_policy = build_copy_policy(&cli);
    let execution_config = build_execution_config(&cli)?;

    let mut engine = if cli.parquet {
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
        let options = build_options(&cli)?;
        let opened = if cli.read_only {
            Engine::open_read_only_with(path, options)
        } else {
            Engine::open_with(path, options)
        };
        opened.with_context(|| format!("failed to open {}", path.display()))?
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
            let options = build_options(&cli)?;
            let opened = if cli.read_only {
                Engine::open_read_only_with(dot, options)
            } else {
                Engine::open_with(dot, options)
            };
            opened.with_context(|| format!("failed to open {}", dot.display()))?
        }
    };

    if cli.read_only {
        engine = engine.read_only();
    }
    engine = engine
        .with_copy_policy(copy_policy)
        .with_execution_config(execution_config);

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
        } else if cli.format == OutputFormat::Jsonl {
            match engine.execute_stream(query)? {
                StreamExecutionResult::Query { schema, mut stream } => {
                    target
                        .write_jsonl_stream(out, schema.as_ref(), stream.as_mut())
                        .map_err(|error| error.into_anyhow(&write_context))?;
                }
                StreamExecutionResult::Write { rows_affected } => {
                    target
                        .write_text(out, &format!("{rows_affected} row(s) affected"))
                        .with_context(|| write_context.clone())?;
                }
            }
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
            error_format: cli.error_format,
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

fn build_copy_policy(cli: &Cli) -> CopyPolicy {
    if cli.no_copy {
        CopyPolicy::Disabled
    } else if let Some(dir) = &cli.copy_dir {
        CopyPolicy::ConfinedTo(dir.clone())
    } else {
        CopyPolicy::AllowAll
    }
}

fn build_execution_config(cli: &Cli) -> anyhow::Result<ExecutionConfig> {
    let mut config = ExecutionConfig::default();
    if let Some(timeout) = &cli.timeout {
        config = config.with_timeout(parse_duration(timeout)?);
    }
    if let Some(max_rows) = cli.max_rows {
        config = config.with_max_output_rows(max_rows);
    }
    if let Some(max_memory) = &cli.max_memory {
        config = config.with_max_memory_bytes(parse_byte_size(max_memory)?);
    }
    Ok(config)
}

fn parse_duration(input: &str) -> anyhow::Result<Duration> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        anyhow::bail!("--timeout must not be empty");
    }
    let split = trimmed
        .find(|ch: char| !(ch.is_ascii_digit() || ch == '.'))
        .unwrap_or(trimmed.len());
    let (number_text, suffix) = trimmed.split_at(split);
    if number_text.is_empty() {
        anyhow::bail!("invalid --timeout '{input}'; expected e.g. 500ms, 5s or 2m");
    }
    let value: f64 = number_text
        .parse()
        .with_context(|| format!("invalid --timeout '{input}'"))?;
    if !value.is_finite() || value <= 0.0 {
        anyhow::bail!("--timeout must be greater than zero");
    }
    let multiplier = match suffix.trim().to_ascii_lowercase().as_str() {
        "ms" => 0.001,
        "s" => 1.0,
        "m" => 60.0,
        _ => anyhow::bail!("invalid --timeout unit in '{input}'; expected ms, s or m"),
    };
    let seconds = value * multiplier;
    if !seconds.is_finite() || seconds <= 0.0 {
        anyhow::bail!("invalid --timeout '{input}'");
    }
    Duration::try_from_secs_f64(seconds)
        .with_context(|| format!("--timeout '{input}' is out of range"))
}

fn parse_byte_size(input: &str) -> anyhow::Result<usize> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        anyhow::bail!("--max-memory must not be empty");
    }
    let split = trimmed
        .find(|ch: char| !ch.is_ascii_digit())
        .unwrap_or(trimmed.len());
    let (number_text, suffix) = trimmed.split_at(split);
    if number_text.is_empty() {
        anyhow::bail!("invalid --max-memory '{input}'; expected e.g. 64MiB, 100MB or 1048576");
    }
    let count: u64 = number_text
        .parse()
        .with_context(|| format!("invalid --max-memory '{input}'"))?;
    if count == 0 {
        anyhow::bail!("--max-memory must be greater than zero");
    }
    let unit: u64 = match suffix.trim().to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kib" => 1024,
        "kb" => 1000,
        "m" | "mib" => 1024 * 1024,
        "mb" => 1000 * 1000,
        "g" | "gib" => 1024 * 1024 * 1024,
        "gb" => 1000 * 1000 * 1000,
        _ => {
            anyhow::bail!(
                "invalid --max-memory unit in '{input}'; expected B, KB, KiB, MB, MiB, GB or GiB"
            )
        }
    };
    let bytes = count
        .checked_mul(unit)
        .ok_or_else(|| anyhow::anyhow!("--max-memory '{input}' overflows"))?;
    usize::try_from(bytes)
        .map_err(|_| anyhow::anyhow!("--max-memory '{input}' exceeds platform address space"))
}

fn build_options(cli: &Cli) -> anyhow::Result<CsvOptions> {
    let mut options = CsvOptions::default()
        .with_header(!cli.headerless)
        .with_lineage_columns(cli.lineage);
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
