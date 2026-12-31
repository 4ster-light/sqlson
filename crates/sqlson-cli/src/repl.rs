//! Interactive shell over the engine.

use std::io::{self, BufRead, Write};

use anyhow::Result;
use sqlson::{Engine, ExecutionResult, StreamExecutionResult};

use crate::history::History;
use crate::output::{ErrorFormat, OutputFormat, OutputTarget, write_error, write_sqlson_error};
use crate::terminal::{self, ReadOutcome};

enum Command {
    Handled,
    Exit,
    Unhandled,
}

/// Initial state for one REPL session.
pub(crate) struct ReplOptions {
    pub(crate) format: OutputFormat,
    pub(crate) error_format: ErrorFormat,
    pub(crate) output: OutputTarget,
    pub(crate) history: History,
    pub(crate) interactive: bool,
    pub(crate) terminal: bool,
}

pub(crate) fn run(
    engine: &Engine,
    options: ReplOptions,
    out: &mut dyn Write,
    err: &mut dyn Write,
    input: &mut dyn BufRead,
) -> Result<()> {
    let ReplOptions {
        mut format,
        error_format,
        output: mut output_target,
        mut history,
        interactive,
        terminal,
    } = options;
    if interactive {
        writeln!(
            out,
            "sqlson {} - .help for commands, .quit to exit",
            env!("CARGO_PKG_VERSION")
        )?;
    }

    let mut tables = engine.table_names().unwrap_or_default();
    let mut history_warned = false;
    let mut buffer = String::new();
    loop {
        let prompt = if buffer.trim().is_empty() {
            "sqlson> "
        } else {
            "    ...> "
        };
        let outcome = if terminal {
            #[cfg(unix)]
            {
                terminal::read_line(input, prompt, out, &history, &tables)?
            }
            #[cfg(not(unix))]
            {
                let _ = terminal;
                read_buffered(input, prompt, out, interactive)?
            }
        } else {
            read_buffered(input, prompt, out, interactive)?
        };

        match outcome {
            ReadOutcome::Eof => {
                if !buffer.trim().is_empty() {
                    let sql = buffer.trim().to_string();
                    execute(
                        engine,
                        &sql,
                        format,
                        error_format,
                        &mut output_target,
                        out,
                        err,
                    )?;
                    record_history(&mut history, &sql, &mut history_warned, err);
                }
                break;
            }
            ReadOutcome::Interrupted => {
                buffer.clear();
                continue;
            }
            ReadOutcome::Line(line) => {
                if buffer.trim().is_empty() && !line.trim().is_empty() {
                    match handle_command(
                        engine,
                        line.trim(),
                        &mut format,
                        error_format,
                        &mut output_target,
                        out,
                        err,
                    )? {
                        Command::Handled => {
                            record_history(&mut history, line.trim(), &mut history_warned, err);
                            continue;
                        }
                        Command::Exit => break,
                        Command::Unhandled => {}
                    }
                }

                buffer.push_str(&line);
                if has_statement_terminator(&buffer) {
                    let sql = buffer.trim().to_string();
                    execute(
                        engine,
                        &sql,
                        format,
                        error_format,
                        &mut output_target,
                        out,
                        err,
                    )?;
                    tables = engine.table_names().unwrap_or_default();
                    record_history(&mut history, &sql, &mut history_warned, err);
                    buffer.clear();
                }
            }
        }
    }
    Ok(())
}

fn read_buffered(
    input: &mut dyn BufRead,
    prompt: &str,
    out: &mut dyn Write,
    interactive: bool,
) -> io::Result<ReadOutcome> {
    if interactive {
        write!(out, "{prompt}")?;
        out.flush()?;
    }
    let mut line = String::new();
    if input.read_line(&mut line)? == 0 {
        Ok(ReadOutcome::Eof)
    } else {
        Ok(ReadOutcome::Line(line))
    }
}

fn record_history(history: &mut History, entry: &str, warned: &mut bool, err: &mut dyn Write) {
    if let Err(error) = history.record(entry) {
        if !*warned {
            *warned = true;
            let _ = writeln!(err, "warning: could not update history: {error}");
        }
    }
}

fn handle_command(
    engine: &Engine,
    command: &str,
    format: &mut OutputFormat,
    error_format: ErrorFormat,
    output_target: &mut OutputTarget,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<Command> {
    if matches!(command, ".quit" | ".exit" | "\\q" | "exit" | "quit") {
        return Ok(Command::Exit);
    }
    if command == ".help" {
        write_help(out)?;
        return Ok(Command::Handled);
    }
    if command == ".tables" {
        match engine.table_names() {
            Ok(names) => {
                for name in names {
                    writeln!(out, "{name}")?;
                }
            }
            Err(error) => write_sqlson_error(err, &error, error_format)?,
        }
        return Ok(Command::Handled);
    }
    if let Some(argument) = command_argument(command, ".schema") {
        show_schema(engine, argument, error_format, out, err)?;
        return Ok(Command::Handled);
    }
    if let Some(sql) = command_argument(command, ".explain") {
        match engine.explain(sql) {
            Ok(plan) => writeln!(out, "{plan}")?,
            Err(error) => write_sqlson_error(err, &error, error_format)?,
        }
        return Ok(Command::Handled);
    }
    if let Some(argument) = command_argument(command, ".mode") {
        handle_mode(argument, format, error_format, out, err)?;
        return Ok(Command::Handled);
    }
    if let Some(argument) = command_argument(command, ".output") {
        handle_output(argument, output_target, out)?;
        return Ok(Command::Handled);
    }
    Ok(Command::Unhandled)
}

fn command_argument<'a>(command: &'a str, name: &str) -> Option<&'a str> {
    if command == name {
        return Some("");
    }
    let rest = command.strip_prefix(name)?;
    if rest.chars().next().is_some_and(char::is_whitespace) {
        Some(rest.trim())
    } else {
        None
    }
}

fn handle_mode(
    argument: &str,
    format: &mut OutputFormat,
    error_format: ErrorFormat,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<()> {
    if argument.is_empty() {
        writeln!(out, "{}", format.name())?;
        return Ok(());
    }
    match OutputFormat::parse(argument) {
        Some(new_format) => *format = new_format,
        None => {
            let error =
                anyhow::anyhow!("unknown mode '{argument}' (expected table, csv, json or jsonl)");
            write_error(err, &error, error_format)?;
        }
    }
    Ok(())
}

fn handle_output(
    argument: &str,
    output_target: &mut OutputTarget,
    out: &mut dyn Write,
) -> Result<()> {
    if argument.is_empty() {
        writeln!(out, "{}", output_target.description())?;
        return Ok(());
    }
    if argument == "-" || argument.eq_ignore_ascii_case("stdout") {
        *output_target = OutputTarget::stdout();
        return Ok(());
    }
    *output_target = OutputTarget::file(argument);
    Ok(())
}

fn show_schema(
    engine: &Engine,
    table: &str,
    error_format: ErrorFormat,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<()> {
    if !table.is_empty() {
        match engine.table_schema(table) {
            Ok(schema) => writeln!(out, "{schema}")?,
            Err(error) => write_sqlson_error(err, &error, error_format)?,
        }
        return Ok(());
    }
    match engine.table_names() {
        Ok(names) => {
            for name in names {
                match engine.table_schema(&name) {
                    Ok(schema) => {
                        writeln!(out, "{name}:")?;
                        for line in schema.to_string().lines() {
                            writeln!(out, "  {line}")?;
                        }
                    }
                    Err(error) => write_sqlson_error(err, &error, error_format)?,
                }
            }
        }
        Err(error) => write_sqlson_error(err, &error, error_format)?,
    }
    Ok(())
}

fn execute(
    engine: &Engine,
    sql: &str,
    format: OutputFormat,
    error_format: ErrorFormat,
    output_target: &mut OutputTarget,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<()> {
    if format == OutputFormat::Jsonl {
        match engine.execute_stream(sql) {
            Ok(StreamExecutionResult::Query { schema, mut stream }) => {
                if let Err(error) =
                    output_target.write_jsonl_stream(out, schema.as_ref(), stream.as_mut())
                {
                    write_error(
                        err,
                        &error.into_anyhow("failed to write output"),
                        error_format,
                    )?;
                }
            }
            Ok(StreamExecutionResult::Write { rows_affected }) => {
                if let Err(error) =
                    output_target.write_text(out, &format!("{rows_affected} row(s) affected"))
                {
                    write_error(err, &anyhow::Error::new(error), error_format)?;
                }
            }
            Err(error) => write_sqlson_error(err, &error, error_format)?,
        }
        return Ok(());
    }
    match engine.execute(sql) {
        Ok(ExecutionResult::Query(result)) => {
            if let Err(error) = output_target.write_result(out, &result, format) {
                write_error(err, &anyhow::Error::new(error), error_format)?;
            }
        }
        Ok(ExecutionResult::Write { rows_affected }) => {
            if let Err(error) =
                output_target.write_text(out, &format!("{rows_affected} row(s) affected"))
            {
                write_error(err, &anyhow::Error::new(error), error_format)?;
            }
        }
        Err(error) => write_sqlson_error(err, &error, error_format)?,
    }
    Ok(())
}

fn write_help(out: &mut dyn Write) -> Result<()> {
    writeln!(
        out,
        "Commands:\n  \
         .tables                      list tables in the directory\n  \
         .schema [table]              show one or all schemas\n  \
         .explain SQL                 print the physical plan\n  \
         .mode [table|csv|json|jsonl] show or set the result format\n  \
         .output [FILE|stdout]        show, redirect or reset query output\n  \
         .quit                        leave the shell\n\
         \n\
         Interactive editing: Up/Down recall history, Tab completes SQL keywords,\n\
         table names and dot commands, Ctrl-C cancels the current line.\n\
         \n\
         SQL: [WITH cte AS (...)] SELECT [DISTINCT] ... [FROM ...] [JOIN ... ON ...]\n\
         \x20    [WHERE ...] [GROUP BY ...] [HAVING ...] [UNION|INTERSECT|EXCEPT ...]\n\
         \x20    [ORDER BY ...] [LIMIT n] [OFFSET n]\n\
         \x20    CREATE TABLE [IF NOT EXISTS] t AS SELECT ... | (columns...)\n\
         \x20    INSERT INTO t [(columns)] VALUES (...), ... | SELECT ...\n\
         \x20    COPY t [(columns)] FROM|TO 'path' [WITH (FORMAT CSV|PARQUET, DELIMITER ',', HEADER true)]\n\
         \x20    DROP TABLE [IF EXISTS] t"
    )?;
    Ok(())
}

/// True when `sql` ends with a top-level `;` outside quotes and comments.
fn has_statement_terminator(sql: &str) -> bool {
    let mut chars = sql.chars().peekable();
    let mut in_single = false;
    let mut in_double = false;
    let mut in_line_comment = false;
    let mut last_non_ws: Option<char> = None;

    while let Some(ch) = chars.next() {
        if in_line_comment {
            if ch == '\n' {
                in_line_comment = false;
            }
            continue;
        }
        if in_single {
            if ch == '\'' {
                if chars.peek() == Some(&'\'') {
                    chars.next();
                } else {
                    in_single = false;
                }
            }
            last_non_ws = Some(ch);
            continue;
        }
        if in_double {
            if ch == '"' {
                if chars.peek() == Some(&'"') {
                    chars.next();
                } else {
                    in_double = false;
                }
            }
            last_non_ws = Some(ch);
            continue;
        }
        if ch == '-' && chars.peek() == Some(&'-') {
            chars.next();
            in_line_comment = true;
            continue;
        }
        if ch == '\'' {
            in_single = true;
            last_non_ws = Some(ch);
        } else if ch == '"' {
            in_double = true;
            last_non_ws = Some(ch);
        } else if !ch.is_whitespace() {
            last_non_ws = Some(ch);
        }
    }
    !in_single && !in_double && last_non_ws == Some(';')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statement_terminator_ignores_quotes_and_comments() {
        assert!(has_statement_terminator("SELECT 1;"));
        assert!(has_statement_terminator("SELECT 1; -- trailing comment\n"));
        assert!(!has_statement_terminator("SELECT ';'"));
        assert!(!has_statement_terminator("SELECT 1 -- comment;"));
        assert!(has_statement_terminator("SELECT ';' AS s;"));
    }
}
