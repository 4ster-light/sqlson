//! Interactive shell over the engine.

use std::io::{BufRead, Write};

use anyhow::Result;
use sqlson::{Engine, ExecutionResult};

use crate::output::{self, OutputFormat};

enum Command {
    Handled,
    Exit,
    Unhandled,
}

pub(crate) fn run(
    engine: &Engine,
    format: OutputFormat,
    out: &mut dyn Write,
    err: &mut dyn Write,
    input: &mut dyn BufRead,
    interactive: bool,
) -> Result<()> {
    if interactive {
        writeln!(
            out,
            "sqlson {} - .help for commands, .quit to exit",
            env!("CARGO_PKG_VERSION")
        )?;
    }

    let mut buffer = String::new();
    let mut line = String::new();
    loop {
        if interactive {
            let prompt = if buffer.trim().is_empty() {
                "sqlson> "
            } else {
                "    ...> "
            };
            write!(out, "{prompt}")?;
            out.flush()?;
        }

        line.clear();
        if input.read_line(&mut line)? == 0 {
            if !buffer.trim().is_empty() {
                execute(engine, buffer.trim(), format, out, err)?;
            }
            break;
        }

        if buffer.trim().is_empty() && !line.trim().is_empty() {
            match handle_command(engine, line.trim(), out, err)? {
                Command::Handled => continue,
                Command::Exit => break,
                Command::Unhandled => {}
            }
        }

        buffer.push_str(&line);
        if buffer.trim_end().ends_with(';') {
            execute(engine, buffer.trim(), format, out, err)?;
            buffer.clear();
        }
    }
    Ok(())
}

fn handle_command(
    engine: &Engine,
    command: &str,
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
            Err(error) => writeln!(err, "error: {error}")?,
        }
        return Ok(Command::Handled);
    }
    if let Some(argument) = command.strip_prefix(".schema") {
        show_schema(engine, argument.trim(), out, err)?;
        return Ok(Command::Handled);
    }
    if let Some(sql) = command.strip_prefix(".explain") {
        match engine.explain(sql.trim()) {
            Ok(plan) => writeln!(out, "{plan}")?,
            Err(error) => writeln!(err, "error: {error}")?,
        }
        return Ok(Command::Handled);
    }
    Ok(Command::Unhandled)
}

fn show_schema(
    engine: &Engine,
    table: &str,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<()> {
    if !table.is_empty() {
        match engine.table_schema(table) {
            Ok(schema) => writeln!(out, "{schema}")?,
            Err(error) => writeln!(err, "error: {error}")?,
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
                    Err(error) => writeln!(err, "error: {error}")?,
                }
            }
        }
        Err(error) => writeln!(err, "error: {error}")?,
    }
    Ok(())
}

fn execute(
    engine: &Engine,
    sql: &str,
    format: OutputFormat,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<()> {
    match engine.execute(sql) {
        Ok(ExecutionResult::Query(result)) => output::write_result(out, &result, format)?,
        Ok(ExecutionResult::Write { rows_affected }) => {
            writeln!(out, "{rows_affected} row(s) affected")?
        }
        Err(error) => writeln!(err, "error: {error}")?,
    }
    Ok(())
}

fn write_help(out: &mut dyn Write) -> Result<()> {
    writeln!(
        out,
        "Commands:\n  \
         .tables              list tables in the directory\n  \
         .schema [table]      show one or all schemas\n  \
         .explain SQL         print the physical plan\n  \
         .quit                leave the shell\n\
         \n\
         SQL: SELECT [DISTINCT] ... FROM ... [INNER|LEFT|RIGHT|FULL JOIN ... ON ...]\n\
         \x20    [WHERE ...] [GROUP BY ...] [HAVING ...] [ORDER BY ...] [LIMIT n]\n\
         \x20    CREATE TABLE [IF NOT EXISTS] t AS SELECT ... | (columns...)\n\
         \x20    INSERT INTO t [(columns)] VALUES (...), ... | SELECT ...\n\
         \x20    COPY t [(columns)] FROM|TO 'path' [WITH (FORMAT CSV, DELIMITER ',', HEADER true)]\n\
         \x20    DROP TABLE [IF EXISTS] t"
    )?;
    Ok(())
}
