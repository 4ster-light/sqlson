//! Result formatting for the CLI.

use std::io::{self, Write};

use serde_json::{Map, Value as JsonValue};
use sqlson::{QueryResult, Value};

/// Output formats supported by the CLI.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum OutputFormat {
    /// Aligned text table.
    Table,
    /// Comma separated values with a header row.
    Csv,
    /// Array of JSON objects.
    Json,
}

/// Writes `result` to `out`.
pub fn write_result(
    out: &mut dyn Write,
    result: &QueryResult,
    format: OutputFormat,
) -> io::Result<()> {
    match format {
        OutputFormat::Table => write_table(out, result),
        OutputFormat::Csv => write_csv(out, result),
        OutputFormat::Json => write_json(out, result),
    }
}

/// Formats a value for text and CSV output.
///
/// Floats always carry a fractional part so a float column cannot be mistaken
/// for an integer column; nulls are spelled `NULL`.
fn format_scalar(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Float64(number) if number.is_finite() && number.fract().abs() < f64::EPSILON => {
            format!("{number:.1}")
        }
        other => other.to_string(),
    }
}

fn display_cell(value: &Value) -> String {
    format_scalar(value)
}

fn write_table(out: &mut dyn Write, result: &QueryResult) -> io::Result<()> {
    let headers = result.headers();
    if headers.is_empty() {
        return Ok(());
    }
    let rows: Vec<Vec<String>> = result
        .rows()
        .map(|row| row.iter().map(display_cell).collect())
        .collect();

    let mut widths: Vec<usize> = headers
        .iter()
        .map(|header| header.chars().count())
        .collect();
    for row in &rows {
        for (index, cell) in row.iter().enumerate() {
            if let Some(width) = widths.get_mut(index) {
                *width = (*width).max(cell.chars().count());
            }
        }
    }

    write_aligned_row(out, &headers, &widths)?;
    for (index, width) in widths.iter().enumerate() {
        if index > 0 {
            out.write_all(b"-+-")?;
        }
        write!(out, "{}", "-".repeat(*width))?;
    }
    out.write_all(b"\n")?;
    for row in &rows {
        write_aligned_row(out, row, &widths)?;
    }
    Ok(())
}

fn write_aligned_row(out: &mut dyn Write, cells: &[String], widths: &[usize]) -> io::Result<()> {
    for (index, cell) in cells.iter().enumerate() {
        let width = widths.get(index).copied().unwrap_or_default();
        if index > 0 {
            out.write_all(b" | ")?;
        }
        write!(out, "{cell:<width$}")?;
    }
    out.write_all(b"\n")
}

fn write_csv(out: &mut dyn Write, result: &QueryResult) -> io::Result<()> {
    let headers = result.headers();
    write_csv_row(
        out,
        &headers
            .iter()
            .map(|header| csv_field(header))
            .collect::<Vec<_>>(),
    )?;
    for row in result.rows() {
        let cells: Vec<String> = row.iter().map(csv_cell).collect();
        write_csv_row(out, &cells)?;
    }
    Ok(())
}

fn write_csv_row(out: &mut dyn Write, cells: &[String]) -> io::Result<()> {
    for (index, cell) in cells.iter().enumerate() {
        if index > 0 {
            out.write_all(b",")?;
        }
        out.write_all(cell.as_bytes())?;
    }
    out.write_all(b"\n")
}

fn csv_cell(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        other => csv_field(&format_scalar(other)),
    }
}

fn csv_field(text: &str) -> String {
    let needs_quotes = text.contains([',', '"', '\n', '\r']);
    if needs_quotes {
        format!("\"{}\"", text.replace('"', "\"\""))
    } else {
        text.to_string()
    }
}

fn write_json(out: &mut dyn Write, result: &QueryResult) -> io::Result<()> {
    let headers = result.headers();
    let rows: Vec<JsonValue> = result
        .rows()
        .map(|row| {
            let mut object = Map::new();
            for (index, value) in row.iter().enumerate() {
                if let Some(header) = headers.get(index) {
                    object.insert(header.clone(), json_value(value));
                }
            }
            JsonValue::Object(object)
        })
        .collect();
    let text = serde_json::to_string_pretty(&JsonValue::Array(rows))
        .map_err(|error| io::Error::other(error.to_string()))?;
    writeln!(out, "{text}")
}

fn json_value(value: &Value) -> JsonValue {
    match value {
        Value::Null => JsonValue::Null,
        Value::Boolean(value) => JsonValue::Bool(*value),
        Value::Int64(value) => JsonValue::from(*value),
        Value::Float64(value) => {
            serde_json::Number::from_f64(*value).map_or(JsonValue::Null, JsonValue::Number)
        }
        Value::Decimal(value) => {
            let text = value.to_string();
            match serde_json::from_str::<JsonValue>(&text) {
                Ok(number) => number,
                Err(_) => JsonValue::String(text),
            }
        }
        Value::Utf8(value) => JsonValue::String(value.clone()),
    }
}
