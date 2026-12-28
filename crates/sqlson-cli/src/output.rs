//! Result formatting for the CLI.

use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};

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

impl OutputFormat {
    /// Canonical lowercase name used by `.mode` and `--format`.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Table => "table",
            Self::Csv => "csv",
            Self::Json => "json",
        }
    }

    /// Parses a format name, ignoring ASCII case.
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "table" => Some(Self::Table),
            "csv" => Some(Self::Csv),
            "json" => Some(Self::Json),
            _ => None,
        }
    }
}

/// Destination for query results in the REPL and one-shot mode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum OutputTarget {
    /// The process standard output stream.
    Stdout,
    /// A file, truncated on the first write and appended to afterwards.
    File { path: PathBuf, append: bool },
}

impl OutputTarget {
    /// Creates a target that writes to standard output.
    pub(crate) fn stdout() -> Self {
        Self::Stdout
    }

    /// Creates a target that writes to `path`, replacing any existing file.
    pub(crate) fn file(path: impl Into<PathBuf>) -> Self {
        Self::File {
            path: path.into(),
            append: false,
        }
    }

    /// Human-readable description used by `.output`.
    pub(crate) fn description(&self) -> String {
        match self {
            Self::Stdout => "stdout".to_string(),
            Self::File { path, .. } => path.display().to_string(),
        }
    }

    /// Writes a query result to the target.
    pub(crate) fn write_result(
        &mut self,
        out: &mut dyn Write,
        result: &QueryResult,
        format: OutputFormat,
    ) -> io::Result<()> {
        match self {
            Self::Stdout => write_result(out, result, format),
            Self::File { path, append } => {
                let mut writer = open_file(path, *append)?;
                write_result(&mut writer, result, format)?;
                writer.flush()?;
                *append = true;
                Ok(())
            }
        }
    }

    /// Writes a line of text to the target.
    pub(crate) fn write_text(&mut self, out: &mut dyn Write, text: &str) -> io::Result<()> {
        match self {
            Self::Stdout => writeln!(out, "{text}"),
            Self::File { path, append } => {
                let mut writer = open_file(path, *append)?;
                writeln!(writer, "{text}")?;
                writer.flush()?;
                *append = true;
                Ok(())
            }
        }
    }
}

fn open_file(path: &Path, append: bool) -> io::Result<BufWriter<File>> {
    let file = if append {
        OpenOptions::new().create(true).append(true).open(path)?
    } else {
        File::create(path)?
    };
    Ok(BufWriter::new(file))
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
        Value::Float64(number)
            if number.is_finite() && number.fract() == 0.0 && number.abs() < 1e15 =>
        {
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
        Value::Date(value) => JsonValue::String(value.to_string()),
        Value::Timestamp(value) => JsonValue::String(value.to_string()),
        Value::Utf8(value) => JsonValue::String(value.clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_scalar_preserves_tiny_and_large_floats() {
        assert_eq!(format_scalar(&Value::Float64(7.0)), "7.0");
        assert_eq!(format_scalar(&Value::Float64(1e-16)), "0.0000000000000001");
        assert_eq!(
            format_scalar(&Value::Float64(1e20)),
            "100000000000000000000"
        );
        assert_eq!(format_scalar(&Value::Null), "NULL");
    }
}
