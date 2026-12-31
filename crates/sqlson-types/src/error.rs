//! The error type shared by every sqlson crate.

use std::fmt;
use std::path::PathBuf;

/// A position in the original query text, used for syntax errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Location {
    /// One-based line number.
    pub line: usize,
    /// One-based column number, counted in characters.
    pub column: usize,
}

impl Location {
    /// Creates a location from one-based line and column numbers.
    #[must_use]
    pub const fn new(line: usize, column: usize) -> Self {
        Self { line, column }
    }
}

impl fmt::Display for Location {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "line {}, column {}", self.line, self.column)
    }
}

/// The error type shared by every sqlson crate.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A filesystem operation failed.
    #[error("failed to access {}: {source}", path.display())]
    Io {
        /// Path that could not be accessed.
        path: PathBuf,
        /// Underlying operating system error.
        #[source]
        source: std::io::Error,
    },

    /// The query text could not be tokenized or parsed.
    #[error("syntax error at {location}: {message}")]
    Syntax {
        /// Human readable description of the problem.
        message: String,
        /// Where the offending token starts.
        location: Location,
    },

    /// The query is valid SQL but does not make sense against the catalog.
    #[error("semantic error: {0}")]
    Semantic(String),

    /// The query uses a feature outside the v1 surface.
    #[error("unsupported: {0}")]
    Unsupported(String),

    /// A CSV file is malformed or does not match its inferred schema.
    #[error("{}", format_csv_error(path, *line, *column, message))]
    Csv {
        /// File being read.
        path: PathBuf,
        /// One-based line number of the offending record.
        line: usize,
        /// One-based column (field) number within the record, when known.
        column: Option<usize>,
        /// Human readable description of the problem.
        message: String,
    },

    /// A Parquet file is malformed, uses an unsupported type or could not be
    /// decoded.
    #[error("{}: {message}", path.display())]
    Parquet {
        /// File being read.
        path: PathBuf,
        /// Human readable description of the problem.
        message: String,
    },

    /// A value could not be converted to the requested type.
    #[error("type error: {0}")]
    Type(String),

    /// A configured query execution budget (timeout, row cap, or memory cap)
    /// was exceeded.
    #[error("resource limit exceeded: {0}")]
    ResourceLimit(String),

    /// An invariant of the engine itself was violated.
    #[error("internal error: {0}")]
    Internal(String),
}

fn format_csv_error(
    path: &std::path::Path,
    line: usize,
    column: Option<usize>,
    msg: &str,
) -> String {
    match column {
        Some(col) => format!("{}:{line}:{col}: {msg}", path.display()),
        None => format!("{}:{line}: {msg}", path.display()),
    }
}

impl Error {
    /// Wraps an [`std::io::Error`] with the path that produced it.
    pub fn io(path: impl Into<PathBuf>, source: std::io::Error) -> Self {
        Self::Io {
            path: path.into(),
            source,
        }
    }

    /// Builds a syntax error at `location`.
    pub fn syntax(message: impl Into<String>, location: Location) -> Self {
        Self::Syntax {
            message: message.into(),
            location,
        }
    }

    /// Builds a semantic error.
    pub fn semantic(message: impl Into<String>) -> Self {
        Self::Semantic(message.into())
    }

    /// Builds an unsupported-feature error.
    pub fn unsupported(message: impl Into<String>) -> Self {
        Self::Unsupported(message.into())
    }

    /// Builds a type error.
    pub fn type_error(message: impl Into<String>) -> Self {
        Self::Type(message.into())
    }

    /// Builds a resource-limit error for execution budgets.
    pub fn resource_limit(message: impl Into<String>) -> Self {
        Self::ResourceLimit(message.into())
    }

    /// Builds a CSV error for `path` at `line` without a column coordinate.
    pub fn csv(path: impl Into<PathBuf>, line: usize, message: impl Into<String>) -> Self {
        Self::Csv {
            path: path.into(),
            line,
            column: None,
            message: message.into(),
        }
    }

    /// Builds a CSV error for `path` at one-based `line` and `column`.
    pub fn csv_at(
        path: impl Into<PathBuf>,
        line: usize,
        column: usize,
        message: impl Into<String>,
    ) -> Self {
        Self::Csv {
            path: path.into(),
            line,
            column: Some(column),
            message: message.into(),
        }
    }

    /// Builds a Parquet error for `path`.
    pub fn parquet(path: impl Into<PathBuf>, message: impl Into<String>) -> Self {
        Self::Parquet {
            path: path.into(),
            message: message.into(),
        }
    }
}

/// Convenience alias used across the workspace.
pub type Result<T, E = Error> = std::result::Result<T, E>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_csv_errors_with_and_without_column() {
        let with_col = Error::csv_at("sales.csv", 12, 3, "bad int");
        assert_eq!(with_col.to_string(), "sales.csv:12:3: bad int");

        let without_col = Error::csv("sales.csv", 1, "file is empty");
        assert_eq!(without_col.to_string(), "sales.csv:1: file is empty");
    }

    #[test]
    fn formats_resource_limit_error() {
        let error = Error::resource_limit("query exceeded timeout of 50ms");
        assert_eq!(
            error.to_string(),
            "resource limit exceeded: query exceeded timeout of 50ms"
        );
    }
}
