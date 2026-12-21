//! mmap-backed CSV storage for sqlson.
//!
//! A directory of `.csv` files is exposed as a [`Catalog`]: the file stem is
//! the table name, the first record is the header, and column types are
//! inferred from a sample of rows. Types can be overridden per column with
//! [`CsvOptions`]. Scans decode only the projected columns.
//!
//! Files are mapped read-only by default when the catalog opens and each
//! mapping is retained for the lifetime of the table (and cloned into active
//! scan streams), so a scan never uses a mapping it did not keep alive. If a
//! mapping cannot be created, the file bytes are read into memory instead and
//! served through the same scan interface; [`ReadMode::Buffered`] forces this
//! buffered path. The single `unsafe` boundary is `table::MappedFile`, and the
//! `unsafe` block is isolated in `MappedFile::open`. As with any
//! memory-mapped reader, callers must not modify or truncate backing files
//! while an engine is open when they may be mapped.

#![deny(missing_docs)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

mod csv;
mod infer;
mod table;

pub use table::{CsvBatchStream, Table};

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use sqlson_types::{BatchStream, Catalog, DataType, Error, Result, Schema};

/// Per-column type overrides, keyed by `table.column`.
#[derive(Debug, Clone, Default)]
pub struct TypeOverrides {
    entries: Vec<Override>,
}

#[derive(Debug, Clone)]
struct Override {
    table: String,
    column: String,
    data_type: DataType,
}

impl TypeOverrides {
    /// Creates an empty set of overrides.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Overrides the type of `table.column`.
    pub fn insert(
        &mut self,
        table: impl Into<String>,
        column: impl Into<String>,
        data_type: DataType,
    ) {
        self.entries.push(Override {
            table: table.into(),
            column: column.into(),
            data_type,
        });
    }

    /// Adds an override from a `table.column=type` specification.
    ///
    /// ```
    /// use sqlson_storage::TypeOverrides;
    /// use sqlson_types::DataType;
    ///
    /// let mut overrides = TypeOverrides::new();
    /// overrides.insert_spec("sales.amount=float").unwrap();
    /// assert_eq!(overrides.iter().next().map(|entry| entry.2), Some(DataType::Float64));
    /// ```
    pub fn insert_spec(&mut self, spec: &str) -> Result<()> {
        let (target, type_name) = spec.split_once('=').ok_or_else(|| {
            Error::semantic(format!(
                "invalid type override '{spec}'; expected table.column=type"
            ))
        })?;
        let (table, column) = target.rsplit_once('.').ok_or_else(|| {
            Error::semantic(format!(
                "invalid type override '{spec}'; expected table.column=type"
            ))
        })?;
        let data_type = DataType::parse(type_name).ok_or_else(|| {
            Error::semantic(format!(
                "unknown type '{}'; expected one of: null, boolean, int64, decimal, float64, utf8",
                type_name.trim()
            ))
        })?;
        self.insert(table.trim(), column.trim(), data_type);
        Ok(())
    }

    /// Iterates over `(table, column, type)` triples.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str, DataType)> {
        self.entries
            .iter()
            .map(|entry| (entry.table.as_str(), entry.column.as_str(), entry.data_type))
    }

    /// True when no overrides are configured.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn for_table(&self, table: &str) -> impl Iterator<Item = (&str, DataType)> {
        self.entries
            .iter()
            .filter(move |entry| entry.table == table)
            .map(|entry| (entry.column.as_str(), entry.data_type))
    }
}

/// How CSV files are accessed by the storage layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReadMode {
    /// Memory-map each file when possible, falling back to reading its bytes
    /// into memory when mapping fails.
    #[default]
    Auto,
    /// Read each file fully into memory without attempting a mapping.
    Buffered,
}

/// CSV parsing and inference options.
#[derive(Debug, Clone)]
pub struct CsvOptions {
    /// Field delimiter, `,` by default.
    pub delimiter: u8,
    /// Number of leading data records sampled when inferring column types
    /// (1000 by default). Only these rows influence inference; values in
    /// later rows that do not fit the inferred type cause a scan error. Use
    /// [`TypeOverrides`] when a column needs a wider type.
    pub sample_rows: usize,
    /// Explicit column types, applied after inference.
    pub overrides: TypeOverrides,
    /// How files are read. Memory mapping is attempted by default with a
    /// buffered fallback; [`ReadMode::Buffered`] forces in-memory reads.
    pub read_mode: ReadMode,
}

impl Default for CsvOptions {
    fn default() -> Self {
        Self {
            delimiter: b',',
            sample_rows: 1000,
            overrides: TypeOverrides::new(),
            read_mode: ReadMode::Auto,
        }
    }
}

impl CsvOptions {
    /// Default options.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the field delimiter.
    #[must_use]
    pub fn with_delimiter(mut self, delimiter: u8) -> Self {
        self.delimiter = delimiter;
        self
    }

    /// Sets how many rows are sampled during type inference.
    #[must_use]
    pub fn with_sample_rows(mut self, rows: usize) -> Self {
        self.sample_rows = rows.max(1);
        self
    }

    /// Sets how files are read. [`ReadMode::Buffered`] forces buffered reads
    /// and is useful for tests or environments where mapping is unavailable.
    #[must_use]
    pub fn with_read_mode(mut self, read_mode: ReadMode) -> Self {
        self.read_mode = read_mode;
        self
    }
}

/// A directory of CSV files exposed as read-only tables.
#[derive(Debug, Clone)]
pub struct CsvCatalog {
    root: PathBuf,
    tables: BTreeMap<String, Arc<Table>>,
}

impl CsvCatalog {
    /// Opens every `.csv` file directly inside `root`.
    ///
    /// Subdirectories are ignored in v1; the catalog is flat.
    pub fn open(root: impl Into<PathBuf>, options: CsvOptions) -> Result<Self> {
        let root = root.into();
        let metadata = std::fs::metadata(&root).map_err(|error| Error::io(&root, error))?;
        if !metadata.is_dir() {
            return Err(Error::semantic(format!(
                "'{}' is not a directory",
                root.display()
            )));
        }

        let mut tables = BTreeMap::new();
        let entries = std::fs::read_dir(&root).map_err(|error| Error::io(&root, error))?;
        for entry in entries {
            let entry = entry.map_err(|error| Error::io(&root, error))?;
            let path = entry.path();
            let is_csv = path
                .extension()
                .and_then(|extension| extension.to_str())
                .is_some_and(|extension| extension.eq_ignore_ascii_case("csv"));
            if !is_csv {
                continue;
            }
            let file_type = entry.file_type().map_err(|error| Error::io(&path, error))?;
            if !file_type.is_file() {
                continue;
            }
            let stem = path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .ok_or_else(|| {
                    Error::semantic(format!(
                        "table file '{}' does not have a UTF-8 name",
                        path.display()
                    ))
                })?;
            let table = Table::open(&path, stem, &options)?;
            if tables.insert(stem.to_string(), Arc::new(table)).is_some() {
                return Err(Error::semantic(format!(
                    "duplicate table name '{stem}' in '{}'",
                    root.display()
                )));
            }
        }

        for (table, _, _) in options.overrides.iter() {
            if !tables.contains_key(table) {
                let known = if tables.is_empty() {
                    "none".to_string()
                } else {
                    tables.keys().cloned().collect::<Vec<_>>().join(", ")
                };
                return Err(Error::semantic(format!(
                    "type override refers to unknown table '{table}'; known tables: {known}"
                )));
            }
        }

        Ok(Self { root, tables })
    }

    /// Directory this catalog was opened from.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }
}

impl Catalog for CsvCatalog {
    fn table_schema(&self, table: &str) -> Result<Arc<Schema>> {
        self.tables
            .get(table)
            .map(|table| Arc::clone(table.schema()))
            .ok_or_else(|| self.unknown_table(table))
    }

    fn table_names(&self) -> Result<Vec<String>> {
        Ok(self.tables.keys().cloned().collect())
    }

    fn scan(&self, table: &str, projection: &[usize]) -> Result<Box<dyn BatchStream>> {
        let table = self
            .tables
            .get(table)
            .ok_or_else(|| self.unknown_table(table))?;
        Ok(Box::new(table.scan(projection)?))
    }
}

impl CsvCatalog {
    fn unknown_table(&self, table: &str) -> Error {
        let known = if self.tables.is_empty() {
            "none".to_string()
        } else {
            self.tables.keys().cloned().collect::<Vec<_>>().join(", ")
        };
        Error::semantic(format!("unknown table '{table}'; known tables: {known}"))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use sqlson_types::{Catalog, DataType, Decimal, Value};

    fn write_fixture() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("sales.csv"),
            "region,amount,closed\nnorth,10.5,false\nsouth,7,true\nnorth,3.5,\n",
        )
        .unwrap();
        std::fs::write(dir.path().join("notes.txt"), "ignored").unwrap();
        dir
    }

    #[test]
    fn discovers_tables_and_infers_types() {
        let dir = write_fixture();
        let catalog = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();
        assert_eq!(catalog.table_names().unwrap(), vec!["sales".to_string()]);

        let schema = catalog.table_schema("sales").unwrap();
        let types: Vec<DataType> = schema
            .fields()
            .iter()
            .map(|field| field.data_type)
            .collect();
        assert_eq!(
            types,
            vec![DataType::Utf8, DataType::Decimal, DataType::Boolean]
        );
    }

    #[test]
    fn scans_only_projected_columns() {
        let dir = write_fixture();
        let catalog = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();
        let mut stream = catalog.scan("sales", &[0, 1]).unwrap();
        let batch = stream.next().unwrap().unwrap();
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(batch.num_columns(), 2);
        assert_eq!(
            batch.column(0).unwrap().value(0),
            Some(Value::Utf8("north".to_string()))
        );
        assert_eq!(
            batch.column(1).unwrap().value(1),
            Some(Value::Decimal(Decimal::parse("7").unwrap()))
        );
        assert!(stream.next().is_none());
    }

    #[test]
    fn overrides_types() {
        let dir = write_fixture();
        let mut options = CsvOptions::default();
        options.overrides.insert("sales", "closed", DataType::Utf8);
        let catalog = CsvCatalog::open(dir.path(), options).unwrap();
        let schema = catalog.table_schema("sales").unwrap();
        assert_eq!(
            schema.field(2).map(|field| field.data_type),
            Some(DataType::Utf8)
        );
    }

    #[test]
    fn sample_limit_errors_when_later_rows_do_not_fit() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("t.csv"), "a\n1\nnot-an-int\n").unwrap();
        let options = CsvOptions::default().with_sample_rows(1);
        let catalog = CsvCatalog::open(dir.path(), options).unwrap();
        let mut stream = catalog.scan("t", &[0]).unwrap();
        let error = stream.next().unwrap().unwrap_err();
        let message = error.to_string();
        assert!(message.contains("column 'a'"), "{message}");
        assert!(message.contains("not an int64 value"), "{message}");
    }

    #[test]
    fn rejects_unknown_override_targets() {
        let dir = write_fixture();
        let mut options = CsvOptions::default();
        options.overrides.insert("nope", "x", DataType::Utf8);
        let error = CsvCatalog::open(dir.path(), options).unwrap_err();
        assert!(error.to_string().contains("unknown table"), "{error}");

        let mut options = CsvOptions::default();
        options.overrides.insert("sales", "nope", DataType::Utf8);
        let error = CsvCatalog::open(dir.path(), options).unwrap_err();
        assert!(error.to_string().contains("unknown column"), "{error}");
    }
}
