//! mmap-backed CSV storage for sqlson.
//!
//! A directory of `.csv` and `.csv.gz` files is exposed as a [`Catalog`]:
//! each single file is a table named after its stem (`sales.csv` and
//! `sales.csv.gz` both name `sales`), and a direct subdirectory containing
//! CSV files is a multi-file table named after the directory. Its parts are
//! scanned in lexicographic filename order and must share one header (or field
//! count when [`CsvOptions::has_header`] is disabled).
//!
//! By default the first record is the header, column types are inferred from a
//! sample of rows, and an empty field is `NULL`. [`CsvOptions`] can disable
//! headers, configure additional or replacement null markers and override
//! column types. Scans decode only the projected columns.
//!
//! Plain `.csv` files are mapped read-only by default when the catalog opens
//! and each mapping is retained for the lifetime of the table (and cloned into
//! active scan streams), so a scan never uses a mapping it did not keep alive.
//! If a mapping cannot be created, the file bytes are read into memory instead
//! and served through the same scan interface; [`ReadMode::Buffered`] forces
//! this buffered path. `.gz` files are decompressed into memory once when the
//! catalog opens and are always served from that buffer. The single `unsafe`
//! boundary is `table::MappedFile`, and the `unsafe` block is isolated in
//! `MappedFile::open`. As with any memory-mapped reader, callers must not
//! modify or truncate plain backing files while an engine is open when they
//! may be mapped.

#![deny(missing_docs)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

mod csv;
mod infer;
mod table;

pub use table::{CsvBatchStream, Table};

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use sqlson_types::{
    BatchStream, Catalog, DataType, Error, Result, ScanRequest, Schema, TableStatistics,
};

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
    /// Memory-map each plain file when possible, falling back to reading its
    /// bytes into memory when mapping fails. Gzip files are always decompressed
    /// into memory.
    #[default]
    Auto,
    /// Read each plain file fully into memory without attempting a mapping.
    /// Gzip files are decompressed into memory as well.
    Buffered,
}

/// CSV parsing, discovery and inference options.
#[derive(Debug, Clone)]
pub struct CsvOptions {
    /// Field delimiter, `,` by default.
    pub delimiter: u8,
    /// Number of leading data records sampled when inferring column types
    /// (1000 by default). For multi-file tables the sample is taken across
    /// the parts in scan order. Only these rows influence inference; values in
    /// later rows that do not fit the inferred type cause a scan error. Use
    /// [`TypeOverrides`] when a column needs a wider type.
    pub sample_rows: usize,
    /// Explicit column types, applied after inference.
    pub overrides: TypeOverrides,
    /// How files are read. Memory mapping is attempted by default for plain
    /// `.csv` files with a buffered fallback; [`ReadMode::Buffered`] forces
    /// in-memory reads, and `.csv.gz` files are always decompressed into
    /// memory.
    pub read_mode: ReadMode,
    /// Decoded field values treated as SQL `NULL`, matched exactly (case
    /// sensitively) after CSV unquoting. Defaults to `[""]`, so an empty field
    /// is null. Matching fields are skipped during type inference and decode
    /// to `NULL` during scans.
    ///
    /// Use [`CsvOptions::with_null_markers`] to replace the set (including
    /// removing the empty marker) or [`CsvOptions::with_null_marker`] to add a
    /// marker to it.
    pub null_markers: Vec<String>,
    /// Whether the first record of each file is a header row (`true` by
    /// default). When `false`, files are headerless: columns are named
    /// `column1`, `column2`, ... and the field count is taken from the first
    /// data record. Multi-file parts must agree on that field count.
    pub has_header: bool,
}

impl Default for CsvOptions {
    fn default() -> Self {
        Self {
            delimiter: b',',
            sample_rows: 1000,
            overrides: TypeOverrides::new(),
            read_mode: ReadMode::Auto,
            null_markers: vec![String::new()],
            has_header: true,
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
    /// Gzip files are always decompressed into memory regardless of this mode.
    #[must_use]
    pub fn with_read_mode(mut self, read_mode: ReadMode) -> Self {
        self.read_mode = read_mode;
        self
    }

    /// Replaces the null-marker set.
    ///
    /// Passing an empty iterator disables marker-based nulls, which keeps
    /// empty fields in `utf8` columns as empty strings instead of `NULL`.
    #[must_use]
    pub fn with_null_markers<I, S>(mut self, markers: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.null_markers = markers.into_iter().map(Into::into).collect();
        self
    }

    /// Adds one null marker to the existing set.
    #[must_use]
    pub fn with_null_marker(mut self, marker: impl Into<String>) -> Self {
        let marker = marker.into();
        if !self.null_markers.contains(&marker) {
            self.null_markers.push(marker);
        }
        self
    }

    /// Enables or disables header handling.
    #[must_use]
    pub fn with_header(mut self, has_header: bool) -> Self {
        self.has_header = has_header;
        self
    }
}

fn strip_ascii_case_suffix<'a>(text: &'a str, suffix: &str) -> Option<&'a str> {
    let start = text.len().checked_sub(suffix.len())?;
    if text.is_char_boundary(start) && text[start..].eq_ignore_ascii_case(suffix) {
        Some(&text[..start])
    } else {
        None
    }
}

/// Returns the table name for a `.csv` or `.csv.gz` file path.
pub(crate) fn csv_table_name(path: &Path) -> Option<String> {
    let file_name = path.file_name()?.to_str()?;
    let stem = strip_ascii_case_suffix(file_name, ".csv.gz")
        .or_else(|| strip_ascii_case_suffix(file_name, ".csv"))?;
    if stem.is_empty() {
        None
    } else {
        Some(stem.to_string())
    }
}

fn csv_parts_in_directory(directory: &Path) -> Result<Vec<PathBuf>> {
    let mut parts = Vec::new();
    let entries = std::fs::read_dir(directory).map_err(|error| Error::io(directory, error))?;
    for entry in entries {
        let entry = entry.map_err(|error| Error::io(directory, error))?;
        let path = entry.path();
        let file_type = entry.file_type().map_err(|error| Error::io(&path, error))?;
        if file_type.is_file() && csv_table_name(&path).is_some() {
            parts.push(path);
        }
    }
    parts.sort();
    Ok(parts)
}

fn reject_duplicate_table(
    tables: &BTreeMap<String, Arc<Table>>,
    name: &str,
    root: &Path,
) -> Result<()> {
    if tables.contains_key(name) {
        return Err(Error::semantic(format!(
            "duplicate table name '{name}' in '{}'",
            root.display()
        )));
    }
    Ok(())
}

/// A directory of CSV files exposed as read-only tables.
#[derive(Debug, Clone)]
pub struct CsvCatalog {
    root: PathBuf,
    tables: BTreeMap<String, Arc<Table>>,
}

impl CsvCatalog {
    /// Opens every CSV file and multi-file table directory directly inside
    /// `root`.
    ///
    /// A direct `.csv` or `.csv.gz` file is a single-file table named after the
    /// portion before that suffix. A direct subdirectory containing one or more
    /// `.csv`/`.csv.gz` files is a multi-file table named after the directory;
    /// its parts are sorted lexicographically by path. Other files and
    /// directories, including nested subdirectories inside a table directory,
    /// are ignored. Two sources that resolve to the same table name are an
    /// error.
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
            let file_type = entry.file_type().map_err(|error| Error::io(&path, error))?;
            if file_type.is_file() {
                let Some(name) = csv_table_name(&path) else {
                    continue;
                };
                reject_duplicate_table(&tables, &name, &root)?;
                let table = Table::open(&path, &name, &options)?;
                tables.insert(name, Arc::new(table));
            } else if file_type.is_dir() {
                let parts = csv_parts_in_directory(&path)?;
                if parts.is_empty() {
                    continue;
                }
                let name = path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .filter(|name| !name.is_empty())
                    .ok_or_else(|| {
                        Error::semantic(format!(
                            "table directory '{}' does not have a UTF-8 name",
                            path.display()
                        ))
                    })?
                    .to_string();
                reject_duplicate_table(&tables, &name, &root)?;
                let table = Table::open_files(&name, &parts, &options)?;
                tables.insert(name, Arc::new(table));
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

    fn scan_with(&self, table: &str, request: &ScanRequest) -> Result<Box<dyn BatchStream>> {
        let table = self
            .tables
            .get(table)
            .ok_or_else(|| self.unknown_table(table))?;
        Ok(Box::new(table.scan_with(request)?))
    }

    fn supports_scan_pushdown(&self) -> bool {
        true
    }

    fn table_statistics(&self, table: &str) -> Result<Option<TableStatistics>> {
        let table = self
            .tables
            .get(table)
            .ok_or_else(|| self.unknown_table(table))?;
        Ok(Some(table.statistics()?))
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
    use sqlson_types::{
        Catalog, DataType, Decimal, ScanComparison, ScanExpr, ScanOperand, ScanPredicate,
        ScanRequest, Value,
    };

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

    fn gzip_bytes(text: &str) -> Vec<u8> {
        use flate2::Compression;
        use flate2::write::GzEncoder;
        use std::io::Write;

        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(text.as_bytes()).unwrap();
        encoder.finish().unwrap()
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

    #[test]
    fn reads_gzip_compressed_csv_files() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("sales.csv.gz"),
            gzip_bytes("region,amount\nnorth,10.5\nsouth,7\n"),
        )
        .unwrap();
        let catalog = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();
        assert_eq!(catalog.table_names().unwrap(), vec!["sales".to_string()]);
        let schema = catalog.table_schema("sales").unwrap();
        let types: Vec<DataType> = schema
            .fields()
            .iter()
            .map(|field| field.data_type)
            .collect();
        assert_eq!(types, vec![DataType::Utf8, DataType::Decimal]);

        let mut stream = catalog.scan("sales", &[1]).unwrap();
        let batch = stream.next().unwrap().unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(
            batch.column(0).unwrap().value(0),
            Some(Value::Decimal(Decimal::parse("10.5").unwrap()))
        );
        assert_eq!(
            batch.column(0).unwrap().value(1),
            Some(Value::Decimal(Decimal::parse("7").unwrap()))
        );
        assert!(stream.next().is_none());
    }

    #[test]
    fn rejects_malformed_gzip_files() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("broken.csv.gz"), b"not a gzip stream").unwrap();
        let error = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap_err();
        let message = error.to_string();
        assert!(message.contains("broken.csv.gz"), "{message}");
    }

    #[test]
    fn multi_file_directory_is_one_table_in_lexicographic_order() {
        let dir = tempfile::tempdir().unwrap();
        let events = dir.path().join("events");
        std::fs::create_dir(&events).unwrap();
        std::fs::write(events.join("part-b.csv"), "id,value\n2,2.5\n").unwrap();
        std::fs::write(events.join("part-a.csv.gz"), gzip_bytes("id,value\n1,10\n")).unwrap();
        std::fs::write(events.join("readme.txt"), "ignored").unwrap();
        let ignored = dir.path().join("docs");
        std::fs::create_dir(&ignored).unwrap();
        std::fs::write(ignored.join("readme.md"), "ignored").unwrap();

        let catalog = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();
        assert_eq!(catalog.table_names().unwrap(), vec!["events".to_string()]);
        let schema = catalog.table_schema("events").unwrap();
        assert_eq!(
            schema.field(1).map(|field| field.data_type),
            Some(DataType::Decimal)
        );

        let mut stream = catalog.scan("events", &[0, 1]).unwrap();
        let batch = stream.next().unwrap().unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.column(0).unwrap().value(0), Some(Value::Int64(1)));
        assert_eq!(batch.column(0).unwrap().value(1), Some(Value::Int64(2)));
        assert_eq!(
            batch.column(1).unwrap().value(0),
            Some(Value::Decimal(Decimal::parse("10").unwrap()))
        );
        assert_eq!(
            batch.column(1).unwrap().value(1),
            Some(Value::Decimal(Decimal::parse("2.5").unwrap()))
        );
        assert!(stream.next().is_none());
    }

    #[test]
    fn rejects_mismatched_multi_file_headers() {
        let dir = tempfile::tempdir().unwrap();
        let events = dir.path().join("events");
        std::fs::create_dir(&events).unwrap();
        std::fs::write(events.join("part-a.csv"), "id,value\n1,2\n").unwrap();
        std::fs::write(events.join("part-b.csv"), "id,other\n3,4\n").unwrap();
        let error = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap_err();
        let message = error.to_string();
        assert!(message.contains("header does not match"), "{message}");
        assert!(message.contains("part-b.csv"), "{message}");
    }

    #[test]
    fn rejects_duplicate_table_names_across_files_and_directories() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("sales.csv"), "id\n1\n").unwrap();
        std::fs::write(dir.path().join("sales.csv.gz"), gzip_bytes("id\n2\n")).unwrap();
        let error = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap_err();
        assert!(
            error.to_string().contains("duplicate table name 'sales'"),
            "{error}"
        );

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("events.csv"), "id\n1\n").unwrap();
        let events = dir.path().join("events");
        std::fs::create_dir(&events).unwrap();
        std::fs::write(events.join("part-a.csv"), "id\n2\n").unwrap();
        let error = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap_err();
        assert!(
            error.to_string().contains("duplicate table name 'events'"),
            "{error}"
        );
    }

    #[test]
    fn custom_null_markers_are_skipped_in_inference_and_scanned_as_null() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("t.csv"),
            "id,value,label\n1,NULL,\"NULL\"\n2,7,ok\n",
        )
        .unwrap();
        let options = CsvOptions::default().with_null_marker("NULL");
        let catalog = CsvCatalog::open(dir.path(), options).unwrap();
        let schema = catalog.table_schema("t").unwrap();
        assert_eq!(
            schema.field(1).map(|field| field.data_type),
            Some(DataType::Int64)
        );
        assert_eq!(
            schema.field(2).map(|field| field.data_type),
            Some(DataType::Utf8)
        );

        let mut stream = catalog.scan("t", &[1, 2]).unwrap();
        let batch = stream.next().unwrap().unwrap();
        assert_eq!(batch.column(0).unwrap().value(0), Some(Value::Null));
        assert_eq!(batch.column(0).unwrap().value(1), Some(Value::Int64(7)));
        assert_eq!(batch.column(1).unwrap().value(0), Some(Value::Null));
        assert_eq!(
            batch.column(1).unwrap().value(1),
            Some(Value::Utf8("ok".to_string()))
        );
    }

    #[test]
    fn replacing_null_markers_can_keep_empty_strings() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("t.csv"), "id,label\n1,\n2,NA\n").unwrap();
        let options = CsvOptions::default().with_null_markers(["NA"]);
        let catalog = CsvCatalog::open(dir.path(), options).unwrap();
        let mut stream = catalog.scan("t", &[1]).unwrap();
        let batch = stream.next().unwrap().unwrap();
        assert_eq!(
            batch.column(0).unwrap().value(0),
            Some(Value::Utf8(String::new()))
        );
        assert_eq!(batch.column(0).unwrap().value(1), Some(Value::Null));
    }

    #[test]
    fn headerless_files_use_positional_column_names() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("t.csv"), "1,north\n2,south\n").unwrap();
        let options = CsvOptions::default().with_header(false);
        let catalog = CsvCatalog::open(dir.path(), options).unwrap();
        let schema = catalog.table_schema("t").unwrap();
        let names: Vec<&str> = schema
            .fields()
            .iter()
            .map(|field| field.name.as_str())
            .collect();
        assert_eq!(names, vec!["column1", "column2"]);
        assert_eq!(
            schema.field(0).map(|field| field.data_type),
            Some(DataType::Int64)
        );
        assert_eq!(
            schema.field(1).map(|field| field.data_type),
            Some(DataType::Utf8)
        );

        let mut stream = catalog.scan("t", &[0, 1]).unwrap();
        let batch = stream.next().unwrap().unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.column(0).unwrap().value(0), Some(Value::Int64(1)));
        assert_eq!(
            batch.column(1).unwrap().value(1),
            Some(Value::Utf8("south".to_string()))
        );
    }

    #[test]
    fn headerless_errors_report_empty_files_and_width_mismatches() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("t.csv"), "").unwrap();
        let options = CsvOptions::default().with_header(false);
        let error = CsvCatalog::open(dir.path(), options.clone()).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("headerless CSV requires at least one record"),
            "{error}"
        );

        std::fs::write(dir.path().join("t.csv"), "1,2\n3\n").unwrap();
        let error = CsvCatalog::open(dir.path(), options.clone()).unwrap_err();
        let message = error.to_string();
        assert!(
            message.contains("expected 2 fields from first record, found 1"),
            "{message}"
        );

        std::fs::write(dir.path().join("t.csv"), "1,2\n3,4\n5\n").unwrap();
        let options = options.with_sample_rows(1);
        let catalog = CsvCatalog::open(dir.path(), options).unwrap();
        let mut stream = catalog.scan("t", &[0]).unwrap();
        let error = stream.next().unwrap().unwrap_err();
        let message = error.to_string();
        assert!(message.contains("line 3"), "{message}");
        assert!(
            message.contains("expected 2 fields from first record, found 1"),
            "{message}"
        );
    }

    #[test]
    fn headerless_multi_file_tables_concatenate_parts() {
        let dir = tempfile::tempdir().unwrap();
        let events = dir.path().join("events");
        std::fs::create_dir(&events).unwrap();
        std::fs::write(events.join("part-a.csv"), "1,north\n").unwrap();
        std::fs::write(events.join("part-b.csv"), "2,south\n").unwrap();
        let options = CsvOptions::default().with_header(false);
        let catalog = CsvCatalog::open(dir.path(), options).unwrap();
        let mut stream = catalog.scan("events", &[0, 1]).unwrap();
        let batch = stream.next().unwrap().unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.column(0).unwrap().value(0), Some(Value::Int64(1)));
        assert_eq!(batch.column(0).unwrap().value(1), Some(Value::Int64(2)));
    }

    #[test]
    fn headerless_columns_support_type_overrides() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("t.csv"), "1,north\n2,south\n").unwrap();
        let mut options = CsvOptions::default().with_header(false);
        options.overrides.insert("t", "column1", DataType::Float64);
        let catalog = CsvCatalog::open(dir.path(), options).unwrap();
        let mut stream = catalog.scan("t", &[0]).unwrap();
        let batch = stream.next().unwrap().unwrap();
        assert_eq!(batch.column(0).unwrap().value(0), Some(Value::Float64(1.0)));
    }

    fn collect_values(stream: &mut dyn BatchStream) -> Vec<Vec<Value>> {
        let mut values = Vec::new();
        for batch in &mut *stream {
            let batch = batch.unwrap();
            values.extend(batch.rows());
        }
        values
    }

    #[test]
    fn scan_with_applies_projection_aware_predicates_and_limit() {
        let dir = write_fixture();
        let catalog = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();
        assert!(catalog.supports_scan_pushdown());

        let predicate = ScanExpr::Compare {
            op: ScanComparison::Gt,
            left: ScanOperand::Column(0),
            right: ScanOperand::Literal(Value::Float64(5.0)),
        };
        let request = ScanRequest {
            projection: vec![1],
            predicate: Some(ScanPredicate::from_expr(predicate)),
            limit: None,
            statistics: false,
        };
        let mut stream = catalog.scan_with("sales", &request).unwrap();
        assert_eq!(
            collect_values(stream.as_mut()),
            vec![
                vec![Value::Decimal(Decimal::parse("10.5").unwrap())],
                vec![Value::Decimal(Decimal::parse("7").unwrap())],
            ]
        );

        let predicate = ScanExpr::Compare {
            op: ScanComparison::Gt,
            left: ScanOperand::Column(1),
            right: ScanOperand::Literal(Value::Float64(5.0)),
        };
        let request = ScanRequest {
            projection: vec![0, 1],
            predicate: Some(ScanPredicate::from_expr(predicate)),
            limit: Some(1),
            statistics: false,
        };
        let mut stream = catalog.scan_with("sales", &request).unwrap();
        assert_eq!(
            collect_values(stream.as_mut()),
            vec![vec![
                Value::Utf8("north".to_string()),
                Value::Decimal(Decimal::parse("10.5").unwrap()),
            ]]
        );
    }

    #[test]
    fn scan_with_handles_is_null_and_ignores_opaque_predicates() {
        let dir = write_fixture();
        let catalog = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();

        let predicate = ScanExpr::IsNull {
            operand: ScanOperand::Column(1),
            negated: false,
        };
        let request = ScanRequest {
            projection: vec![0, 2],
            predicate: Some(ScanPredicate::from_expr(predicate)),
            ..ScanRequest::default()
        };
        let mut stream = catalog.scan_with("sales", &request).unwrap();
        assert_eq!(
            collect_values(stream.as_mut()),
            vec![vec![Value::Utf8("north".to_string()), Value::Null]]
        );

        let request = ScanRequest {
            projection: vec![0],
            predicate: Some(ScanPredicate::new(7u8)),
            ..ScanRequest::default()
        };
        let mut stream = catalog.scan_with("sales", &request).unwrap();
        assert_eq!(collect_values(stream.as_mut()).len(), 3);
    }

    #[test]
    fn statistics_describe_columns_and_prune_impossible_scans() {
        let dir = write_fixture();
        let catalog = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();
        let statistics = catalog.table_statistics("sales").unwrap().unwrap();
        assert_eq!(statistics.row_count, 3);
        assert_eq!(statistics.columns.len(), 3);
        assert_eq!(statistics.columns[0].null_count, 0);
        assert_eq!(
            statistics.columns[1].min,
            Some(Value::Decimal(Decimal::parse("3.5").unwrap()))
        );
        assert_eq!(
            statistics.columns[1].max,
            Some(Value::Decimal(Decimal::parse("10.5").unwrap()))
        );
        assert_eq!(statistics.columns[2].null_count, 1);
        assert_eq!(statistics.columns[2].min, Some(Value::Boolean(false)));
        assert_eq!(statistics.columns[2].max, Some(Value::Boolean(true)));

        let predicate = ScanExpr::Compare {
            op: ScanComparison::Gt,
            left: ScanOperand::Column(0),
            right: ScanOperand::Literal(Value::Float64(100.0)),
        };
        let request = ScanRequest {
            projection: vec![1],
            predicate: Some(ScanPredicate::from_expr(predicate)),
            limit: None,
            statistics: true,
        };
        let mut stream = catalog.scan_with("sales", &request).unwrap();
        assert!(collect_values(stream.as_mut()).is_empty());
    }

    #[test]
    fn pushdown_and_statistics_span_multi_part_gzip_and_null_markers() {
        let dir = tempfile::tempdir().unwrap();
        let events = dir.path().join("events");
        std::fs::create_dir(&events).unwrap();
        std::fs::write(
            events.join("part-a.csv.gz"),
            gzip_bytes("id,amount,label\n1,10.5,NULL\n2,3.0,ok\n"),
        )
        .unwrap();
        std::fs::write(
            events.join("part-b.csv"),
            "id,amount,label\n3,7.5,NA\n4,,ok\n",
        )
        .unwrap();
        let options = CsvOptions::default()
            .with_null_marker("NULL")
            .with_null_marker("NA");
        let catalog = CsvCatalog::open(dir.path(), options).unwrap();

        let statistics = catalog.table_statistics("events").unwrap().unwrap();
        assert_eq!(statistics.row_count, 4);
        assert_eq!(statistics.columns.len(), 3);
        assert_eq!(statistics.columns[0].min, Some(Value::Int64(1)));
        assert_eq!(statistics.columns[0].max, Some(Value::Int64(4)));
        assert_eq!(statistics.columns[1].null_count, 1);
        assert_eq!(
            statistics.columns[1].min,
            Some(Value::Decimal(Decimal::parse("3.0").unwrap()))
        );
        assert_eq!(
            statistics.columns[1].max,
            Some(Value::Decimal(Decimal::parse("10.5").unwrap()))
        );
        assert_eq!(statistics.columns[2].null_count, 2);
        assert_eq!(
            statistics.columns[2].min,
            Some(Value::Utf8("ok".to_string()))
        );
        assert_eq!(
            statistics.columns[2].max,
            Some(Value::Utf8("ok".to_string()))
        );

        let predicate = ScanExpr::Compare {
            op: ScanComparison::GtEq,
            left: ScanOperand::Column(1),
            right: ScanOperand::Literal(Value::Decimal(Decimal::parse("7.5").unwrap())),
        };
        let request = ScanRequest {
            projection: vec![0, 1],
            predicate: Some(ScanPredicate::from_expr(predicate)),
            ..ScanRequest::default()
        };
        let mut stream = catalog.scan_with("events", &request).unwrap();
        assert_eq!(
            collect_values(stream.as_mut()),
            vec![
                vec![
                    Value::Int64(1),
                    Value::Decimal(Decimal::parse("10.5").unwrap())
                ],
                vec![
                    Value::Int64(3),
                    Value::Decimal(Decimal::parse("7.5").unwrap())
                ],
            ]
        );

        let predicate = ScanExpr::Compare {
            op: ScanComparison::GtEq,
            left: ScanOperand::Column(0),
            right: ScanOperand::Literal(Value::Int64(1)),
        };
        let request = ScanRequest {
            projection: vec![0],
            predicate: Some(ScanPredicate::from_expr(predicate)),
            limit: Some(3),
            statistics: false,
        };
        let mut stream = catalog.scan_with("events", &request).unwrap();
        assert_eq!(
            collect_values(stream.as_mut()),
            vec![
                vec![Value::Int64(1)],
                vec![Value::Int64(2)],
                vec![Value::Int64(3)],
            ]
        );

        let predicate = ScanExpr::Compare {
            op: ScanComparison::Gt,
            left: ScanOperand::Column(0),
            right: ScanOperand::Literal(Value::Decimal(Decimal::parse("100").unwrap())),
        };
        let request = ScanRequest {
            projection: vec![1],
            predicate: Some(ScanPredicate::from_expr(predicate)),
            limit: None,
            statistics: true,
        };
        let mut stream = catalog.scan_with("events", &request).unwrap();
        assert!(collect_values(stream.as_mut()).is_empty());
    }

    #[test]
    fn pushdown_and_statistics_work_for_headerless_buffered_parts() {
        let dir = tempfile::tempdir().unwrap();
        let events = dir.path().join("events");
        std::fs::create_dir(&events).unwrap();
        std::fs::write(events.join("part-a.csv"), "1,NA\n2,10.5\n").unwrap();
        std::fs::write(events.join("part-b.csv.gz"), gzip_bytes("3,5\n4,NA\n")).unwrap();
        let options = CsvOptions::default()
            .with_header(false)
            .with_null_marker("NA")
            .with_read_mode(ReadMode::Buffered);
        let catalog = CsvCatalog::open(dir.path(), options).unwrap();

        let statistics = catalog.table_statistics("events").unwrap().unwrap();
        assert_eq!(statistics.row_count, 4);
        assert_eq!(statistics.columns.len(), 2);
        assert_eq!(statistics.columns[0].min, Some(Value::Int64(1)));
        assert_eq!(statistics.columns[0].max, Some(Value::Int64(4)));
        assert_eq!(statistics.columns[1].null_count, 2);
        assert_eq!(
            statistics.columns[1].min,
            Some(Value::Decimal(Decimal::parse("5").unwrap()))
        );
        assert_eq!(
            statistics.columns[1].max,
            Some(Value::Decimal(Decimal::parse("10.5").unwrap()))
        );

        let predicate = ScanExpr::Compare {
            op: ScanComparison::GtEq,
            left: ScanOperand::Column(1),
            right: ScanOperand::Literal(Value::Decimal(Decimal::parse("5").unwrap())),
        };
        let request = ScanRequest {
            projection: vec![0, 1],
            predicate: Some(ScanPredicate::from_expr(predicate)),
            limit: Some(1),
            statistics: false,
        };
        let mut stream = catalog.scan_with("events", &request).unwrap();
        assert_eq!(
            collect_values(stream.as_mut()),
            vec![vec![
                Value::Int64(2),
                Value::Decimal(Decimal::parse("10.5").unwrap()),
            ]]
        );

        let predicate = ScanExpr::Compare {
            op: ScanComparison::Gt,
            left: ScanOperand::Column(0),
            right: ScanOperand::Literal(Value::Int64(10)),
        };
        let request = ScanRequest {
            projection: vec![0],
            predicate: Some(ScanPredicate::from_expr(predicate)),
            limit: None,
            statistics: true,
        };
        let mut stream = catalog.scan_with("events", &request).unwrap();
        assert!(collect_values(stream.as_mut()).is_empty());
    }
}
