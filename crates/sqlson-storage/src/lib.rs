//! mmap-backed CSV storage with a durable mutable catalog for sqlson.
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
//!
//! Write statements create and update internal tables stored under
//! `.sqlson/tables`, shadowing any root CSV with the same name. Every mutation
//! is serialized through a write lock, appended to `.sqlson/wal.log` and
//! synced before it becomes visible; table files are atomic checkpoints
//! (temporary file + rename). On open, valid WAL records newer than the table
//! checkpoints are replayed and an interrupted trailing record is truncated.
//! Each read captures an immutable [`CatalogSnapshot`], so concurrent readers
//! keep seeing the version they started with while a writer commits a new one.
//! Written-table pages are decoded through a bounded LRU buffer pool.

#![deny(missing_docs)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

mod buffer;
mod csv;
mod infer;
mod persist;
mod table;
mod written;

pub use table::{CsvBatchStream, CsvMorselSource, Table};

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};

use buffer::BufferPool;
use csv::{RecordReader, decode_field};
use persist::WalRecord;
use sqlson_types::{
    BatchStream, Catalog, DataType, Error, Field, Result, ScanMorselSource, ScanRequest, Schema,
    TableStatistics, Value,
};
use written::WrittenTable;

/// Default number of decoded written-table pages cached by a catalog.
const DEFAULT_BUFFER_POOL_PAGES: usize = 64;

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
                "unknown type '{}'; expected one of: null, boolean, int64, decimal, float64, date, timestamp, utf8",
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
    /// Maximum number of decoded written-table pages kept in the buffer pool.
    pub buffer_pool_pages: usize,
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
            buffer_pool_pages: DEFAULT_BUFFER_POOL_PAGES,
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

    /// Sets the capacity of the written-table page buffer pool.
    #[must_use]
    pub fn with_buffer_pool_pages(mut self, pages: usize) -> Self {
        self.buffer_pool_pages = pages.max(1);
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
/// One entry of an immutable catalog state.
#[derive(Debug)]
enum TableEntry {
    Csv(Arc<Table>),
    Written(Arc<WrittenTable>),
}

impl TableEntry {
    fn schema(&self) -> Arc<Schema> {
        match self {
            Self::Csv(table) => Arc::clone(table.schema()),
            Self::Written(table) => Arc::clone(&table.schema),
        }
    }

    fn scan(
        entry: &Arc<Self>,
        projection: &[usize],
        pool: Arc<BufferPool>,
    ) -> Result<Box<dyn BatchStream>> {
        match entry.as_ref() {
            Self::Csv(table) => Ok(Box::new(table.scan(projection)?)),
            Self::Written(table) => Ok(Box::new(WrittenTable::scan(
                Arc::clone(table),
                projection,
                pool,
            )?)),
        }
    }

    fn scan_with(
        entry: &Arc<Self>,
        request: &ScanRequest,
        pool: Arc<BufferPool>,
    ) -> Result<Box<dyn BatchStream>> {
        match entry.as_ref() {
            Self::Csv(table) => Ok(Box::new(table.scan_with(request)?)),
            Self::Written(table) => Ok(Box::new(WrittenTable::scan_with(
                Arc::clone(table),
                request,
                pool,
            )?)),
        }
    }

    fn scan_morsels(
        entry: &Arc<Self>,
        request: &ScanRequest,
        pool: Arc<BufferPool>,
    ) -> Result<Option<Box<dyn ScanMorselSource>>> {
        match entry.as_ref() {
            Self::Csv(table) => Ok(Some(Box::new(table.scan_morsels(request)?))),
            Self::Written(table) => Ok(Some(Box::new(WrittenTable::scan_morsels(
                Arc::clone(table),
                request,
                pool,
            )?))),
        }
    }

    fn statistics(&self) -> Result<TableStatistics> {
        match self {
            Self::Csv(table) => table.statistics(),
            Self::Written(table) => table.statistics(),
        }
    }
}

/// One immutable committed catalog version.
#[derive(Debug)]
struct CatalogState {
    version: u64,
    tables: BTreeMap<String, Arc<TableEntry>>,
    dropped: HashSet<String>,
}

#[derive(Debug)]
struct Inner {
    root: PathBuf,
    base_tables: HashSet<String>,
    read_only: bool,
    state: RwLock<Arc<CatalogState>>,
    write_lock: Mutex<()>,
    buffer_pool: Arc<BufferPool>,
    next_table_id: AtomicU64,
}

/// A directory of CSV files exposed as tables, with durable write support.
#[derive(Debug, Clone)]
pub struct CsvCatalog {
    inner: Arc<Inner>,
}

/// An immutable read snapshot of a catalog at one committed version.
#[derive(Debug, Clone)]
pub struct CatalogSnapshot {
    state: Arc<CatalogState>,
    buffer_pool: Arc<BufferPool>,
}

impl CatalogSnapshot {
    /// Committed version (WAL LSN) captured by this snapshot.
    #[must_use]
    pub fn version(&self) -> u64 {
        self.state.version
    }

    /// True when `table` exists in this snapshot.
    #[must_use]
    pub fn has_table(&self, table: &str) -> bool {
        self.state.tables.contains_key(table)
    }

    /// True when `table` has a durable drop tombstone in this snapshot.
    #[must_use]
    pub fn is_dropped(&self, table: &str) -> bool {
        self.state.dropped.contains(table)
    }

    fn buffer_pool(&self) -> &Arc<BufferPool> {
        &self.buffer_pool
    }
}

impl CsvCatalog {
    /// Opens every CSV file and multi-file table directory directly inside
    /// `root`, then recovers written tables from `.sqlson`.
    ///
    /// A direct `.csv` or `.csv.gz` file is a single-file table named after the
    /// portion before that suffix. A direct subdirectory containing one or more
    /// `.csv`/`.csv.gz` files is a multi-file table named after the directory;
    /// its parts are sorted lexicographically by path. Other files and
    /// directories, including nested subdirectories inside a table directory,
    /// are ignored. Two sources that resolve to the same table name are an
    /// error. Written tables under `.sqlson` shadow root CSV tables with the
    /// same name.
    pub fn open(root: impl Into<PathBuf>, options: CsvOptions) -> Result<Self> {
        let root = root.into();
        let metadata = fs::metadata(&root).map_err(|error| Error::io(&root, error))?;
        if !metadata.is_dir() {
            return Err(Error::semantic(format!(
                "'{}' is not a directory",
                root.display()
            )));
        }

        let mut base_tables: BTreeMap<String, Arc<Table>> = BTreeMap::new();
        let entries = fs::read_dir(&root).map_err(|error| Error::io(&root, error))?;
        for entry in entries {
            let entry = entry.map_err(|error| Error::io(&root, error))?;
            let path = entry.path();
            let file_type = entry.file_type().map_err(|error| Error::io(&path, error))?;
            if file_type.is_file() {
                let Some(name) = csv_table_name(&path) else {
                    continue;
                };
                reject_duplicate_table(&base_tables, &name, &root)?;
                let table = Table::open(&path, &name, &options)?;
                base_tables.insert(name, Arc::new(table));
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
                reject_duplicate_table(&base_tables, &name, &root)?;
                let table = Table::open_files(&name, &parts, &options)?;
                base_tables.insert(name, Arc::new(table));
            }
        }

        for (table, _, _) in options.overrides.iter() {
            if !base_tables.contains_key(table) {
                let known = if base_tables.is_empty() {
                    "none".to_string()
                } else {
                    base_tables.keys().cloned().collect::<Vec<_>>().join(", ")
                };
                return Err(Error::semantic(format!(
                    "type override refers to unknown table '{table}'; known tables: {known}"
                )));
            }
        }

        let base_table_names: HashSet<String> = base_tables.keys().cloned().collect();
        let RecoveredState {
            tables,
            dropped,
            version,
            next_table_id,
        } = recover(&root, &base_tables)?;
        let inner = Inner {
            root,
            base_tables: base_table_names,
            read_only: false,
            state: RwLock::new(Arc::new(CatalogState {
                version,
                tables,
                dropped,
            })),
            write_lock: Mutex::new(()),
            buffer_pool: Arc::new(BufferPool::new(options.buffer_pool_pages)),
            next_table_id: AtomicU64::new(next_table_id),
        };
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    /// True when `path` has a `.csv` or `.csv.gz` file name (case-insensitive).
    #[must_use]
    pub fn is_csv_file(path: &Path) -> bool {
        csv_table_name(path).is_some()
    }

    /// Opens a single `.csv` or `.csv.gz` file as a read-only one-table catalog.
    ///
    /// The file stem (with `.csv` or `.csv.gz` stripped) becomes the table
    /// name. Single-file catalogs skip `.sqlson` recovery and reject writes.
    pub fn open_file(path: impl Into<PathBuf>, options: CsvOptions) -> Result<Self> {
        let path = path.into();
        let metadata = fs::metadata(&path).map_err(|error| Error::io(&path, error))?;
        if !metadata.is_file() {
            return Err(Error::semantic(format!(
                "'{}' is not a file",
                path.display()
            )));
        }
        let name = csv_table_name(&path).ok_or_else(|| {
            Error::semantic(format!(
                "'{}' is not a valid .csv or .csv.gz file with a UTF-8 stem",
                path.display()
            ))
        })?;
        for (table, _, _) in options.overrides.iter() {
            if table != name {
                return Err(Error::semantic(format!(
                    "type override refers to unknown table '{table}'; known tables: {name}"
                )));
            }
        }
        let table = Arc::new(Table::open(&path, &name, &options)?);
        let root = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."))
            .to_path_buf();
        let mut tables = BTreeMap::new();
        tables.insert(name.clone(), Arc::new(TableEntry::Csv(table)));
        let mut base_tables = HashSet::new();
        base_tables.insert(name);
        let inner = Inner {
            root,
            base_tables,
            read_only: true,
            state: RwLock::new(Arc::new(CatalogState {
                version: 0,
                tables,
                dropped: HashSet::new(),
            })),
            write_lock: Mutex::new(()),
            buffer_pool: Arc::new(BufferPool::new(options.buffer_pool_pages)),
            next_table_id: AtomicU64::new(1),
        };
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    /// Names of root CSV tables discovered on disk before `.sqlson` overlays,
    /// sorted.
    #[must_use]
    pub fn base_table_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.inner.base_tables.iter().cloned().collect();
        names.sort();
        names
    }

    /// True when `table` currently exists in this catalog.
    pub fn has_table(&self, table: &str) -> Result<bool> {
        Ok(self.read_state()?.tables.contains_key(table))
    }

    /// True when `table` has a durable drop tombstone in `.sqlson`.
    pub fn is_dropped(&self, table: &str) -> Result<bool> {
        Ok(self.read_state()?.dropped.contains(table))
    }

    /// Records a durable drop tombstone for a table owned by an external
    /// sibling catalog (such as a root Parquet table in a mixed directory).
    pub fn drop_external_table(&self, table: &str) -> Result<()> {
        self.ensure_writable()?;
        let _guard = self.lock_write()?;
        let current = self.read_state()?;
        let lsn = next_lsn(current.version)?;
        persist::append_wal_drop(&self.inner.root, lsn, table)?;
        let mut tables = current.tables.clone();
        tables.remove(table);
        let mut dropped = current.dropped.clone();
        dropped.insert(table.to_string());
        self.commit_state(CatalogState {
            version: lsn,
            tables,
            dropped,
        })?;
        persist::remove_table_file(&self.inner.root, table)?;
        Ok(())
    }

    /// Parses and validates a CSV file against `base_schema`, appends its rows
    /// to `base_rows`, and commits the combined table as a written overlay.
    ///
    /// Returns the number of newly loaded CSV rows.
    #[allow(clippy::too_many_arguments)]
    pub fn copy_from_csv_onto(
        &self,
        table: &str,
        base_schema: &Schema,
        mut base_rows: Vec<Vec<Value>>,
        columns: Option<&[String]>,
        path: &Path,
        delimiter: u8,
        header: bool,
    ) -> Result<usize> {
        self.ensure_writable()?;
        let _guard = self.lock_write()?;
        let current = self.read_state()?;
        let source = read_csv_records(path, delimiter, header)?;
        let new_rows = parse_csv_rows_for_schema(
            table,
            base_schema,
            columns,
            source.header.as_deref(),
            &source.rows,
            path,
            header,
        )?;
        let loaded = new_rows.len();
        base_rows.extend(new_rows);
        self.commit_create_locked(&current, table, base_schema, base_rows)?;
        Ok(loaded)
    }

    fn ensure_writable(&self) -> Result<()> {
        if self.inner.read_only {
            return Err(Error::unsupported(
                "single-file catalogs are read-only".to_string(),
            ));
        }
        Ok(())
    }

    /// Directory this catalog was opened from.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.inner.root
    }

    /// Captures an immutable read snapshot of the current committed state.
    pub fn snapshot(&self) -> Result<CatalogSnapshot> {
        let state = self.read_state()?;
        Ok(CatalogSnapshot {
            state,
            buffer_pool: Arc::clone(&self.inner.buffer_pool),
        })
    }

    fn buffer_pool(&self) -> &Arc<BufferPool> {
        &self.inner.buffer_pool
    }

    fn read_state(&self) -> Result<Arc<CatalogState>> {
        self.inner
            .state
            .read()
            .map(|guard| Arc::clone(&guard))
            .map_err(|_| Error::Internal("catalog state lock was poisoned".to_string()))
    }

    fn commit_state(&self, state: CatalogState) -> Result<()> {
        let mut guard = self
            .inner
            .state
            .write()
            .map_err(|_| Error::Internal("catalog state lock was poisoned".to_string()))?;
        *guard = Arc::new(state);
        Ok(())
    }

    fn lock_write(&self) -> Result<MutexGuard<'_, ()>> {
        self.inner
            .write_lock
            .lock()
            .map_err(|_| Error::Internal("catalog write lock was poisoned".to_string()))
    }

    fn next_id(&self) -> u64 {
        self.inner.next_table_id.fetch_add(1, Ordering::Relaxed)
    }

    fn commit_create_locked(
        &self,
        current: &CatalogState,
        name: &str,
        schema: &Schema,
        rows: Vec<Vec<Value>>,
    ) -> Result<usize> {
        validate_table_name(name)?;
        let schema = qualify_schema(name, schema)?;
        let normalized = normalize_rows(&schema, &rows)?;
        let row_count = normalized.len();
        let lsn = next_lsn(current.version)?;
        persist::append_wal_create(&self.inner.root, lsn, name, &schema, &normalized)?;
        let id = self.next_id();
        let table = Arc::new(WrittenTable::from_rows(
            name.to_string(),
            Arc::new(schema),
            id,
            normalized,
        ));
        let mut tables = current.tables.clone();
        tables.insert(
            name.to_string(),
            Arc::new(TableEntry::Written(Arc::clone(&table))),
        );
        let mut dropped = current.dropped.clone();
        dropped.remove(name);
        self.commit_state(CatalogState {
            version: lsn,
            tables,
            dropped,
        })?;
        persist::write_table_file(
            &self.inner.root,
            name,
            lsn,
            table.schema.as_ref(),
            row_count,
            table.rows(),
        )?;
        Ok(row_count)
    }

    fn commit_insert_locked(
        &self,
        current: &CatalogState,
        table_name: &str,
        rows: Vec<Vec<Value>>,
    ) -> Result<usize> {
        let entry = current
            .tables
            .get(table_name)
            .ok_or_else(|| unknown_table_error(current, table_name))?;
        let schema = entry.schema();
        let normalized = normalize_rows(&schema, &rows)?;
        if normalized.is_empty() {
            return Ok(0);
        }
        let inserted = normalized.len();
        let base_rows = match entry.as_ref() {
            TableEntry::Csv(table) => Some(materialize_table(table)?),
            TableEntry::Written(_) => None,
        };
        let lsn = next_lsn(current.version)?;
        persist::append_wal_insert(&self.inner.root, lsn, table_name, &normalized)?;
        let id = self.next_id();
        let table = match entry.as_ref() {
            TableEntry::Written(existing) => Arc::new(existing.with_appended_rows(id, normalized)),
            TableEntry::Csv(_) => {
                let mut all_rows = base_rows.unwrap_or_default();
                all_rows.extend(normalized);
                Arc::new(WrittenTable::from_rows(
                    table_name.to_string(),
                    Arc::clone(&schema),
                    id,
                    all_rows,
                ))
            }
        };
        let new_entry = Arc::new(TableEntry::Written(Arc::clone(&table)));
        let mut tables = current.tables.clone();
        tables.insert(table_name.to_string(), Arc::clone(&new_entry));
        let mut dropped = current.dropped.clone();
        dropped.remove(table_name);
        self.commit_state(CatalogState {
            version: lsn,
            tables,
            dropped,
        })?;
        persist::write_table_file(
            &self.inner.root,
            table_name,
            lsn,
            table.schema.as_ref(),
            table.row_count(),
            table.rows(),
        )?;
        Ok(inserted)
    }
}

impl Catalog for CatalogSnapshot {
    fn table_schema(&self, table: &str) -> Result<Arc<Schema>> {
        self.state
            .tables
            .get(table)
            .map(|entry| entry.schema())
            .ok_or_else(|| unknown_table_error(&self.state, table))
    }

    fn table_names(&self) -> Result<Vec<String>> {
        Ok(self.state.tables.keys().cloned().collect())
    }

    fn scan(&self, table: &str, projection: &[usize]) -> Result<Box<dyn BatchStream>> {
        let entry = self
            .state
            .tables
            .get(table)
            .ok_or_else(|| unknown_table_error(&self.state, table))?;
        TableEntry::scan(entry, projection, Arc::clone(&self.buffer_pool))
    }

    fn scan_with(&self, table: &str, request: &ScanRequest) -> Result<Box<dyn BatchStream>> {
        let entry = self
            .state
            .tables
            .get(table)
            .ok_or_else(|| unknown_table_error(&self.state, table))?;
        TableEntry::scan_with(entry, request, Arc::clone(&self.buffer_pool))
    }

    fn scan_morsels(
        &self,
        table: &str,
        request: &ScanRequest,
    ) -> Result<Option<Box<dyn ScanMorselSource>>> {
        let state = &self.state;
        let entry = state
            .tables
            .get(table)
            .ok_or_else(|| unknown_table_error(state, table))?;
        TableEntry::scan_morsels(entry, request, Arc::clone(self.buffer_pool()))
    }

    fn supports_scan_pushdown(&self) -> bool {
        true
    }

    fn table_statistics(&self, table: &str) -> Result<Option<TableStatistics>> {
        let entry = self
            .state
            .tables
            .get(table)
            .ok_or_else(|| unknown_table_error(&self.state, table))?;
        Ok(Some(entry.statistics()?))
    }
}

impl Catalog for CsvCatalog {
    fn table_schema(&self, table: &str) -> Result<Arc<Schema>> {
        let state = self.read_state()?;
        state
            .tables
            .get(table)
            .map(|entry| entry.schema())
            .ok_or_else(|| unknown_table_error(&state, table))
    }

    fn table_names(&self) -> Result<Vec<String>> {
        Ok(self.read_state()?.tables.keys().cloned().collect())
    }

    fn scan(&self, table: &str, projection: &[usize]) -> Result<Box<dyn BatchStream>> {
        let state = self.read_state()?;
        let entry = state
            .tables
            .get(table)
            .ok_or_else(|| unknown_table_error(&state, table))?;
        TableEntry::scan(entry, projection, Arc::clone(&self.inner.buffer_pool))
    }

    fn create_table(
        &self,
        name: &str,
        schema: &Schema,
        rows: Vec<Vec<Value>>,
        if_not_exists: bool,
    ) -> Result<usize> {
        self.ensure_writable()?;
        let _guard = self.lock_write()?;
        let current = self.read_state()?;
        if current.tables.contains_key(name) {
            if if_not_exists {
                return Ok(0);
            }
            return Err(Error::semantic(format!("table '{name}' already exists")));
        }
        self.commit_create_locked(&current, name, schema, rows)
    }

    fn insert_rows(&self, table: &str, rows: Vec<Vec<Value>>) -> Result<usize> {
        self.ensure_writable()?;
        let _guard = self.lock_write()?;
        let current = self.read_state()?;
        self.commit_insert_locked(&current, table, rows)
    }

    fn copy_from_csv(
        &self,
        table: &str,
        columns: Option<&[String]>,
        path: &Path,
        delimiter: u8,
        header: bool,
    ) -> Result<usize> {
        self.ensure_writable()?;
        let _guard = self.lock_write()?;
        let current = self.read_state()?;
        let source = read_csv_records(path, delimiter, header)?;
        let header_names = source.header;
        let records = source.rows;
        if let Some(entry) = current.tables.get(table) {
            let schema = entry.schema();
            let rows = parse_csv_rows_for_schema(
                table,
                &schema,
                columns,
                header_names.as_deref(),
                &records,
                path,
                header,
            )?;
            self.commit_insert_locked(&current, table, rows)
        } else {
            if !header {
                return Err(Error::semantic(format!(
                    "cannot create table '{table}' from a headerless CSV; create the table first"
                )));
            }
            let source_header = header_names
                .ok_or_else(|| Error::csv(path, 1, "file is empty; a header row is required"))?;
            let target_names = match columns {
                Some(columns) => {
                    validate_column_list(columns)?;
                    if columns.len() != source_header.len() {
                        return Err(Error::semantic(format!(
                            "COPY column list has {} column(s) but '{}' has {} column(s)",
                            columns.len(),
                            path.display(),
                            source_header.len()
                        )));
                    }
                    columns.to_vec()
                }
                None => {
                    validate_header_names(&source_header, path)?;
                    source_header
                }
            };
            let width = target_names.len();
            let mut types = vec![DataType::Null; width];
            for (line, fields) in &records {
                if fields.len() != width {
                    return Err(Error::csv(
                        path,
                        *line,
                        format!(
                            "expected {width} fields from header, found {}",
                            fields.len()
                        ),
                    ));
                }
                for (index, text) in fields.iter().enumerate() {
                    if text.is_empty() {
                        continue;
                    }
                    let observed = infer::detect_type(text);
                    if let Some(slot) = types.get_mut(index) {
                        *slot = DataType::common(*slot, observed).unwrap_or(DataType::Utf8);
                    }
                }
            }
            let fields = target_names
                .into_iter()
                .zip(types)
                .map(|(name, data_type)| {
                    let data_type = if data_type == DataType::Null {
                        DataType::Utf8
                    } else {
                        data_type
                    };
                    Field::qualified(table, name, data_type, true)
                })
                .collect();
            let schema = Schema::new(fields);
            let mut rows = Vec::with_capacity(records.len());
            for (line, fields) in &records {
                let mut row = Vec::with_capacity(schema.len());
                for (index, text) in fields.iter().enumerate() {
                    let field = schema.field(index).ok_or_else(|| {
                        Error::Internal(format!("source column index {index} is out of bounds"))
                    })?;
                    let value = Value::parse_scalar(text, field.data_type).map_err(|error| {
                        Error::csv(path, *line, format!("column '{}': {error}", field.name))
                    })?;
                    row.push(value);
                }
                rows.push(row);
            }
            self.commit_create_locked(&current, table, &schema, rows)
        }
    }

    fn drop_table(&self, table: &str, if_exists: bool) -> Result<()> {
        self.ensure_writable()?;
        let _guard = self.lock_write()?;
        let current = self.read_state()?;
        if !current.tables.contains_key(table) {
            if if_exists {
                return Ok(());
            }
            return Err(unknown_table_error(&current, table));
        }
        let lsn = next_lsn(current.version)?;
        persist::append_wal_drop(&self.inner.root, lsn, table)?;
        let mut tables = current.tables.clone();
        tables.remove(table);
        let mut dropped = current.dropped.clone();
        dropped.insert(table.to_string());
        self.commit_state(CatalogState {
            version: lsn,
            tables,
            dropped,
        })?;
        persist::remove_table_file(&self.inner.root, table)?;
        Ok(())
    }

    fn scan_with(&self, table: &str, request: &ScanRequest) -> Result<Box<dyn BatchStream>> {
        let state = self.read_state()?;
        let entry = state
            .tables
            .get(table)
            .ok_or_else(|| unknown_table_error(&state, table))?;
        TableEntry::scan_with(entry, request, Arc::clone(&self.inner.buffer_pool))
    }

    fn scan_morsels(
        &self,
        table: &str,
        request: &ScanRequest,
    ) -> Result<Option<Box<dyn ScanMorselSource>>> {
        let state = self.read_state()?;
        let entry = state
            .tables
            .get(table)
            .ok_or_else(|| unknown_table_error(&state, table))?;
        TableEntry::scan_morsels(entry, request, Arc::clone(self.buffer_pool()))
    }

    fn supports_scan_pushdown(&self) -> bool {
        true
    }

    fn table_statistics(&self, table: &str) -> Result<Option<TableStatistics>> {
        let state = self.read_state()?;
        let entry = state
            .tables
            .get(table)
            .ok_or_else(|| unknown_table_error(&state, table))?;
        Ok(Some(entry.statistics()?))
    }
}

fn unknown_table_error(state: &CatalogState, table: &str) -> Error {
    let known = if state.tables.is_empty() {
        "none".to_string()
    } else {
        state.tables.keys().cloned().collect::<Vec<_>>().join(", ")
    };
    Error::semantic(format!("unknown table '{table}'; known tables: {known}"))
}

fn next_lsn(version: u64) -> Result<u64> {
    version
        .checked_add(1)
        .ok_or_else(|| Error::Internal("catalog version counter overflowed".to_string()))
}

fn validate_table_name(name: &str) -> Result<()> {
    if name.trim().is_empty() {
        return Err(Error::semantic("table name must not be empty".to_string()));
    }
    Ok(())
}

fn qualify_schema(name: &str, schema: &Schema) -> Result<Schema> {
    if schema.is_empty() {
        return Err(Error::semantic(
            "table schema must contain at least one column".to_string(),
        ));
    }
    let mut seen = HashSet::new();
    let mut fields = Vec::with_capacity(schema.len());
    for field in schema.fields() {
        if field.name.is_empty() {
            return Err(Error::semantic(
                "column names must not be empty".to_string(),
            ));
        }
        if !seen.insert(field.name.clone()) {
            return Err(Error::semantic(format!(
                "duplicate column name '{}'",
                field.name
            )));
        }
        if field.data_type == DataType::Null {
            return Err(Error::semantic(
                "NULL is not a valid column type".to_string(),
            ));
        }
        fields.push(Field::qualified(
            name,
            field.name.clone(),
            field.data_type,
            field.nullable,
        ));
    }
    Ok(Schema::new(fields))
}

fn normalize_rows(schema: &Schema, rows: &[Vec<Value>]) -> Result<Vec<Vec<Value>>> {
    let mut output = Vec::with_capacity(rows.len());
    for (row_index, row) in rows.iter().enumerate() {
        if row.len() != schema.len() {
            return Err(Error::type_error(format!(
                "row {} has {} values but table schema has {} columns",
                row_index + 1,
                row.len(),
                schema.len()
            )));
        }
        let mut normalized = Vec::with_capacity(row.len());
        for (index, value) in row.iter().enumerate() {
            let field = schema
                .field(index)
                .ok_or_else(|| Error::Internal(format!("column index {index} is not in schema")))?;
            let value = if value.is_null() {
                if !field.nullable {
                    return Err(Error::type_error(format!(
                        "column '{}' is NOT NULL but row {} contains NULL",
                        field.name,
                        row_index + 1
                    )));
                }
                Value::Null
            } else if value.data_type() == field.data_type {
                value.clone()
            } else {
                value.cast_to(field.data_type)?
            };
            normalized.push(value);
        }
        output.push(normalized);
    }
    Ok(output)
}

fn materialize_table(table: &Table) -> Result<Vec<Vec<Value>>> {
    let projection: Vec<usize> = (0..table.schema().len()).collect();
    let stream = table.scan(&projection)?;
    let mut rows = Vec::new();
    for batch in stream {
        let batch = batch?;
        for row in batch.rows() {
            rows.push(row);
        }
    }
    Ok(rows)
}

fn resolve_target_columns(schema: &Schema, columns: &[String]) -> Result<Vec<usize>> {
    validate_column_list(columns)?;
    let mut indices = Vec::with_capacity(columns.len());
    let mut seen = HashSet::new();
    for name in columns {
        let index = schema.index_of(None, name)?;
        if !seen.insert(index) {
            return Err(Error::semantic(format!(
                "column '{name}' is specified more than once"
            )));
        }
        indices.push(index);
    }
    Ok(indices)
}

fn validate_column_list(columns: &[String]) -> Result<()> {
    if columns.is_empty() {
        return Err(Error::semantic(
            "the column list must contain at least one column".to_string(),
        ));
    }
    let mut seen = HashSet::new();
    for column in columns {
        if !seen.insert(column.as_str()) {
            return Err(Error::semantic(format!(
                "column '{column}' is specified more than once"
            )));
        }
    }
    Ok(())
}

fn validate_header_names(names: &[String], path: &Path) -> Result<()> {
    let mut seen = HashSet::new();
    for name in names {
        if name.is_empty() {
            return Err(Error::csv(path, 1, "column names must not be empty"));
        }
        if !seen.insert(name.as_str()) {
            return Err(Error::csv(
                path,
                1,
                format!("duplicate column name '{name}'"),
            ));
        }
    }
    Ok(())
}

fn parse_csv_rows_for_schema(
    table: &str,
    schema: &Schema,
    columns: Option<&[String]>,
    header_names: Option<&[String]>,
    records: &[(usize, Vec<String>)],
    path: &Path,
    header: bool,
) -> Result<Vec<Vec<Value>>> {
    let mapping = source_column_mapping(schema, columns, header_names, header)?;
    let mut rows = Vec::with_capacity(records.len());
    for (line, fields) in records {
        if fields.len() != mapping.len() {
            return Err(Error::csv(
                path,
                *line,
                format!(
                    "expected {} fields from header, found {}",
                    mapping.len(),
                    fields.len()
                ),
            ));
        }
        let mut row = vec![Value::Null; schema.len()];
        for (source_index, target_index) in mapping.iter().enumerate() {
            let Some(text) = fields.get(source_index) else {
                return Err(Error::csv(
                    path,
                    *line,
                    format!("missing source field {}", source_index + 1),
                ));
            };
            let field = schema.field(*target_index).ok_or_else(|| {
                Error::Internal(format!(
                    "column index {target_index} is not in table '{table}'"
                ))
            })?;
            let value = Value::parse_scalar(text, field.data_type).map_err(|error| {
                Error::csv(path, *line, format!("column '{}': {error}", field.name))
            })?;
            if let Some(slot) = row.get_mut(*target_index) {
                *slot = value;
            }
        }
        rows.push(row);
    }
    Ok(rows)
}

fn source_column_mapping(
    schema: &Schema,
    columns: Option<&[String]>,
    header: Option<&[String]>,
    has_header: bool,
) -> Result<Vec<usize>> {
    if let Some(columns) = columns {
        let mapping = resolve_target_columns(schema, columns)?;
        if has_header {
            if let Some(header) = header {
                if header.len() != mapping.len() {
                    return Err(Error::semantic(format!(
                        "CSV header has {} field(s) but COPY column list has {} column(s)",
                        header.len(),
                        mapping.len()
                    )));
                }
            }
        }
        return Ok(mapping);
    }
    if has_header {
        let header = header.ok_or_else(|| {
            Error::semantic("CSV header is missing for COPY with HEADER true".to_string())
        })?;
        let mut mapping = Vec::with_capacity(header.len());
        let mut seen = HashSet::new();
        for name in header {
            let index = schema.index_of(None, name)?;
            if !seen.insert(index) {
                return Err(Error::semantic(format!(
                    "source column '{name}' matches target column more than once"
                )));
            }
            mapping.push(index);
        }
        return Ok(mapping);
    }
    Ok((0..schema.len()).collect())
}

#[derive(Debug)]
struct SourceRecords {
    header: Option<Vec<String>>,
    rows: Vec<(usize, Vec<String>)>,
}

fn read_csv_records(path: &Path, delimiter: u8, header: bool) -> Result<SourceRecords> {
    let bytes = fs::read(path).map_err(|error| Error::io(path, error))?;
    let mut reader = RecordReader::new(&bytes, delimiter, path);
    let mut raw = Vec::new();
    let mut header_names = None;
    let mut records = Vec::new();
    let mut first = true;
    while reader.next_record(&mut raw)? {
        let line = reader.record_line();
        let mut fields = Vec::with_capacity(raw.len());
        for field in &raw {
            let text =
                decode_field(&bytes, *field).map_err(|message| Error::csv(path, line, message))?;
            fields.push(text.into_owned());
        }
        if first && header {
            header_names = Some(fields);
        } else {
            records.push((line, fields));
        }
        first = false;
    }
    if first && header {
        return Err(Error::csv(
            path,
            1,
            "file is empty; a header row is required",
        ));
    }
    Ok(SourceRecords {
        header: header_names,
        rows: records,
    })
}

#[derive(Debug)]
struct RecoveredTable {
    lsn: u64,
    schema: Schema,
    rows: Vec<Vec<Value>>,
}

#[derive(Debug)]
enum RecoveredEntry {
    Exists(RecoveredTable),
    Dropped { lsn: u64 },
}

struct RecoveredState {
    tables: BTreeMap<String, Arc<TableEntry>>,
    dropped: HashSet<String>,
    version: u64,
    next_table_id: u64,
}

fn recover(root: &Path, base_tables: &BTreeMap<String, Arc<Table>>) -> Result<RecoveredState> {
    let mut entries: BTreeMap<String, RecoveredEntry> = BTreeMap::new();
    let mut max_lsn = 0u64;
    for file in persist::read_table_files(root)? {
        max_lsn = max_lsn.max(file.lsn);
        let schema = qualify_schema(&file.name, &file.schema)?;
        let rows = normalize_rows(&schema, &file.rows).map_err(|error| {
            Error::Internal(format!(
                "corrupt table checkpoint for '{}': {error}",
                file.name
            ))
        })?;
        let table = RecoveredTable {
            lsn: file.lsn,
            schema,
            rows,
        };
        if entries
            .insert(file.name, RecoveredEntry::Exists(table))
            .is_some()
        {
            return Err(Error::Internal(
                "duplicate written table checkpoint".to_string(),
            ));
        }
    }

    let wal = persist::read_wal(root)?;
    if wal.total_len > wal.valid_len {
        persist::truncate_wal(root, wal.valid_len)?;
    }
    for record in wal.records {
        max_lsn = max_lsn.max(record.lsn());
        match record {
            WalRecord::Create {
                lsn,
                name,
                schema,
                rows,
            } => {
                let current_lsn = match entries.get(&name) {
                    Some(RecoveredEntry::Exists(table)) => Some(table.lsn),
                    Some(RecoveredEntry::Dropped { lsn }) => Some(*lsn),
                    None if base_tables.contains_key(&name) => Some(0),
                    None => None,
                };
                if current_lsn.is_some_and(|current| current >= lsn) {
                    continue;
                }
                validate_table_name(&name)?;
                let schema = qualify_schema(&name, &schema)?;
                let rows = normalize_rows(&schema, &rows).map_err(|error| {
                    Error::Internal(format!("corrupt WAL create record for '{name}': {error}"))
                })?;
                entries.insert(
                    name.clone(),
                    RecoveredEntry::Exists(RecoveredTable { lsn, schema, rows }),
                );
            }
            WalRecord::Insert { lsn, name, rows } => match entries.remove(&name) {
                Some(RecoveredEntry::Exists(mut table)) => {
                    if table.lsn < lsn {
                        if rows.iter().any(|row| row.len() != table.schema.len()) {
                            return Err(Error::Internal(format!(
                                "corrupt WAL insert record for '{name}': row width mismatch"
                            )));
                        }
                        let normalized = normalize_rows(&table.schema, &rows).map_err(|error| {
                            Error::Internal(format!(
                                "corrupt WAL insert record for '{name}': {error}"
                            ))
                        })?;
                        table.rows.extend(normalized);
                        table.lsn = lsn;
                    }
                    entries.insert(name, RecoveredEntry::Exists(table));
                }
                Some(RecoveredEntry::Dropped { lsn: dropped_lsn }) => {
                    if dropped_lsn < lsn {
                        return Err(Error::Internal(format!(
                            "WAL insert refers to dropped table '{name}'"
                        )));
                    }
                    entries.insert(name, RecoveredEntry::Dropped { lsn: dropped_lsn });
                }
                None => {
                    let Some(base) = base_tables.get(&name) else {
                        return Err(Error::Internal(format!(
                            "WAL insert refers to unknown table '{name}'"
                        )));
                    };
                    let schema = base.schema().as_ref().clone();
                    let mut table_rows = materialize_table(base)?;
                    let normalized = normalize_rows(&schema, &rows).map_err(|error| {
                        Error::Internal(format!("corrupt WAL insert record for '{name}': {error}"))
                    })?;
                    table_rows.extend(normalized);
                    entries.insert(
                        name,
                        RecoveredEntry::Exists(RecoveredTable {
                            lsn,
                            schema,
                            rows: table_rows,
                        }),
                    );
                }
            },
            WalRecord::Drop { lsn, name } => {
                let current_lsn = match entries.get(&name) {
                    Some(RecoveredEntry::Exists(table)) => Some(table.lsn),
                    Some(RecoveredEntry::Dropped { lsn }) => Some(*lsn),
                    None if base_tables.contains_key(&name) => Some(0),
                    None => None,
                };
                if current_lsn.is_some_and(|current| current >= lsn) {
                    continue;
                }
                entries.insert(name, RecoveredEntry::Dropped { lsn });
            }
        }
    }

    let mut tables: BTreeMap<String, Arc<TableEntry>> = BTreeMap::new();
    let mut dropped: HashSet<String> = HashSet::new();
    let handled: HashSet<String> = entries.keys().cloned().collect();
    let mut next_id = 1u64;
    for (name, entry) in entries {
        match entry {
            RecoveredEntry::Exists(table) => {
                let written = Arc::new(WrittenTable::from_rows(
                    name.clone(),
                    Arc::new(table.schema),
                    next_id,
                    table.rows,
                ));
                next_id += 1;
                tables.insert(name, Arc::new(TableEntry::Written(written)));
            }
            RecoveredEntry::Dropped { .. } => {
                dropped.insert(name);
            }
        }
    }
    for (name, table) in base_tables {
        if !handled.contains(name) {
            tables.insert(name.clone(), Arc::new(TableEntry::Csv(Arc::clone(table))));
        }
    }
    Ok(RecoveredState {
        tables,
        dropped,
        version: max_lsn,
        next_table_id: next_id,
    })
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
    fn reports_exact_row_counts_as_table_statistics() {
        let dir = write_fixture();
        let catalog = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();
        let statistics = catalog.table_statistics("sales").unwrap().unwrap();
        assert_eq!(statistics.row_count, 3);
        assert_eq!(statistics.columns.len(), 3);
        assert!(catalog.table_statistics("missing").is_err());
    }

    #[test]
    fn row_counts_ignore_blank_lines_and_quoted_newlines() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("notes.csv"),
            "name,note\n\"line\none\",x\n\n2,y\n",
        )
        .unwrap();
        let catalog = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();
        let statistics = catalog.table_statistics("notes").unwrap().unwrap();
        assert_eq!(statistics.row_count, 2);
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
    fn statistics_count_rows_nulls_and_extremes() {
        let dir = write_fixture();
        let catalog = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();
        let stats = catalog.table_statistics("sales").unwrap().unwrap();
        assert_eq!(stats.row_count, 3);
        assert_eq!(stats.columns.len(), 3);
        assert_eq!(stats.columns[0].null_count, 0);
        assert_eq!(stats.columns[0].min, Some(Value::Utf8("north".to_string())));
        assert_eq!(stats.columns[0].max, Some(Value::Utf8("south".to_string())));
        assert_eq!(
            stats.columns[1].min,
            Some(Value::Decimal(Decimal::parse("3.5").unwrap()))
        );
        assert_eq!(
            stats.columns[1].max,
            Some(Value::Decimal(Decimal::parse("10.5").unwrap()))
        );
        assert_eq!(stats.columns[2].null_count, 1);
        assert_eq!(stats.columns[2].min, Some(Value::Boolean(false)));
        assert_eq!(stats.columns[2].max, Some(Value::Boolean(true)));

        // The cache returns an equivalent summary on later calls.
        let again = catalog.table_statistics("sales").unwrap().unwrap();
        assert_eq!(again, stats);
        assert!(catalog.table_statistics("nope").is_err());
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

    #[test]
    fn open_file_supports_csv_and_gzip_and_rejects_writes() {
        let dir = tempfile::tempdir().unwrap();
        let csv_path = dir.path().join("items.csv");
        std::fs::write(&csv_path, "id,name\n1,a\n2,b\n").unwrap();
        let catalog = CsvCatalog::open_file(&csv_path, CsvOptions::default()).unwrap();
        assert_eq!(catalog.table_names().unwrap(), vec!["items".to_string()]);
        let err = catalog.drop_table("items", false).unwrap_err();
        assert!(err.to_string().contains("read-only"), "{err}");

        let gz_path = dir.path().join("archive.csv.gz");
        std::fs::write(&gz_path, gzip_bytes("k,v\nx,10\n")).unwrap();
        let gz_catalog = CsvCatalog::open_file(&gz_path, CsvOptions::default()).unwrap();
        assert_eq!(
            gz_catalog.table_names().unwrap(),
            vec!["archive".to_string()]
        );

        let txt_path = dir.path().join("notes.txt");
        std::fs::write(&txt_path, "not csv").unwrap();
        assert!(CsvCatalog::open_file(&txt_path, CsvOptions::default()).is_err());
    }

    #[test]
    fn external_drop_tombstone_and_copy_onto_persist() {
        let dir = tempfile::tempdir().unwrap();
        let catalog = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();
        assert!(catalog.base_table_names().is_empty());
        catalog.drop_external_table("ext").unwrap();
        assert!(catalog.is_dropped("ext").unwrap());

        let reopened = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();
        assert!(reopened.is_dropped("ext").unwrap());

        let extra_csv = dir.path().join("extra.csv");
        std::fs::write(&extra_csv, "id,name\n3,c\n").unwrap();
        let schema = Schema::new(vec![
            Field::qualified("ext", "id", DataType::Int64, true),
            Field::qualified("ext", "name", DataType::Utf8, true),
        ]);
        let base_rows = vec![vec![Value::Int64(1), Value::Utf8("a".to_string())]];
        let loaded = reopened
            .copy_from_csv_onto("ext", &schema, base_rows, None, &extra_csv, b',', true)
            .unwrap();
        assert_eq!(loaded, 1);
        assert!(!reopened.is_dropped("ext").unwrap());
        assert!(reopened.has_table("ext").unwrap());
    }
}
