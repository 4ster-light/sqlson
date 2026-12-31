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

/// Default maximum decompressed size (512 MiB) for a `.csv.gz` file.
pub const DEFAULT_MAX_DECOMPRESSED_BYTES: u64 = 512 * 1024 * 1024;

/// Maximum UTF-8 byte length of a written table name (keeps hex-encoded
/// checkpoint filenames safely under 255-byte filesystem limits).
const MAX_TABLE_NAME_BYTES: usize = 100;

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
    /// Maximum decompressed byte size allowed when reading a `.csv.gz` file.
    pub max_decompressed_bytes: u64,
    /// Expose virtual `_file` (`utf8`) and `_line` (`int64`) lineage columns
    /// on every discovered CSV table (`false` by default).
    pub include_lineage: bool,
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
            max_decompressed_bytes: DEFAULT_MAX_DECOMPRESSED_BYTES,
            include_lineage: false,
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

    /// Sets the maximum decompressed byte size allowed for `.csv.gz` files.
    #[must_use]
    pub fn with_max_decompressed_bytes(mut self, bytes: u64) -> Self {
        self.max_decompressed_bytes = bytes.max(1);
        self
    }

    /// Enables or disables trailing `_file` (`utf8`) and `_line` (`int64`)
    /// lineage columns on discovered CSV tables.
    ///
    /// `_file` holds the backing file path matching CSV diagnostic errors, and
    /// `_line` holds the one-based starting line number of the record.
    #[must_use]
    pub fn with_lineage_columns(mut self, include: bool) -> Self {
        self.include_lineage = include;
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
        Self::open_internal(root.into(), options, false)
    }

    /// Opens every CSV file and multi-file table directory directly inside
    /// `root` in read-only mode, recovering committed `.sqlson` state in memory
    /// without truncating or modifying any files on disk.
    pub fn open_read_only(root: impl Into<PathBuf>, options: CsvOptions) -> Result<Self> {
        Self::open_internal(root.into(), options, true)
    }

    /// True when this catalog rejects writes and avoids mutating `.sqlson`.
    #[must_use]
    pub fn is_read_only(&self) -> bool {
        self.inner.read_only
    }

    fn open_internal(root: PathBuf, options: CsvOptions, read_only: bool) -> Result<Self> {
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
        } = recover(&root, &base_tables, read_only)?;
        let inner = Inner {
            root,
            base_tables: base_table_names,
            read_only,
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
        // The WAL record is already synced and authoritative; checkpoint
        // cleanup is best-effort so a post-commit I/O error never misreports
        // a committed drop as failed.
        let _ = persist::remove_table_file(&self.inner.root, table);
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
        // The WAL record is already synced and authoritative; checkpointing is
        // best-effort so a post-commit I/O error never misreports a committed
        // create as failed.
        let _ = persist::write_table_file(
            &self.inner.root,
            name,
            lsn,
            table.schema.as_ref(),
            row_count,
            table.rows(),
        );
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
        let _ = persist::write_table_file(
            &self.inner.root,
            table_name,
            lsn,
            table.schema.as_ref(),
            table.row_count(),
            table.rows(),
        );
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
                    infer::validate_header(path, 1, &source_header)?;
                    source_header
                }
            };
            let width = target_names.len();
            let mut types = vec![DataType::Null; width];
            for (line, fields) in &records {
                if fields.len() != width {
                    let column = if fields.len() < width {
                        fields.len() + 1
                    } else {
                        width + 1
                    };
                    return Err(Error::csv_at(
                        path,
                        *line,
                        column,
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
                        Error::csv_at(
                            path,
                            *line,
                            index + 1,
                            format!("column '{}': {error}", field.name),
                        )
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
        // The WAL record is already synced and authoritative; checkpoint
        // cleanup is best-effort so a post-commit I/O error never misreports
        // a committed drop as failed.
        let _ = persist::remove_table_file(&self.inner.root, table);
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
    if name.len() > MAX_TABLE_NAME_BYTES {
        return Err(Error::semantic(format!(
            "table name exceeds maximum length of {MAX_TABLE_NAME_BYTES} bytes"
        )));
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
            let column = if fields.len() < mapping.len() {
                fields.len() + 1
            } else {
                mapping.len() + 1
            };
            return Err(Error::csv_at(
                path,
                *line,
                column,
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
                return Err(Error::csv_at(
                    path,
                    *line,
                    source_index + 1,
                    format!("missing source field {}", source_index + 1),
                ));
            };
            let field = schema.field(*target_index).ok_or_else(|| {
                Error::Internal(format!(
                    "column index {target_index} is not in table '{table}'"
                ))
            })?;
            let value = Value::parse_scalar(text, field.data_type).map_err(|error| {
                Error::csv_at(
                    path,
                    *line,
                    source_index + 1,
                    format!("column '{}': {error}", field.name),
                )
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
    sqlson_types::validate_csv_delimiter(delimiter)?;
    let bytes = fs::read(path).map_err(|error| Error::io(path, error))?;
    let mut reader = RecordReader::new(&bytes, delimiter, path);
    let mut raw = Vec::new();
    let mut header_names = None;
    let mut records = Vec::new();
    let mut first = true;
    while reader.next_record(&mut raw)? {
        let line = reader.record_line();
        let mut fields = Vec::with_capacity(raw.len());
        for (index, field) in raw.iter().enumerate() {
            let text = decode_field(&bytes, *field)
                .map_err(|message| Error::csv_at(path, field.line, index + 1, message))?;
            if first && index == 0 {
                fields.push(text.trim_start_matches('\u{feff}').to_string());
            } else {
                fields.push(text.into_owned());
            }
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

fn recover(
    root: &Path,
    base_tables: &BTreeMap<String, Arc<Table>>,
    read_only: bool,
) -> Result<RecoveredState> {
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
    if !read_only && wal.total_len > wal.valid_len {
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
mod tests;
