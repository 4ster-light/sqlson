//! Composite mixed-format directory catalog and empty catalog.

#[cfg(feature = "parquet")]
use std::collections::{BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

#[cfg(feature = "parquet")]
use sqlson_parquet::ParquetCatalog;
use sqlson_storage::{CatalogSnapshot, CsvCatalog, CsvOptions};
use sqlson_types::{
    BatchStream, Catalog, Error, Result, ScanMorselSource, ScanRequest, Schema, TableStatistics,
    Value,
};

/// A composite catalog that exposes CSV, `.csv.gz` and Parquet tables from the
/// same directory, with durable `.sqlson` write mode layered over both.
///
/// Resolution order for any table name is:
/// 1. Tables present in the CSV/written catalog (root CSVs or `.sqlson`
///    written tables, including writes that shadow a root Parquet table).
/// 2. Durable drop tombstones in `.sqlson` (hiding a dropped root Parquet
///    table).
/// 3. Read-only root Parquet tables (single files or multi-file directories).
///
/// Duplicate root table stems across CSV and Parquet sources are rejected on
/// open.
#[derive(Debug, Clone)]
pub struct DirectoryCatalog {
    root: PathBuf,
    csv: Arc<CsvCatalog>,
    #[cfg(feature = "parquet")]
    parquet: Arc<ParquetCatalog>,
    #[cfg(feature = "parquet")]
    parquet_names: BTreeSet<String>,
    write_lock: Arc<Mutex<()>>,
}

/// An immutable read snapshot of a [`DirectoryCatalog`] at one committed
/// version.
#[derive(Debug, Clone)]
pub struct DirectorySnapshot {
    csv: CatalogSnapshot,
    #[cfg(feature = "parquet")]
    parquet: Arc<ParquetCatalog>,
    #[cfg(feature = "parquet")]
    parquet_names: BTreeSet<String>,
}

impl DirectorySnapshot {
    /// Committed version (WAL LSN) captured by this snapshot.
    #[must_use]
    pub fn version(&self) -> u64 {
        self.csv.version()
    }

    #[cfg(feature = "parquet")]
    fn visible_names(&self) -> Result<Vec<String>> {
        let mut names: BTreeSet<String> = self.csv.table_names()?.into_iter().collect();
        for name in &self.parquet_names {
            if !self.csv.is_dropped(name) {
                names.insert(name.clone());
            }
        }
        Ok(names.into_iter().collect())
    }

    #[cfg(feature = "parquet")]
    fn unknown_table(&self, table: &str) -> Result<Error> {
        let names = self.visible_names()?;
        Ok(format_unknown_table(table, &names))
    }

    #[cfg(feature = "parquet")]
    fn route(&self, table: &str) -> Result<Source> {
        if self.csv.has_table(table) {
            Ok(Source::Csv)
        } else if !self.csv.is_dropped(table) && self.parquet_names.contains(table) {
            Ok(Source::Parquet)
        } else {
            Err(self.unknown_table(table)?)
        }
    }
}

#[cfg(feature = "parquet")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Source {
    Csv,
    Parquet,
}

impl DirectoryCatalog {
    /// Opens `root`, discovering CSV (`.csv`, `.csv.gz`, multi-file CSV
    /// directories), Parquet (`.parquet`, multi-file Parquet directories when
    /// the `parquet` feature is enabled) and `.sqlson` written tables together.
    ///
    /// Rejects directories where the same root table name appears as both a
    /// CSV source and a Parquet source (including a subdirectory containing
    /// both formats).
    pub fn open(root: impl Into<PathBuf>, options: CsvOptions) -> Result<Self> {
        Self::open_internal(root.into(), options, false)
    }

    /// Opens `root` in read-only mode, recovering committed `.sqlson` state in
    /// memory without truncating or modifying any files on disk.
    pub fn open_read_only(root: impl Into<PathBuf>, options: CsvOptions) -> Result<Self> {
        Self::open_internal(root.into(), options, true)
    }

    /// True when this catalog rejects writes and avoids mutating `.sqlson`.
    #[must_use]
    pub fn is_read_only(&self) -> bool {
        self.csv.is_read_only()
    }

    fn ensure_writable(&self) -> Result<()> {
        if self.csv.is_read_only() {
            Err(Error::unsupported(
                "this catalog is read-only; write statements are disabled".to_string(),
            ))
        } else {
            Ok(())
        }
    }

    fn open_internal(root: PathBuf, options: CsvOptions, read_only: bool) -> Result<Self> {
        let csv = Arc::new(if read_only {
            CsvCatalog::open_read_only(&root, options)?
        } else {
            CsvCatalog::open(&root, options)?
        });

        #[cfg(feature = "parquet")]
        {
            let parquet = Arc::new(ParquetCatalog::open(&root)?);

            let csv_bases: HashSet<String> = csv.base_table_names().into_iter().collect();
            let parquet_names: BTreeSet<String> = parquet.table_names()?.into_iter().collect();
            for name in &parquet_names {
                if csv_bases.contains(name) {
                    return Err(Error::semantic(format!(
                        "duplicate table name '{name}' across CSV and Parquet sources in '{}'",
                        root.display()
                    )));
                }
            }

            Ok(Self {
                root,
                csv,
                parquet,
                parquet_names,
                write_lock: Arc::new(Mutex::new(())),
            })
        }

        #[cfg(not(feature = "parquet"))]
        Ok(Self {
            root,
            csv,
            write_lock: Arc::new(Mutex::new(())),
        })
    }

    fn lock_write(&self) -> Result<MutexGuard<'_, ()>> {
        self.write_lock
            .lock()
            .map_err(|_| Error::Internal("directory catalog write lock was poisoned".to_string()))
    }

    /// Directory this catalog was opened from.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Captures an immutable read snapshot of the current committed state.
    pub fn snapshot(&self) -> Result<DirectorySnapshot> {
        Ok(DirectorySnapshot {
            csv: self.csv.snapshot()?,
            #[cfg(feature = "parquet")]
            parquet: Arc::clone(&self.parquet),
            #[cfg(feature = "parquet")]
            parquet_names: self.parquet_names.clone(),
        })
    }

    #[cfg(feature = "parquet")]
    fn visible_names(&self) -> Result<Vec<String>> {
        let mut names: BTreeSet<String> = self.csv.table_names()?.into_iter().collect();
        for name in &self.parquet_names {
            if !self.csv.is_dropped(name)? {
                names.insert(name.clone());
            }
        }
        Ok(names.into_iter().collect())
    }

    #[cfg(feature = "parquet")]
    fn unknown_table(&self, table: &str) -> Result<Error> {
        let names = self.visible_names()?;
        Ok(format_unknown_table(table, &names))
    }

    #[cfg(feature = "parquet")]
    fn route(&self, table: &str) -> Result<Source> {
        if self.csv.has_table(table)? {
            Ok(Source::Csv)
        } else if !self.csv.is_dropped(table)? && self.parquet_names.contains(table) {
            Ok(Source::Parquet)
        } else {
            Err(self.unknown_table(table)?)
        }
    }

    #[cfg(feature = "parquet")]
    fn has_active_table(&self, table: &str) -> Result<bool> {
        Ok(self.csv.has_table(table)?
            || (!self.csv.is_dropped(table)? && self.parquet_names.contains(table)))
    }

    #[cfg(feature = "parquet")]
    fn materialize_parquet(&self, table: &str) -> Result<(Arc<Schema>, Vec<Vec<Value>>)> {
        let schema = self.parquet.table_schema(table)?;
        let projection: Vec<usize> = (0..schema.len()).collect();
        let stream = self.parquet.scan(table, &projection)?;
        let mut rows = Vec::new();
        for batch in stream {
            let batch = batch?;
            rows.extend(batch.rows());
        }
        Ok((schema, rows))
    }
}

#[cfg(feature = "parquet")]
impl Catalog for DirectorySnapshot {
    fn table_schema(&self, table: &str) -> Result<Arc<Schema>> {
        match self.route(table)? {
            Source::Csv => self.csv.table_schema(table),
            Source::Parquet => self.parquet.table_schema(table),
        }
    }

    fn table_names(&self) -> Result<Vec<String>> {
        self.visible_names()
    }

    fn scan(&self, table: &str, projection: &[usize]) -> Result<Box<dyn BatchStream>> {
        match self.route(table)? {
            Source::Csv => self.csv.scan(table, projection),
            Source::Parquet => self.parquet.scan(table, projection),
        }
    }

    fn scan_with(&self, table: &str, request: &ScanRequest) -> Result<Box<dyn BatchStream>> {
        match self.route(table)? {
            Source::Csv => self.csv.scan_with(table, request),
            Source::Parquet => self.parquet.scan_with(table, request),
        }
    }

    fn scan_morsels(
        &self,
        table: &str,
        request: &ScanRequest,
    ) -> Result<Option<Box<dyn ScanMorselSource>>> {
        match self.route(table)? {
            Source::Csv => self.csv.scan_morsels(table, request),
            Source::Parquet => self.parquet.scan_morsels(table, request),
        }
    }

    fn supports_scan_pushdown(&self) -> bool {
        true
    }

    fn table_statistics(&self, table: &str) -> Result<Option<TableStatistics>> {
        match self.route(table)? {
            Source::Csv => self.csv.table_statistics(table),
            Source::Parquet => self.parquet.table_statistics(table),
        }
    }
}

#[cfg(not(feature = "parquet"))]
impl Catalog for DirectorySnapshot {
    fn table_schema(&self, table: &str) -> Result<Arc<Schema>> {
        self.csv.table_schema(table)
    }

    fn table_names(&self) -> Result<Vec<String>> {
        self.csv.table_names()
    }

    fn scan(&self, table: &str, projection: &[usize]) -> Result<Box<dyn BatchStream>> {
        self.csv.scan(table, projection)
    }

    fn scan_with(&self, table: &str, request: &ScanRequest) -> Result<Box<dyn BatchStream>> {
        self.csv.scan_with(table, request)
    }

    fn scan_morsels(
        &self,
        table: &str,
        request: &ScanRequest,
    ) -> Result<Option<Box<dyn ScanMorselSource>>> {
        self.csv.scan_morsels(table, request)
    }

    fn supports_scan_pushdown(&self) -> bool {
        true
    }

    fn table_statistics(&self, table: &str) -> Result<Option<TableStatistics>> {
        self.csv.table_statistics(table)
    }
}

#[cfg(feature = "parquet")]
impl Catalog for DirectoryCatalog {
    fn table_schema(&self, table: &str) -> Result<Arc<Schema>> {
        match self.route(table)? {
            Source::Csv => self.csv.table_schema(table),
            Source::Parquet => self.parquet.table_schema(table),
        }
    }

    fn table_names(&self) -> Result<Vec<String>> {
        self.visible_names()
    }

    fn scan(&self, table: &str, projection: &[usize]) -> Result<Box<dyn BatchStream>> {
        match self.route(table)? {
            Source::Csv => self.csv.scan(table, projection),
            Source::Parquet => self.parquet.scan(table, projection),
        }
    }

    fn scan_with(&self, table: &str, request: &ScanRequest) -> Result<Box<dyn BatchStream>> {
        match self.route(table)? {
            Source::Csv => self.csv.scan_with(table, request),
            Source::Parquet => self.parquet.scan_with(table, request),
        }
    }

    fn scan_morsels(
        &self,
        table: &str,
        request: &ScanRequest,
    ) -> Result<Option<Box<dyn ScanMorselSource>>> {
        match self.route(table)? {
            Source::Csv => self.csv.scan_morsels(table, request),
            Source::Parquet => self.parquet.scan_morsels(table, request),
        }
    }

    fn supports_scan_pushdown(&self) -> bool {
        true
    }

    fn table_statistics(&self, table: &str) -> Result<Option<TableStatistics>> {
        match self.route(table)? {
            Source::Csv => self.csv.table_statistics(table),
            Source::Parquet => self.parquet.table_statistics(table),
        }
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
        if self.has_active_table(name)? {
            if if_not_exists {
                return Ok(0);
            }
            return Err(Error::semantic(format!("table '{name}' already exists")));
        }
        self.csv.create_table(name, schema, rows, if_not_exists)
    }

    fn insert_rows(&self, table: &str, rows: Vec<Vec<Value>>) -> Result<usize> {
        self.ensure_writable()?;
        let _guard = self.lock_write()?;
        match self.route(table)? {
            Source::Csv => self.csv.insert_rows(table, rows),
            Source::Parquet => {
                if rows.is_empty() {
                    return Ok(0);
                }
                let inserted = rows.len();
                let (schema, mut all_rows) = self.materialize_parquet(table)?;
                all_rows.extend(rows);
                self.csv.create_table(table, &schema, all_rows, false)?;
                Ok(inserted)
            }
        }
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
        if self.csv.has_table(table)? {
            self.csv
                .copy_from_csv(table, columns, path, delimiter, header)
        } else if !self.csv.is_dropped(table)? && self.parquet_names.contains(table) {
            let (schema, base_rows) = self.materialize_parquet(table)?;
            self.csv
                .copy_from_csv_onto(table, &schema, base_rows, columns, path, delimiter, header)
        } else {
            self.csv
                .copy_from_csv(table, columns, path, delimiter, header)
        }
    }

    fn drop_table(&self, table: &str, if_exists: bool) -> Result<()> {
        self.ensure_writable()?;
        let _guard = self.lock_write()?;
        if self.csv.has_table(table)? {
            self.csv.drop_table(table, if_exists)
        } else if !self.csv.is_dropped(table)? && self.parquet_names.contains(table) {
            self.csv.drop_external_table(table)
        } else if if_exists {
            Ok(())
        } else {
            Err(self.unknown_table(table)?)
        }
    }
}

#[cfg(not(feature = "parquet"))]
impl Catalog for DirectoryCatalog {
    fn table_schema(&self, table: &str) -> Result<Arc<Schema>> {
        self.csv.table_schema(table)
    }

    fn table_names(&self) -> Result<Vec<String>> {
        self.csv.table_names()
    }

    fn scan(&self, table: &str, projection: &[usize]) -> Result<Box<dyn BatchStream>> {
        self.csv.scan(table, projection)
    }

    fn scan_with(&self, table: &str, request: &ScanRequest) -> Result<Box<dyn BatchStream>> {
        self.csv.scan_with(table, request)
    }

    fn scan_morsels(
        &self,
        table: &str,
        request: &ScanRequest,
    ) -> Result<Option<Box<dyn ScanMorselSource>>> {
        self.csv.scan_morsels(table, request)
    }

    fn supports_scan_pushdown(&self) -> bool {
        true
    }

    fn table_statistics(&self, table: &str) -> Result<Option<TableStatistics>> {
        self.csv.table_statistics(table)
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
        self.csv.create_table(name, schema, rows, if_not_exists)
    }

    fn insert_rows(&self, table: &str, rows: Vec<Vec<Value>>) -> Result<usize> {
        self.ensure_writable()?;
        let _guard = self.lock_write()?;
        self.csv.insert_rows(table, rows)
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
        self.csv
            .copy_from_csv(table, columns, path, delimiter, header)
    }

    fn drop_table(&self, table: &str, if_exists: bool) -> Result<()> {
        self.ensure_writable()?;
        let _guard = self.lock_write()?;
        self.csv.drop_table(table, if_exists)
    }
}

/// An empty, read-only catalog used for `FROM`-less queries without touching
/// the filesystem.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct EmptyCatalog;

impl Catalog for EmptyCatalog {
    fn table_schema(&self, table: &str) -> Result<Arc<Schema>> {
        Err(format_unknown_table(table, &[]))
    }

    fn table_names(&self) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    fn scan(&self, table: &str, _projection: &[usize]) -> Result<Box<dyn BatchStream>> {
        Err(format_unknown_table(table, &[]))
    }
}

fn format_unknown_table(table: &str, known: &[String]) -> Error {
    let known = if known.is_empty() {
        "none".to_string()
    } else {
        known.join(", ")
    };
    Error::semantic(format!("unknown table '{table}'; known tables: {known}"))
}
