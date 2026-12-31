//! sqlson is a pure-Rust embeddable SQL query engine that runs directly over
//! directories (or single files) of CSV (and optional Parquet) data.
//!
//! There is no server and no loading step: [`Engine::open`] inspects a
//! directory and discovers `.csv`, `.csv.gz` (and `.parquet` when the default
//! `parquet` Cargo feature is enabled) files and multi-file table directories
//! together, or opens a single file directly (read-only, named after its stem).
//! `Engine::open_parquet` (behind the `parquet` feature) opens a Parquet-only
//! directory or single `.parquet` file, and [`Engine::open_empty`] creates an
//! empty in-memory engine for `FROM`-less queries.
//!
//! Disable default Cargo features (`default-features = false`) to embed the
//! CSV engine without Apache Arrow or Parquet dependencies.
//!
//! Write statements (`CREATE TABLE AS`, `INSERT`, `COPY`, `DROP TABLE`) update
//! durable internal tables under `.sqlson` while root CSV and Parquet files
//! remain untouched, and [`Engine::snapshot`] captures an immutable read
//! version for consistent queries. Single-file, Parquet-only and empty engines
//! are read-only and reject catalog writes.
//!
//! ```no_run
//! use sqlson::Engine;
//!
//! let engine = Engine::open("examples/sales")?;
//! let result = engine.query(
//!     "SELECT region, sum(amount) AS total FROM sales GROUP BY region ORDER BY total DESC",
//! )?;
//! for row in result.rows() {
//!     println!("{row:?}");
//! }
//! # Ok::<(), sqlson::Error>(())
//! ```

#![deny(missing_docs)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

mod catalog;

#[cfg(feature = "parquet")]
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

pub use catalog::DirectoryCatalog;
pub use sqlson_executor::ExecutionConfig;
use sqlson_executor::Executor;
#[cfg(feature = "parquet")]
pub use sqlson_parquet::{ParquetCatalog, parquet_table_name};
use sqlson_parser::{CopyFormat, Statement, parse_sql, parse_statement};
pub use sqlson_planner::PlannedStatement;
use sqlson_planner::{PhysicalPlan, plan, plan_statement};
pub use sqlson_storage::{
    CsvCatalog, CsvOptions, DEFAULT_MAX_DECOMPRESSED_BYTES, ReadMode, TypeOverrides,
};
#[cfg(feature = "parquet")]
use sqlson_types::Field;
pub use sqlson_types::{
    BATCH_SIZE, BatchStream, DECIMAL_MAX_PRECISION, DECIMAL_MAX_SCALE, DataType, Date, Decimal,
    Error, Location, Schema, Timestamp, Value, validate_csv_delimiter,
};
use sqlson_types::{Batch, Catalog, Result};

use crate::catalog::EmptyCatalog;

#[derive(Clone)]
enum EngineCatalog {
    Directory(Arc<DirectoryCatalog>),
    ReadOnly(Arc<dyn Catalog>),
}

impl EngineCatalog {
    fn as_dyn(&self) -> Arc<dyn Catalog> {
        match self {
            Self::Directory(catalog) => Arc::clone(catalog) as Arc<dyn Catalog>,
            Self::ReadOnly(catalog) => Arc::clone(catalog),
        }
    }

    fn is_read_only(&self) -> bool {
        match self {
            Self::Directory(catalog) => catalog.is_read_only(),
            Self::ReadOnly(_) => true,
        }
    }
}

/// Controls which filesystem paths SQL `COPY FROM` and `COPY TO` may access.
///
/// The default is [`CopyPolicy::AllowAll`] for local CLI and trusted embedding
/// use. Applications or agents running untrusted SQL should select
/// [`CopyPolicy::Disabled`] or [`CopyPolicy::ConfinedTo`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum CopyPolicy {
    /// Allow `COPY` to read or write any path permitted by the OS.
    #[default]
    AllowAll,
    /// Reject all `COPY FROM` and `COPY TO` statements.
    Disabled,
    /// Restrict `COPY` paths to files located inside this directory (resolved
    /// canonically so `..` segments and symlinks cannot escape).
    ConfinedTo(PathBuf),
}

impl CopyPolicy {
    fn check(&self, path: &Path, is_write: bool) -> Result<()> {
        match self {
            Self::AllowAll => Ok(()),
            Self::Disabled => Err(Error::unsupported(
                "COPY is disabled by engine policy".to_string(),
            )),
            Self::ConfinedTo(root) => {
                let canonical_root =
                    fs::canonicalize(root).map_err(|error| Error::io(root, error))?;
                let candidate = if path.is_absolute() {
                    path.to_path_buf()
                } else {
                    canonical_root.join(path)
                };
                let resolved = if is_write {
                    let parent = candidate
                        .parent()
                        .filter(|parent| !parent.as_os_str().is_empty())
                        .unwrap_or(&canonical_root);
                    let file_name = candidate.file_name().ok_or_else(|| {
                        Error::semantic(format!("COPY path '{}' has no file name", path.display()))
                    })?;
                    fs::canonicalize(parent)
                        .map_err(|error| Error::io(parent, error))?
                        .join(file_name)
                } else {
                    fs::canonicalize(&candidate).map_err(|error| Error::io(&candidate, error))?
                };
                if resolved.starts_with(&canonical_root) {
                    Ok(())
                } else {
                    Err(Error::unsupported(format!(
                        "COPY path '{}' escapes allowed directory '{}'",
                        path.display(),
                        root.display()
                    )))
                }
            }
        }
    }
}

/// Entry point for embedding sqlson.
///
/// An engine owns a catalog over one directory (or single file), runs queries
/// against pinned read snapshots and commits write statements to durable
/// internal tables when the underlying catalog is mutable.
#[derive(Clone)]
pub struct Engine {
    catalog: EngineCatalog,
    directory: PathBuf,
    config: ExecutionConfig,
    copy_policy: CopyPolicy,
    read_only: bool,
}

/// An immutable read snapshot of a catalog at one committed version.
///
/// Queries executed through a snapshot keep seeing the same tables and data
/// while other queries or writes commit new versions. Snapshots of read-only
/// catalogs such as Parquet or single-file engines pin the immutable catalog
/// and report version zero.
#[derive(Clone)]
pub struct Snapshot {
    catalog: Arc<dyn Catalog>,
    version: u64,
    config: ExecutionConfig,
}

impl std::fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Snapshot")
            .field("version", &self.version)
            .finish_non_exhaustive()
    }
}

/// Outcome of running one SQL statement.
#[derive(Debug, Clone)]
pub enum ExecutionResult {
    /// A `SELECT` query and its materialized result.
    Query(QueryResult),
    /// A write statement and the number of rows it affected.
    Write {
        /// Rows inserted, loaded, exported or otherwise affected.
        rows_affected: usize,
    },
}

/// Outcome of running one SQL statement in streaming mode.
pub enum StreamExecutionResult {
    /// A `SELECT` query with its output schema and streaming batch iterator.
    Query {
        /// Output schema.
        schema: Arc<Schema>,
        /// Streaming batch iterator.
        stream: Box<dyn BatchStream>,
    },
    /// A write statement and the number of rows it affected.
    Write {
        /// Rows inserted, loaded, exported or otherwise affected.
        rows_affected: usize,
    },
}

impl std::fmt::Debug for StreamExecutionResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Query { schema, .. } => f
                .debug_struct("Query")
                .field("schema", schema)
                .finish_non_exhaustive(),
            Self::Write { rows_affected } => f
                .debug_struct("Write")
                .field("rows_affected", rows_affected)
                .finish(),
        }
    }
}

impl ExecutionResult {
    /// Returns the query result for `SELECT`, or `None` for a write.
    #[must_use]
    pub fn into_query_result(self) -> Option<QueryResult> {
        match self {
            Self::Query(result) => Some(result),
            Self::Write { .. } => None,
        }
    }
}

impl Engine {
    /// Opens a directory (mixed CSV and Parquet) or a single `.csv`, `.csv.gz`
    /// or `.parquet` file with default CSV options.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with(path, CsvOptions::default())
    }

    /// Opens a directory (mixed CSV and Parquet) or a single `.csv`, `.csv.gz`
    /// or `.parquet` file with explicit CSV options.
    ///
    /// Directories support durable `.sqlson` write mode over both CSV and
    /// Parquet root tables. Single-file opens are read-only and name the table
    /// after the file stem.
    pub fn open_with(path: impl AsRef<Path>, options: CsvOptions) -> Result<Self> {
        Self::open_internal(path.as_ref().to_path_buf(), options, false)
    }

    /// Opens a directory or single file in read-only mode with default CSV
    /// options, rejecting catalog write statements and avoiding `.sqlson`
    /// mutations (including WAL truncation).
    pub fn open_read_only(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_read_only_with(path, CsvOptions::default())
    }

    /// Opens a directory or single file in read-only mode with explicit CSV
    /// options.
    pub fn open_read_only_with(path: impl AsRef<Path>, options: CsvOptions) -> Result<Self> {
        Self::open_internal(path.as_ref().to_path_buf(), options, true)
    }

    fn open_internal(path: PathBuf, options: CsvOptions, read_only: bool) -> Result<Self> {
        let metadata = fs::metadata(&path).map_err(|error| Error::io(&path, error))?;
        if metadata.is_dir() {
            let directory_catalog = Arc::new(if read_only {
                DirectoryCatalog::open_read_only(&path, options)?
            } else {
                DirectoryCatalog::open(&path, options)?
            });
            Ok(Self {
                catalog: EngineCatalog::Directory(directory_catalog),
                directory: path,
                config: ExecutionConfig::default(),
                copy_policy: CopyPolicy::default(),
                read_only,
            })
        } else if metadata.is_file() {
            if CsvCatalog::is_csv_file(&path) {
                let csv = Arc::new(CsvCatalog::open_file(&path, options)?);
                Ok(Self {
                    catalog: EngineCatalog::ReadOnly(csv as Arc<dyn Catalog>),
                    directory: path,
                    config: ExecutionConfig::default(),
                    copy_policy: CopyPolicy::default(),
                    read_only: true,
                })
            } else {
                #[cfg(feature = "parquet")]
                if sqlson_parquet::parquet_table_name(&path).is_some() {
                    let parquet = Arc::new(ParquetCatalog::open_file(&path)?);
                    return Ok(Self {
                        catalog: EngineCatalog::ReadOnly(parquet as Arc<dyn Catalog>),
                        directory: path,
                        config: ExecutionConfig::default(),
                        copy_policy: CopyPolicy::default(),
                        read_only: true,
                    });
                }

                #[cfg(not(feature = "parquet"))]
                if has_parquet_extension(&path) {
                    return Err(parquet_feature_disabled_error());
                }

                Err(Error::semantic(format!(
                    "unsupported file '{}'; expected a directory or a .csv, .csv.gz or .parquet file",
                    path.display()
                )))
            }
        } else {
            Err(Error::semantic(format!(
                "'{}' is neither a file nor a directory",
                path.display()
            )))
        }
    }

    /// Opens a Parquet-only directory (including multi-file Parquet table
    /// directories) or a single `.parquet` file.
    ///
    /// The file stem or directory name becomes the table name; schemas and
    /// nullability come from the Parquet metadata. See [`ParquetCatalog`] for
    /// the supported type mapping. Parquet-only engines are read-only.
    #[cfg(feature = "parquet")]
    pub fn open_parquet(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let metadata = fs::metadata(&path).map_err(|error| Error::io(&path, error))?;
        let parquet = if metadata.is_dir() {
            Arc::new(ParquetCatalog::open(&path)?)
        } else if metadata.is_file() {
            Arc::new(ParquetCatalog::open_file(&path)?)
        } else {
            return Err(Error::semantic(format!(
                "'{}' is neither a file nor a directory",
                path.display()
            )));
        };
        Ok(Self {
            catalog: EngineCatalog::ReadOnly(parquet as Arc<dyn Catalog>),
            directory: path,
            config: ExecutionConfig::default(),
            copy_policy: CopyPolicy::default(),
            read_only: true,
        })
    }

    /// Creates an empty, read-only in-memory engine for `FROM`-less queries
    /// without touching the filesystem.
    #[must_use]
    pub fn open_empty() -> Self {
        Self {
            catalog: EngineCatalog::ReadOnly(Arc::new(EmptyCatalog)),
            directory: PathBuf::new(),
            config: ExecutionConfig::default(),
            copy_policy: CopyPolicy::default(),
            read_only: true,
        }
    }

    /// Disables catalog write statements (`CREATE TABLE`, `INSERT`, `DROP TABLE`,
    /// and `COPY FROM`) on this engine handle.
    #[must_use]
    pub fn read_only(mut self) -> Self {
        self.read_only = true;
        self
    }

    /// True when catalog write statements are rejected by this engine.
    #[must_use]
    pub fn is_read_only(&self) -> bool {
        self.read_only || self.catalog.is_read_only()
    }

    /// Configures which filesystem paths SQL `COPY` statements may access.
    #[must_use]
    pub fn with_copy_policy(mut self, policy: CopyPolicy) -> Self {
        self.copy_policy = policy;
        self
    }

    /// Returns the active `COPY` path policy.
    #[must_use]
    pub fn copy_policy(&self) -> &CopyPolicy {
        &self.copy_policy
    }

    /// Replaces the execution configuration (workers and resource budgets).
    #[must_use]
    pub fn with_execution_config(mut self, config: ExecutionConfig) -> Self {
        self.config = config;
        self
    }

    /// Runs queries on `workers` worker threads (at least one).
    ///
    /// One worker runs every operator serially. The default is one worker
    /// per available CPU; see [`ExecutionConfig`] for the guarantees that
    /// hold for any worker count.
    #[must_use]
    pub fn with_workers(mut self, workers: usize) -> Self {
        self.config = self.config.with_workers(workers);
        self
    }

    /// Limits wall-clock execution time for each query.
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.config = self.config.with_timeout(timeout);
        self
    }

    /// Caps the maximum number of output rows a query may emit.
    #[must_use]
    pub fn with_max_output_rows(mut self, max_rows: usize) -> Self {
        self.config = self.config.with_max_output_rows(max_rows);
        self
    }

    /// Caps estimated operator and materialization memory in bytes.
    #[must_use]
    pub fn with_max_memory_bytes(mut self, max_bytes: usize) -> Self {
        self.config = self.config.with_max_memory_bytes(max_bytes);
        self
    }

    /// The worker configuration queries run with.
    #[must_use]
    pub fn execution_config(&self) -> ExecutionConfig {
        self.config
    }

    /// Names of every table currently visible, sorted.
    pub fn table_names(&self) -> Result<Vec<String>> {
        self.catalog.as_dyn().table_names()
    }

    /// Schema of one table, including the table name as field relation.
    pub fn table_schema(&self, table: &str) -> Result<Arc<Schema>> {
        self.catalog.as_dyn().table_schema(table)
    }

    /// Captures an immutable read snapshot of the current committed state.
    pub fn snapshot(&self) -> Result<Snapshot> {
        match &self.catalog {
            EngineCatalog::Directory(catalog) => {
                let snapshot = catalog.snapshot()?;
                let version = snapshot.version();
                Ok(Snapshot {
                    catalog: Arc::new(snapshot),
                    version,
                    config: self.config,
                })
            }
            EngineCatalog::ReadOnly(catalog) => Ok(Snapshot {
                catalog: Arc::clone(catalog),
                version: 0,
                config: self.config,
            }),
        }
    }

    /// Parses and plans a `SELECT` query without running it.
    pub fn plan(&self, sql: &str) -> Result<PhysicalPlan> {
        let snapshot = self.snapshot()?;
        let select = parse_sql(sql)?;
        plan(&select, snapshot.catalog.as_ref())
    }

    /// Parses and plans any statement, including write statements.
    pub fn plan_statement(&self, sql: &str) -> Result<PlannedStatement> {
        let snapshot = self.snapshot()?;
        let statement = parse_statement(sql)?;
        plan_statement(&statement, snapshot.catalog.as_ref())
    }

    /// Rendered plan, useful for `EXPLAIN`-style output.
    pub fn explain(&self, sql: &str) -> Result<String> {
        let snapshot = self.snapshot()?;
        let statement = parse_statement(sql)?;
        match statement {
            Statement::Select(select) => Ok(plan(&select, snapshot.catalog.as_ref())?.to_string()),
            other => Ok(plan_statement(&other, snapshot.catalog.as_ref())?.to_string()),
        }
    }

    /// Runs a `SELECT` or write statement.
    ///
    /// For write statements this returns an empty [`QueryResult`]; use
    /// [`Engine::execute`] when the affected row count is needed.
    pub fn query(&self, sql: &str) -> Result<QueryResult> {
        match self.execute(sql)? {
            ExecutionResult::Query(result) => Ok(result),
            ExecutionResult::Write { .. } => Ok(QueryResult {
                schema: Arc::new(Schema::empty()),
                batches: Vec::new(),
            }),
        }
    }

    /// Runs a `SELECT` query and returns its output schema with a batch stream.
    ///
    /// Write statements are rejected by this streaming interface; use
    /// [`Engine::execute`] or [`Engine::query`].
    pub fn query_stream(&self, sql: &str) -> Result<(Arc<Schema>, Box<dyn BatchStream>)> {
        let snapshot = self.snapshot()?;
        let statement = parse_statement(sql)?;
        match statement {
            Statement::Select(select) => {
                let plan = plan(&select, snapshot.catalog.as_ref())?;
                let schema = Arc::clone(plan.schema());
                let executor = Executor::new(snapshot.catalog).with_config(snapshot.config);
                let stream = executor.execute(&plan)?;
                Ok((schema, stream))
            }
            _ => Err(Error::semantic(
                "query_stream only supports SELECT statements; use execute for writes".to_string(),
            )),
        }
    }

    /// Runs one statement, committing writes atomically.
    pub fn execute(&self, sql: &str) -> Result<ExecutionResult> {
        let snapshot = self.snapshot()?;
        let statement = parse_statement(sql)?;
        match statement {
            Statement::Select(select) => {
                let read_catalog = Arc::clone(&snapshot.catalog);
                let plan = plan(&select, read_catalog.as_ref())?;
                let schema = Arc::clone(plan.schema());
                let executor = Executor::new(read_catalog).with_config(snapshot.config);
                let batches = executor.execute_collect(&plan)?;
                Ok(ExecutionResult::Query(QueryResult { schema, batches }))
            }
            other => {
                let rows_affected = self.execute_write_statement(snapshot, &other)?;
                Ok(ExecutionResult::Write { rows_affected })
            }
        }
    }

    /// Runs one statement in streaming mode so `SELECT` results can be
    /// consumed batch-by-batch without buffering the entire result in memory.
    pub fn execute_stream(&self, sql: &str) -> Result<StreamExecutionResult> {
        let snapshot = self.snapshot()?;
        let statement = parse_statement(sql)?;
        match statement {
            Statement::Select(select) => {
                let read_catalog = Arc::clone(&snapshot.catalog);
                let plan = plan(&select, read_catalog.as_ref())?;
                let schema = Arc::clone(plan.schema());
                let executor = Executor::new(read_catalog).with_config(snapshot.config);
                let stream = executor.execute(&plan)?;
                Ok(StreamExecutionResult::Query { schema, stream })
            }
            other => {
                let rows_affected = self.execute_write_statement(snapshot, &other)?;
                Ok(StreamExecutionResult::Write { rows_affected })
            }
        }
    }

    fn execute_write_statement(&self, snapshot: Snapshot, statement: &Statement) -> Result<usize> {
        let planned = plan_statement(statement, snapshot.catalog.as_ref())?;
        match &planned {
            PlannedStatement::CopyTo { path, .. } => {
                self.copy_policy.check(Path::new(path), true)?;
            }
            PlannedStatement::CopyFrom { path, .. } => {
                self.copy_policy.check(Path::new(path), false)?;
            }
            _ => {}
        }
        let mutates_catalog = !matches!(planned, PlannedStatement::CopyTo { .. });
        if mutates_catalog && self.is_read_only() {
            return Err(Error::unsupported(
                "engine is in read-only mode; write statements are disabled".to_string(),
            ));
        }
        match &planned {
            #[cfg(feature = "parquet")]
            PlannedStatement::CopyTo {
                plan,
                path,
                format: CopyFormat::Parquet,
                ..
            } => {
                let executor = Executor::new(snapshot.catalog).with_config(snapshot.config);
                let mut stream = executor.execute(plan)?;
                sqlson_parquet::write_parquet_file(Path::new(path), plan.schema(), stream.as_mut())
            }
            #[cfg(feature = "parquet")]
            PlannedStatement::CopyFrom {
                table,
                columns,
                path,
                format: CopyFormat::Parquet,
                ..
            } => {
                let write_catalog = self.catalog.as_dyn();
                copy_from_parquet(
                    write_catalog.as_ref(),
                    table,
                    columns.as_deref(),
                    Path::new(path),
                )
            }
            #[cfg(not(feature = "parquet"))]
            PlannedStatement::CopyTo {
                format: CopyFormat::Parquet,
                ..
            }
            | PlannedStatement::CopyFrom {
                format: CopyFormat::Parquet,
                ..
            } => Err(parquet_feature_disabled_error()),
            _ => {
                let read_catalog = snapshot.catalog;
                let write_catalog = self.catalog.as_dyn();
                let executor = Executor::with_write_catalog(read_catalog, write_catalog)
                    .with_config(snapshot.config);
                executor.execute_write(&planned)
            }
        }
    }
}

#[cfg(not(feature = "parquet"))]
fn has_parquet_extension(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("parquet"))
}

#[cfg(not(feature = "parquet"))]
fn parquet_feature_disabled_error() -> Error {
    Error::unsupported(
        "Parquet support is disabled; enable the 'parquet' feature on sqlson".to_string(),
    )
}

#[cfg(feature = "parquet")]
fn copy_from_parquet(
    catalog: &dyn Catalog,
    table: &str,
    columns: Option<&[String]>,
    path: &Path,
) -> Result<usize> {
    let (source_schema, source_rows) = sqlson_parquet::read_parquet_file(path)?;
    if let Ok(target_schema) = catalog.table_schema(table) {
        let mapping = resolve_parquet_copy_mapping(&target_schema, &source_schema, columns)?;
        let mut rows = Vec::with_capacity(source_rows.len());
        for source_row in source_rows {
            if source_row.len() != mapping.len() {
                return Err(Error::Internal(
                    "decoded Parquet row does not match source schema width".to_string(),
                ));
            }
            let mut target_row = vec![Value::Null; target_schema.len()];
            for (value, target_index) in source_row.into_iter().zip(&mapping) {
                if let Some(slot) = target_row.get_mut(*target_index) {
                    *slot = value;
                }
            }
            rows.push(target_row);
        }
        catalog.insert_rows(table, rows)
    } else {
        let target_names = match columns {
            Some(cols) => {
                validate_copy_columns(cols)?;
                if cols.len() != source_schema.len() {
                    return Err(Error::semantic(format!(
                        "COPY column list has {} column(s) but '{}' has {} column(s)",
                        cols.len(),
                        path.display(),
                        source_schema.len()
                    )));
                }
                cols.to_vec()
            }
            None => source_schema
                .fields()
                .iter()
                .map(|field| field.name.clone())
                .collect(),
        };
        let fields = target_names
            .into_iter()
            .zip(source_schema.fields())
            .map(|(name, field)| {
                let data_type = if field.data_type == DataType::Null {
                    DataType::Utf8
                } else {
                    field.data_type
                };
                Field::qualified(table, name, data_type, field.nullable)
            })
            .collect();
        let target_schema = Schema::new(fields);
        catalog.create_table(table, &target_schema, source_rows, false)
    }
}

#[cfg(feature = "parquet")]
fn resolve_parquet_copy_mapping(
    target_schema: &Schema,
    source_schema: &Schema,
    columns: Option<&[String]>,
) -> Result<Vec<usize>> {
    match columns {
        Some(cols) => {
            validate_copy_columns(cols)?;
            if cols.len() != source_schema.len() {
                return Err(Error::semantic(format!(
                    "Parquet file has {} column(s) but COPY column list has {} column(s)",
                    source_schema.len(),
                    cols.len()
                )));
            }
            cols.iter()
                .map(|name| target_schema.index_of(None, name))
                .collect()
        }
        None => {
            let mut mapping = Vec::with_capacity(source_schema.len());
            let mut seen = HashSet::new();
            for field in source_schema.fields() {
                let index = target_schema.index_of(None, &field.name)?;
                if !seen.insert(index) {
                    return Err(Error::semantic(format!(
                        "source column '{}' matches target column more than once",
                        field.name
                    )));
                }
                mapping.push(index);
            }
            Ok(mapping)
        }
    }
}

#[cfg(feature = "parquet")]
fn validate_copy_columns(columns: &[String]) -> Result<()> {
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

impl Snapshot {
    /// Committed version (WAL LSN) captured by this snapshot.
    #[must_use]
    pub fn version(&self) -> u64 {
        self.version
    }

    /// Worker configuration inherited from the engine that captured this
    /// snapshot.
    #[must_use]
    pub fn execution_config(&self) -> ExecutionConfig {
        self.config
    }

    /// Names of all tables visible in this snapshot, sorted.
    pub fn table_names(&self) -> Result<Vec<String>> {
        self.catalog.table_names()
    }

    /// Schema of one table visible in this snapshot.
    pub fn table_schema(&self, table: &str) -> Result<Arc<Schema>> {
        self.catalog.table_schema(table)
    }

    /// Parses and plans a `SELECT` query against this snapshot.
    pub fn plan(&self, sql: &str) -> Result<PhysicalPlan> {
        let select = parse_sql(sql)?;
        plan(&select, self.catalog.as_ref())
    }

    /// Runs a `SELECT` query against this snapshot.
    pub fn query(&self, sql: &str) -> Result<QueryResult> {
        let statement = parse_statement(sql)?;
        let Statement::Select(select) = statement else {
            return Err(Error::semantic(
                "snapshots are read-only; execute write statements on the engine".to_string(),
            ));
        };
        let plan = plan(&select, self.catalog.as_ref())?;
        let schema = Arc::clone(plan.schema());
        let executor = Executor::new(Arc::clone(&self.catalog)).with_config(self.config);
        let batches = executor.execute_collect(&plan)?;
        Ok(QueryResult { schema, batches })
    }

    /// Runs a `SELECT` query against this snapshot and returns a batch stream.
    pub fn query_stream(&self, sql: &str) -> Result<(Arc<Schema>, Box<dyn BatchStream>)> {
        let statement = parse_statement(sql)?;
        let Statement::Select(select) = statement else {
            return Err(Error::semantic(
                "snapshots are read-only; execute write statements on the engine".to_string(),
            ));
        };
        let plan = plan(&select, self.catalog.as_ref())?;
        let schema = Arc::clone(plan.schema());
        let executor = Executor::new(Arc::clone(&self.catalog)).with_config(self.config);
        let stream = executor.execute(&plan)?;
        Ok((schema, stream))
    }

    /// Rendered physical plan for a `SELECT` query against this snapshot.
    pub fn explain(&self, sql: &str) -> Result<String> {
        Ok(self.plan(sql)?.to_string())
    }
}

impl std::fmt::Debug for Engine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Engine")
            .field("directory", &self.directory)
            .finish_non_exhaustive()
    }
}

/// A fully materialized query result.
#[derive(Debug, Clone)]
pub struct QueryResult {
    schema: Arc<Schema>,
    batches: Vec<Batch>,
}

impl QueryResult {
    /// Output schema.
    #[must_use]
    pub fn schema(&self) -> &Schema {
        self.schema.as_ref()
    }

    /// Output column names, qualified where duplicate bare names would
    /// collide and made unique with `_2`, `_3`, ... suffixes if names still
    /// repeat.
    #[must_use]
    pub fn headers(&self) -> Vec<String> {
        self.schema.headers()
    }

    /// Total number of rows across all batches.
    #[must_use]
    pub fn num_rows(&self) -> usize {
        self.batches.iter().map(Batch::num_rows).sum()
    }

    /// The underlying batches, for columnar consumers.
    #[must_use]
    pub fn batches(&self) -> &[Batch] {
        &self.batches
    }

    /// Iterates over rows as owned values.
    pub fn rows(&self) -> impl Iterator<Item = Vec<Value>> + '_ {
        self.batches.iter().flat_map(Batch::rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn csv_directory_queries_work_with_or_without_parquet_feature() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("sales.csv"), "region,amount\nnorth,10.5\n").unwrap();

        let engine = Engine::open(dir.path()).unwrap();
        let result = engine.query("SELECT region, amount FROM sales").unwrap();
        let rows: Vec<Vec<Value>> = result.rows().collect();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Value::Utf8("north".to_string()));
        assert_eq!(rows[0][1], Value::Decimal(Decimal::parse("10.5").unwrap()));
    }

    #[cfg(not(feature = "parquet"))]
    #[test]
    fn parquet_operations_report_disabled_feature_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let parquet_file = dir.path().join("events.parquet");
        fs::write(&parquet_file, b"PAR1").unwrap();

        let open_err = Engine::open(&parquet_file).unwrap_err();
        assert!(
            matches!(open_err, Error::Unsupported(_)),
            "expected Unsupported error, got {open_err:?}"
        );
        assert!(open_err.to_string().contains("parquet"));

        fs::write(dir.path().join("sales.csv"), "id\n1\n").unwrap();
        let engine = Engine::open(dir.path()).unwrap();
        let out = dir.path().join("out.parquet");

        let copy_to_err = engine
            .execute(&format!(
                "COPY sales TO '{}' WITH (FORMAT PARQUET)",
                out.display()
            ))
            .unwrap_err();
        assert!(matches!(copy_to_err, Error::Unsupported(_)));

        let copy_from_err = engine
            .execute(&format!(
                "COPY imported FROM '{}' WITH (FORMAT PARQUET)",
                parquet_file.display()
            ))
            .unwrap_err();
        assert!(matches!(copy_from_err, Error::Unsupported(_)));
    }

    #[test]
    fn read_only_and_budget_builders_compose_and_stream() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            dir.path().join("sales.csv"),
            "region,amount\nnorth,10\nsouth,20\neast,30\n",
        )
        .unwrap();

        let engine = Engine::open_read_only(dir.path())
            .unwrap()
            .with_timeout(Duration::from_secs(5))
            .with_max_output_rows(2)
            .with_max_memory_bytes(1024 * 1024)
            .with_workers(1);
        assert!(engine.is_read_only());
        assert_eq!(engine.execution_config().workers(), 1);
        assert_eq!(engine.execution_config().max_output_rows(), Some(2));
        assert_eq!(
            engine.execution_config().timeout(),
            Some(Duration::from_secs(5))
        );

        let write_err = engine
            .execute("CREATE TABLE blocked AS SELECT * FROM sales")
            .unwrap_err();
        assert!(matches!(write_err, Error::Unsupported(_)));

        let row_cap_err = engine.query("SELECT * FROM sales").unwrap_err();
        assert!(matches!(row_cap_err, Error::ResourceLimit(_)));

        let StreamExecutionResult::Query { schema, mut stream } = engine
            .execute_stream("SELECT region FROM sales LIMIT 2")
            .unwrap()
        else {
            panic!("expected query stream");
        };
        assert_eq!(schema.headers(), vec!["region"]);
        let batch = stream.next().unwrap().unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert!(stream.next().is_none());
    }
}
