//! sqlson is an embeddable SQL query engine that runs directly over a
//! directory of CSV files or a directory of Parquet files.
//!
//! There is no server and no loading step: [`Engine::open`] inspects a CSV
//! directory, including gzip-compressed files and multi-file table
//! directories, infers a schema per table, and queries read plain CSV files
//! through memory maps, falling back to in-memory buffers when mapping fails;
//! `.csv.gz` files are decompressed into memory when opened.
//! [`Engine::open_parquet`] opens a directory of `.parquet` files instead and
//! reads schemas from the Parquet metadata.
//!
//! Write statements (`CREATE TABLE AS`, `INSERT`, `COPY`, `DROP TABLE`) update
//! durable internal tables under `.sqlson` while root CSV files remain
//! untouched, and [`Engine::snapshot`] captures an immutable read version for
//! consistent queries. Parquet engines are read-only and reject writes.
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

use std::path::{Path, PathBuf};
use std::sync::Arc;

pub use sqlson_executor::ExecutionConfig;
use sqlson_executor::{Executor, collect_batches};
use sqlson_parser::{Statement, parse_sql, parse_statement};
use sqlson_planner::{PhysicalPlan, PlannedStatement, plan, plan_statement};
use sqlson_storage::CsvCatalog;
use sqlson_types::{Batch, BatchStream, Catalog, Result, Schema};

pub use sqlson_parquet::ParquetCatalog;
pub use sqlson_storage::{CsvOptions, ReadMode, TypeOverrides};
pub use sqlson_types::{
    BATCH_SIZE, DECIMAL_MAX_PRECISION, DECIMAL_MAX_SCALE, DataType, Date, Decimal, Error,
    Timestamp, Value,
};

/// Entry point for embedding sqlson.
///
/// An engine owns a catalog over one directory, runs queries against pinned
/// read snapshots and commits write statements to durable internal tables when
/// the underlying catalog is mutable.
#[derive(Clone)]
pub struct Engine {
    catalog: Arc<dyn Catalog>,
    csv_catalog: Option<Arc<CsvCatalog>>,
    directory: PathBuf,
    config: ExecutionConfig,
}

/// An immutable read snapshot of a catalog at one committed version.
///
/// Queries executed through a snapshot keep seeing the same tables and data
/// while other queries or writes commit new versions. Snapshots of read-only
/// catalogs such as Parquet simply pin the immutable catalog and report version
/// zero.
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
    /// Opens a CSV `directory` with default CSV options.
    pub fn open(directory: impl AsRef<Path>) -> Result<Self> {
        Self::open_with(directory, CsvOptions::default())
    }

    /// Opens `directory` with explicit CSV options, such as type overrides,
    /// null markers, a delimiter, headerless mode or buffered reads.
    pub fn open_with(directory: impl AsRef<Path>, options: CsvOptions) -> Result<Self> {
        let directory = directory.as_ref().to_path_buf();
        let csv_catalog = Arc::new(CsvCatalog::open(&directory, options)?);
        let catalog: Arc<dyn Catalog> = Arc::clone(&csv_catalog) as Arc<dyn Catalog>;
        Ok(Self {
            catalog,
            csv_catalog: Some(csv_catalog),
            directory,
            config: ExecutionConfig::default(),
        })
    }

    /// Opens a `directory` of `.parquet` files as Parquet tables.
    ///
    /// The file stem becomes the table name; schemas and nullability come from
    /// the Parquet metadata. See [`ParquetCatalog`] for the supported type
    /// mapping. Parquet catalogs are read-only.
    pub fn open_parquet(directory: impl AsRef<Path>) -> Result<Self> {
        let directory = directory.as_ref().to_path_buf();
        let parquet = Arc::new(ParquetCatalog::open(&directory)?);
        let catalog: Arc<dyn Catalog> = Arc::clone(&parquet) as Arc<dyn Catalog>;
        Ok(Self {
            catalog,
            csv_catalog: None,
            directory,
            config: ExecutionConfig::default(),
        })
    }

    /// Runs queries on `workers` worker threads (at least one).
    ///
    /// One worker runs every operator serially. The default is one worker
    /// per available CPU; see [`ExecutionConfig`] for the guarantees that
    /// hold for any worker count.
    #[must_use]
    pub fn with_workers(mut self, workers: usize) -> Self {
        self.config = ExecutionConfig::default().with_workers(workers);
        self
    }

    /// The worker configuration queries run with.
    #[must_use]
    pub fn execution_config(&self) -> ExecutionConfig {
        self.config
    }

    /// Names of every table currently visible, sorted.
    pub fn table_names(&self) -> Result<Vec<String>> {
        self.catalog.table_names()
    }

    /// Schema of one table, including the table name as field relation.
    pub fn table_schema(&self, table: &str) -> Result<Arc<Schema>> {
        self.catalog.table_schema(table)
    }

    /// Captures an immutable read snapshot of the current committed state.
    pub fn snapshot(&self) -> Result<Snapshot> {
        match &self.csv_catalog {
            Some(csv_catalog) => {
                let snapshot = csv_catalog.snapshot()?;
                let version = snapshot.version();
                Ok(Snapshot {
                    catalog: Arc::new(snapshot),
                    version,
                    config: self.config,
                })
            }
            None => Ok(Snapshot {
                catalog: Arc::clone(&self.catalog),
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
                let mut stream = executor.execute(&plan)?;
                let batches = collect_batches(stream.as_mut())?;
                Ok(ExecutionResult::Query(QueryResult { schema, batches }))
            }
            other => {
                let planned = plan_statement(&other, snapshot.catalog.as_ref())?;
                let read_catalog = snapshot.catalog;
                let write_catalog = Arc::clone(&self.catalog);
                let executor = Executor::with_write_catalog(read_catalog, write_catalog)
                    .with_config(snapshot.config);
                let rows_affected = executor.execute_write(&planned)?;
                Ok(ExecutionResult::Write { rows_affected })
            }
        }
    }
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
        let (schema, mut stream) = self.query_stream(sql)?;
        let batches = collect_batches(stream.as_mut())?;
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
