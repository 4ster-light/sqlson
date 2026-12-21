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

use sqlson_executor::{Executor, collect_batches};
use sqlson_parser::parse_sql;
use sqlson_storage::CsvCatalog;
use sqlson_types::{Batch, BatchStream, Catalog, Result, Schema};

pub use sqlson_parquet::ParquetCatalog;
pub use sqlson_storage::{CsvOptions, ReadMode, TypeOverrides};
pub use sqlson_types::{
    BATCH_SIZE, DECIMAL_MAX_PRECISION, DECIMAL_MAX_SCALE, DataType, Decimal, Error, Value,
};

/// Entry point for embedding sqlson.
///
/// An engine owns the read-only catalog of one directory and can run any
/// number of queries against it.
pub struct Engine {
    catalog: Arc<dyn Catalog>,
    directory: PathBuf,
    executor: Executor,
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
        let catalog: Arc<dyn Catalog> = Arc::new(CsvCatalog::open(&directory, options)?);
        let executor = Executor::new(Arc::clone(&catalog));
        Ok(Self {
            catalog,
            directory,
            executor,
        })
    }

    /// Opens a `directory` of `.parquet` files as Parquet tables.
    ///
    /// The file stem becomes the table name; schemas and nullability come from
    /// the Parquet metadata. See [`ParquetCatalog`] for the supported type
    /// mapping.
    pub fn open_parquet(directory: impl AsRef<Path>) -> Result<Self> {
        let directory = directory.as_ref().to_path_buf();
        let catalog: Arc<dyn Catalog> = Arc::new(ParquetCatalog::open(&directory)?);
        let executor = Executor::new(Arc::clone(&catalog));
        Ok(Self {
            catalog,
            directory,
            executor,
        })
    }

    /// Names of every table found in the directory, sorted.
    pub fn table_names(&self) -> Result<Vec<String>> {
        self.catalog.table_names()
    }

    /// Schema of one table, including the table name as field relation.
    pub fn table_schema(&self, table: &str) -> Result<Arc<Schema>> {
        self.catalog.table_schema(table)
    }

    /// Parses and plans a query without running it.
    pub fn plan(&self, sql: &str) -> Result<sqlson_planner::PhysicalPlan> {
        let select = parse_sql(sql)?;
        sqlson_planner::plan(&select, self.catalog.as_ref())
    }

    /// Rendered physical plan, useful for `EXPLAIN`-style output.
    pub fn explain(&self, sql: &str) -> Result<String> {
        Ok(self.plan(sql)?.to_string())
    }

    /// Runs a query and collects the result in memory.
    pub fn query(&self, sql: &str) -> Result<QueryResult> {
        let (schema, mut stream) = self.query_stream(sql)?;
        let batches = collect_batches(stream.as_mut())?;
        Ok(QueryResult { schema, batches })
    }

    /// Runs a query and returns its output schema with a batch stream for
    /// callers that want to consume results incrementally.
    pub fn query_stream(&self, sql: &str) -> Result<(Arc<Schema>, Box<dyn BatchStream>)> {
        let plan = self.plan(sql)?;
        let schema = Arc::clone(plan.schema());
        let stream = self.executor.execute(&plan)?;
        Ok((schema, stream))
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
