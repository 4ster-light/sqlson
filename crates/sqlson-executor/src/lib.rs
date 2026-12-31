//! Vectorized batch execution for sqlson.
//!
//! Every operator consumes and produces [`Batch`]es of up to
//! [`BATCH_SIZE`](sqlson_types::BATCH_SIZE) rows. Streaming operators
//! (scan, filter, project, limit) work one batch at a time; blocking
//! operators (hash join, hash aggregate, sort) materialize their input.

#![deny(missing_docs)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

mod aggregate;
mod budget;
mod eval;
mod join;
mod operators;
mod parallel;
mod pushdown;
mod runtime;
mod sort;
mod write;

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use sqlson_planner::PhysicalPlan;
use sqlson_types::{Batch, BatchStream, Catalog, Result, Value};

pub(crate) use budget::{BudgetStream, ExecutionBudget, MemoryTracker};
pub(crate) use runtime::{EvalContext, Runtime};

/// Worker and resource-budget configuration for query execution.
///
/// With more than one worker, operators that can split their work run it on
/// a shared pool of threads while preserving serial semantics: results are
/// concatenated in input order, the first error in input order is the one
/// reported, and a dropped stream cancels its outstanding work. Operators
/// fall back to their serial implementation for small inputs, so one worker
/// and many workers only differ in how much work runs concurrently, never in
/// the rows or errors produced.
///
/// Optional execution budgets (`timeout`, `max_output_rows`, and
/// `max_memory_bytes`) bound wall-clock time, emitted rows, and
/// operator/materialization memory across both serial and parallel execution.
///
/// The default uses one worker per available CPU with no execution budgets.
/// Batch boundaries are not part of the contract and may differ between worker
/// counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionConfig {
    workers: usize,
    timeout: Option<Duration>,
    max_output_rows: Option<usize>,
    max_memory_bytes: Option<usize>,
}

impl Default for ExecutionConfig {
    fn default() -> Self {
        Self {
            workers: std::thread::available_parallelism().map_or(1, |count| count.get()),
            timeout: None,
            max_output_rows: None,
            max_memory_bytes: None,
        }
    }
}

impl ExecutionConfig {
    /// The default configuration.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Runs queries on `workers` worker threads (at least one).
    #[must_use]
    pub fn with_workers(mut self, workers: usize) -> Self {
        self.workers = workers.max(1);
        self
    }

    /// Limits wall-clock execution time for each query.
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Caps the maximum number of output rows a query may emit.
    #[must_use]
    pub fn with_max_output_rows(mut self, max_rows: usize) -> Self {
        self.max_output_rows = Some(max_rows);
        self
    }

    /// Caps estimated operator and materialization memory in bytes.
    #[must_use]
    pub fn with_max_memory_bytes(mut self, max_bytes: usize) -> Self {
        self.max_memory_bytes = Some(max_bytes);
        self
    }

    /// Number of worker threads.
    #[must_use]
    pub fn workers(&self) -> usize {
        self.workers
    }

    /// Configured wall-clock query timeout, if any.
    #[must_use]
    pub fn timeout(&self) -> Option<Duration> {
        self.timeout
    }

    /// Configured maximum output row cap, if any.
    #[must_use]
    pub fn max_output_rows(&self) -> Option<usize> {
        self.max_output_rows
    }

    /// Configured memory cap in bytes, if any.
    #[must_use]
    pub fn max_memory_bytes(&self) -> Option<usize> {
        self.max_memory_bytes
    }
}

/// Runs physical plans against a catalog.
pub struct Executor {
    catalog: Arc<dyn Catalog>,
    write_catalog: Arc<dyn Catalog>,
    config: ExecutionConfig,
}

impl Executor {
    /// Creates an executor over `catalog` for both reads and writes.
    pub fn new(catalog: Arc<dyn Catalog>) -> Self {
        let write_catalog = Arc::clone(&catalog);
        Self {
            catalog,
            write_catalog,
            config: ExecutionConfig::default(),
        }
    }

    /// Creates an executor that reads from `catalog` (usually a pinned
    /// snapshot) and commits write statements through `write_catalog`.
    pub fn with_write_catalog(catalog: Arc<dyn Catalog>, write_catalog: Arc<dyn Catalog>) -> Self {
        Self {
            catalog,
            write_catalog,
            config: ExecutionConfig::default(),
        }
    }

    /// Sets the worker configuration for query execution.
    #[must_use]
    pub fn with_config(mut self, config: ExecutionConfig) -> Self {
        self.config = config;
        self
    }

    /// Builds the operator tree for `plan` and returns its output stream.
    pub fn execute(&self, plan: &PhysicalPlan) -> Result<Box<dyn BatchStream>> {
        let runtime = Runtime::with_config(Arc::clone(&self.catalog), self.config);
        let budget = Arc::clone(runtime.budget());
        let stream = runtime.build(plan, Arc::from(Vec::<Value>::new()))?;
        Ok(Box::new(BudgetStream::new(stream, budget, true)))
    }

    /// Executes `plan` and collects all output batches while enforcing the
    /// configured timeout, output row cap, and memory budget.
    pub fn execute_collect(&self, plan: &PhysicalPlan) -> Result<Vec<Batch>> {
        let runtime = Runtime::with_config(Arc::clone(&self.catalog), self.config);
        let budget = Arc::clone(runtime.budget());
        let stream = runtime.build(plan, Arc::from(Vec::<Value>::new()))?;
        let mut budgeted = BudgetStream::new(stream, Arc::clone(&budget), true);
        collect_batches_budgeted(&mut budgeted, &budget)
    }
}

impl fmt::Debug for Executor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Executor").finish_non_exhaustive()
    }
}

/// Drains a stream into memory.
///
/// Useful for embedding and for the CLI; a future streaming consumer can read
/// the stream directly instead.
pub fn collect_batches(stream: &mut dyn BatchStream) -> Result<Vec<Batch>> {
    let mut batches = Vec::new();
    for batch in stream {
        batches.push(batch?);
    }
    Ok(batches)
}

/// Drains a stream into memory while tracking batch bytes against `budget`.
pub(crate) fn collect_batches_budgeted(
    stream: &mut dyn BatchStream,
    budget: &Arc<ExecutionBudget>,
) -> Result<Vec<Batch>> {
    let mut tracker = budget.tracker();
    let mut batches = Vec::new();
    for batch in stream {
        tracker.check()?;
        let batch = batch?;
        tracker.grow(batch.estimated_memory_bytes())?;
        batches.push(batch);
    }
    Ok(batches)
}

#[cfg(test)]
mod tests {

    use super::*;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

    use sqlson_planner::{BinaryOp, JoinType, ScalarExpr, ScalarFunction};
    use sqlson_types::{
        Array, BatchBuilder, BatchStream, DataType, Field, ScanComparison, ScanExpr, ScanOperand,
        ScanPredicate, ScanRequest, Schema, TableStatistics, Value,
    };

    struct RecordingCatalog {
        schema: Arc<Schema>,
        rows: Vec<Vec<Value>>,
        honor_pushdown: bool,
        captured: Mutex<Option<ScanRequest>>,
    }

    impl RecordingCatalog {
        fn new(honor_pushdown: bool) -> Self {
            let schema = Arc::new(Schema::new(vec![
                Field::qualified("t", "a", DataType::Int64, true),
                Field::qualified("t", "name", DataType::Utf8, true),
            ]));
            let rows = vec![
                vec![Value::Int64(1), Value::Utf8("north".to_string())],
                vec![Value::Int64(2), Value::Utf8("south".to_string())],
                vec![Value::Int64(3), Value::Utf8("north".to_string())],
                vec![Value::Int64(4), Value::Utf8("south".to_string())],
            ];
            Self {
                schema,
                rows,
                honor_pushdown,
                captured: Mutex::new(None),
            }
        }
    }

    impl Catalog for RecordingCatalog {
        fn table_schema(&self, _table: &str) -> Result<Arc<Schema>> {
            Ok(Arc::clone(&self.schema))
        }

        fn table_names(&self) -> Result<Vec<String>> {
            Ok(vec!["t".to_string()])
        }

        fn scan(&self, table: &str, projection: &[usize]) -> Result<Box<dyn BatchStream>> {
            self.scan_with(
                table,
                &ScanRequest {
                    projection: projection.to_vec(),
                    ..ScanRequest::default()
                },
            )
        }

        fn scan_with(&self, _table: &str, request: &ScanRequest) -> Result<Box<dyn BatchStream>> {
            *self.captured.lock().unwrap() = Some(request.clone());
            let mut rows: Vec<Vec<Value>> = self
                .rows
                .iter()
                .map(|row| {
                    request
                        .projection
                        .iter()
                        .map(|index| row[*index].clone())
                        .collect()
                })
                .collect();
            if self.honor_pushdown {
                if let Some(predicate) = request.predicate.as_ref().and_then(ScanPredicate::as_expr)
                {
                    rows.retain(|row| predicate.matches(row).unwrap());
                }
                if let Some(limit) = request.limit {
                    rows.truncate(limit);
                }
            }
            let schema = Arc::new(self.schema.project(&request.projection)?);
            let mut builder = BatchBuilder::new(schema);
            for row in rows {
                builder.push_row(&row)?;
            }
            let batch = builder.finish()?;
            Ok(Box::new(std::iter::once(Ok(batch))))
        }

        fn supports_scan_pushdown(&self) -> bool {
            self.honor_pushdown
        }
    }

    fn column(index: usize, data_type: DataType, name: &str) -> ScalarExpr {
        ScalarExpr::Column {
            index,
            data_type,
            name: name.to_string(),
        }
    }

    fn scan_plan(filters: Vec<ScalarExpr>) -> PhysicalPlan {
        let schema = Arc::new(Schema::new(vec![
            Field::qualified("t", "a", DataType::Int64, true),
            Field::qualified("t", "name", DataType::Utf8, true),
        ]));
        PhysicalPlan::Scan {
            table: "t".to_string(),
            projection: vec![0, 1],
            filters,
            schema,
        }
    }

    fn project_a(plan: PhysicalPlan) -> PhysicalPlan {
        let schema = Arc::new(Schema::new(vec![Field::qualified(
            "t",
            "a",
            DataType::Int64,
            true,
        )]));
        PhysicalPlan::Project {
            input: Box::new(plan),
            exprs: vec![column(0, DataType::Int64, "a")],
            schema,
        }
    }

    fn limit_plan(limit: usize, plan: PhysicalPlan) -> PhysicalPlan {
        let schema = Arc::clone(plan.schema());
        PhysicalPlan::Limit {
            input: Box::new(plan),
            limit: Some(limit),
            offset: 0,
            schema,
        }
    }

    fn values(stream: &mut dyn BatchStream) -> Vec<Vec<Value>> {
        collect_batches(stream)
            .unwrap()
            .into_iter()
            .flat_map(|batch| batch.rows().collect::<Vec<_>>())
            .collect()
    }

    #[test]
    fn pushes_structured_predicate_and_limit_through_projection() {
        let catalog = Arc::new(RecordingCatalog::new(true));
        let executor = Executor::new(catalog.clone());
        let filter = ScalarExpr::Binary {
            op: BinaryOp::Gt,
            left: Box::new(column(0, DataType::Int64, "a")),
            right: Box::new(ScalarExpr::Literal(Value::Int64(1))),
        };
        let plan = limit_plan(2, project_a(scan_plan(vec![filter])));
        let mut stream = executor.execute(&plan).unwrap();
        assert_eq!(
            values(stream.as_mut()),
            vec![vec![Value::Int64(2)], vec![Value::Int64(3)]]
        );

        let captured = catalog.captured.lock().unwrap().clone().unwrap();
        assert_eq!(captured.projection, vec![0, 1]);
        assert_eq!(captured.limit, Some(2));
        assert!(captured.statistics);
        assert_eq!(
            captured.predicate.as_ref().and_then(ScanPredicate::as_expr),
            Some(&ScanExpr::Compare {
                op: ScanComparison::Gt,
                left: ScanOperand::Column(0),
                right: ScanOperand::Literal(Value::Int64(1)),
            })
        );
    }

    #[test]
    fn catalogs_ignoring_hints_still_get_exact_filter_and_limit_semantics() {
        let catalog = Arc::new(RecordingCatalog::new(false));
        let executor = Executor::new(catalog.clone());
        let filter = ScalarExpr::Binary {
            op: BinaryOp::Gt,
            left: Box::new(column(0, DataType::Int64, "a")),
            right: Box::new(ScalarExpr::Literal(Value::Int64(1))),
        };
        let plan = limit_plan(2, project_a(scan_plan(vec![filter])));
        let mut stream = executor.execute(&plan).unwrap();
        assert_eq!(
            values(stream.as_mut()),
            vec![vec![Value::Int64(2)], vec![Value::Int64(3)]]
        );
    }

    #[test]
    fn residual_predicates_remain_in_the_filter_stream_and_block_limit_pushdown() {
        let catalog = Arc::new(RecordingCatalog::new(true));
        let executor = Executor::new(catalog.clone());
        let pushable = ScalarExpr::Binary {
            op: BinaryOp::Gt,
            left: Box::new(column(0, DataType::Int64, "a")),
            right: Box::new(ScalarExpr::Literal(Value::Int64(1))),
        };
        let residual = ScalarExpr::Binary {
            op: BinaryOp::Eq,
            left: Box::new(ScalarExpr::Function {
                function: ScalarFunction::Lower,
                args: vec![column(1, DataType::Utf8, "name")],
            }),
            right: Box::new(ScalarExpr::Literal(Value::Utf8("north".to_string()))),
        };
        let plan = limit_plan(1, project_a(scan_plan(vec![pushable.clone(), residual])));
        let mut stream = executor.execute(&plan).unwrap();
        assert_eq!(values(stream.as_mut()), vec![vec![Value::Int64(3)]]);

        let captured = catalog.captured.lock().unwrap().clone().unwrap();
        assert_eq!(captured.limit, None);
        assert_eq!(
            captured.predicate.as_ref().and_then(ScanPredicate::as_expr),
            Some(&ScanExpr::Compare {
                op: ScanComparison::Gt,
                left: ScanOperand::Column(0),
                right: ScanOperand::Literal(Value::Int64(1)),
            })
        );
    }

    struct StatsCatalog {
        left_schema: Arc<Schema>,
        right_schema: Arc<Schema>,
        stats_calls: AtomicUsize,
    }

    impl Catalog for StatsCatalog {
        fn table_schema(&self, table: &str) -> Result<Arc<Schema>> {
            match table {
                "left" => Ok(Arc::clone(&self.left_schema)),
                "right" => Ok(Arc::clone(&self.right_schema)),
                other => Err(sqlson_types::Error::semantic(format!(
                    "unknown table '{other}'"
                ))),
            }
        }

        fn table_names(&self) -> Result<Vec<String>> {
            Ok(vec!["left".to_string(), "right".to_string()])
        }

        fn scan(&self, table: &str, projection: &[usize]) -> Result<Box<dyn BatchStream>> {
            let (schema, columns) = match table {
                "left" => (
                    Arc::clone(&self.left_schema),
                    vec![
                        Array::Int64(vec![Some(1), Some(2)]),
                        Array::Utf8(vec![Some("north".to_string()), Some("south".to_string())]),
                    ],
                ),
                "right" => (
                    Arc::clone(&self.right_schema),
                    vec![
                        Array::Utf8(vec![Some("north".to_string())]),
                        Array::Utf8(vec![Some("North".to_string())]),
                    ],
                ),
                other => {
                    return Err(sqlson_types::Error::semantic(format!(
                        "unknown table '{other}'"
                    )));
                }
            };
            let projected_schema = Arc::new(schema.project(projection)?);
            let projected_columns = projection
                .iter()
                .map(|index| {
                    columns.get(*index).cloned().ok_or_else(|| {
                        sqlson_types::Error::Internal("projection out of bounds".to_string())
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let batch = Batch::try_new(projected_schema, projected_columns)?;
            Ok(Box::new(std::iter::once(Ok(batch))))
        }

        fn table_statistics(&self, table: &str) -> Result<Option<TableStatistics>> {
            if table == "right" {
                self.stats_calls.fetch_add(1, AtomicOrdering::SeqCst);
                Ok(Some(TableStatistics {
                    row_count: 10_000,
                    columns: Vec::new(),
                }))
            } else {
                Ok(None)
            }
        }
    }

    #[test]
    fn join_uses_catalog_statistics_as_a_build_size_hint() {
        let left_schema = Arc::new(Schema::new(vec![
            Field::qualified("l", "id", DataType::Int64, true),
            Field::qualified("l", "code", DataType::Utf8, true),
        ]));
        let right_schema = Arc::new(Schema::new(vec![
            Field::qualified("r", "code", DataType::Utf8, true),
            Field::qualified("r", "name", DataType::Utf8, true),
        ]));
        let join_schema = Arc::new(left_schema.concat(&right_schema));
        let catalog = Arc::new(StatsCatalog {
            left_schema: Arc::clone(&left_schema),
            right_schema: Arc::clone(&right_schema),
            stats_calls: AtomicUsize::new(0),
        });
        let plan = PhysicalPlan::HashJoin {
            left: Box::new(PhysicalPlan::Scan {
                table: "left".to_string(),
                projection: vec![0, 1],
                filters: Vec::new(),
                schema: Arc::clone(&left_schema),
            }),
            right: Box::new(PhysicalPlan::Scan {
                table: "right".to_string(),
                projection: vec![0, 1],
                filters: Vec::new(),
                schema: Arc::clone(&right_schema),
            }),
            join_type: JoinType::Inner,
            left_keys: vec![ScalarExpr::Column {
                index: 1,
                data_type: DataType::Utf8,
                name: "code".to_string(),
            }],
            right_keys: vec![ScalarExpr::Column {
                index: 0,
                data_type: DataType::Utf8,
                name: "code".to_string(),
            }],
            filter: None,
            schema: join_schema,
        };
        let executor = Executor::new(Arc::clone(&catalog) as Arc<dyn Catalog>);
        let mut stream = executor.execute(&plan).unwrap();
        let batches = collect_batches(stream.as_mut()).unwrap();
        let rows: Vec<Vec<Value>> = batches.iter().flat_map(Batch::rows).collect();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Value::Int64(1));
        assert_eq!(rows[0][3], Value::Utf8("North".to_string()));
        assert!(catalog.stats_calls.load(AtomicOrdering::SeqCst) >= 1);
    }
}
