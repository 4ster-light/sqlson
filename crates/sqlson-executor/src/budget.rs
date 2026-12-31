//! Execution budgets (timeout, output row cap, and memory cap).

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use sqlson_types::{Batch, BatchStream, Error, Result};

use crate::ExecutionConfig;

/// Shared execution budget for one top-level query and any nested subqueries.
pub(crate) struct ExecutionBudget {
    deadline: Option<Instant>,
    timeout: Option<Duration>,
    max_output_rows: Option<usize>,
    max_memory_bytes: Option<usize>,
    memory_used: AtomicUsize,
    cancelled: AtomicBool,
    breach_message: Mutex<Option<String>>,
}

impl ExecutionBudget {
    /// Builds a shared budget from `config`.
    pub(crate) fn from_config(config: ExecutionConfig) -> Arc<Self> {
        let timeout = config.timeout();
        let deadline = timeout.and_then(|limit| Instant::now().checked_add(limit));
        Arc::new(Self {
            deadline,
            timeout,
            max_output_rows: config.max_output_rows(),
            max_memory_bytes: config.max_memory_bytes(),
            memory_used: AtomicUsize::new(0),
            cancelled: AtomicBool::new(false),
            breach_message: Mutex::new(None),
        })
    }

    /// True once any budget check has cancelled this query.
    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    /// Configured output row cap, if any.
    pub(crate) fn max_output_rows(&self) -> Option<usize> {
        self.max_output_rows
    }

    /// Remaining wall-clock duration until the timeout expires, if configured.
    pub(crate) fn remaining_timeout(&self) -> Option<Duration> {
        self.deadline
            .map(|deadline| deadline.saturating_duration_since(Instant::now()))
    }

    /// Cancels execution and records the first breach reason.
    pub(crate) fn cancel(&self, message: String) {
        let mut guard = self
            .breach_message
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if guard.is_none() {
            *guard = Some(message);
        }
        self.cancelled.store(true, Ordering::Release);
    }

    fn breach_error(&self) -> Error {
        let message = self
            .breach_message
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .unwrap_or_else(|| "query execution budget exceeded".to_string());
        Error::resource_limit(message)
    }

    /// Checks whether the query has been cancelled or exceeded its timeout.
    pub(crate) fn check(&self) -> Result<()> {
        if self.is_cancelled() {
            return Err(self.breach_error());
        }
        if let Some(deadline) = self.deadline {
            if Instant::now() >= deadline {
                let message = match self.timeout {
                    Some(timeout) => {
                        format!("query exceeded timeout of {}", format_duration(timeout))
                    }
                    None => "query exceeded timeout".to_string(),
                };
                self.cancel(message);
                return Err(self.breach_error());
            }
        }
        Ok(())
    }

    /// Reserves `bytes` against `max_memory_bytes`, returning an error and
    /// cancelling the query if the limit would be exceeded.
    pub(crate) fn reserve_memory(&self, bytes: usize) -> Result<()> {
        self.check()?;
        let Some(limit) = self.max_memory_bytes else {
            return Ok(());
        };
        if bytes == 0 {
            return Ok(());
        }
        let mut current = self.memory_used.load(Ordering::Relaxed);
        loop {
            let Some(next) = current.checked_add(bytes) else {
                let message = format!("query exceeded memory limit of {limit} bytes");
                self.cancel(message);
                return Err(self.breach_error());
            };
            if next > limit {
                let message = format!(
                    "query exceeded memory limit of {limit} bytes (requested {next} bytes)"
                );
                self.cancel(message);
                return Err(self.breach_error());
            }
            match self.memory_used.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Ok(()),
                Err(observed) => current = observed,
            }
        }
    }

    /// Releases previously reserved bytes without underflowing.
    pub(crate) fn release_memory(&self, bytes: usize) {
        if bytes == 0 || self.max_memory_bytes.is_none() {
            return;
        }
        let mut current = self.memory_used.load(Ordering::Relaxed);
        loop {
            let next = current.saturating_sub(bytes);
            match self.memory_used.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return,
                Err(observed) => current = observed,
            }
        }
    }

    /// Creates a scoped tracker that releases all bytes it reserved on drop.
    pub(crate) fn tracker(self: &Arc<Self>) -> MemoryTracker {
        MemoryTracker {
            budget: Arc::clone(self),
            held: 0,
        }
    }
}

/// Tracks memory reserved by one operator and releases it automatically on drop.
pub(crate) struct MemoryTracker {
    budget: Arc<ExecutionBudget>,
    held: usize,
}

impl MemoryTracker {
    /// Reserves an additional `bytes` from the shared budget.
    pub(crate) fn grow(&mut self, bytes: usize) -> Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        self.budget.reserve_memory(bytes)?;
        self.held = self.held.saturating_add(bytes);
        Ok(())
    }

    /// Checks whether execution has been cancelled or timed out.
    pub(crate) fn check(&self) -> Result<()> {
        self.budget.check()
    }
}

impl Drop for MemoryTracker {
    fn drop(&mut self) {
        self.budget.release_memory(self.held);
    }
}

impl std::fmt::Debug for MemoryTracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryTracker")
            .field("held", &self.held)
            .finish_non_exhaustive()
    }
}

/// Root stream wrapper that enforces timeout and output row caps, dropping the
/// upstream stream immediately on limit breach to cancel worker-pool tasks.
pub(crate) struct BudgetStream {
    input: Option<Box<dyn BatchStream>>,
    budget: Arc<ExecutionBudget>,
    emitted_rows: usize,
    enforce_output_rows: bool,
}

impl BudgetStream {
    pub(crate) fn new(
        input: Box<dyn BatchStream>,
        budget: Arc<ExecutionBudget>,
        enforce_output_rows: bool,
    ) -> Self {
        Self {
            input: Some(input),
            budget,
            emitted_rows: 0,
            enforce_output_rows,
        }
    }
}

impl Iterator for BudgetStream {
    type Item = Result<Batch>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Err(error) = self.budget.check() {
            self.input = None;
            return Some(Err(error));
        }
        let next = self.input.as_mut()?.next();
        match next {
            None => {
                self.input = None;
                None
            }
            Some(Err(error)) => {
                self.input = None;
                Some(Err(error))
            }
            Some(Ok(batch)) => {
                if let Err(error) = self.budget.check() {
                    self.input = None;
                    return Some(Err(error));
                }
                if self.enforce_output_rows {
                    if let Some(cap) = self.budget.max_output_rows() {
                        let next_rows = self.emitted_rows.saturating_add(batch.num_rows());
                        if next_rows > cap {
                            self.input = None;
                            let message = format!("query output exceeded row limit of {cap} rows");
                            self.budget.cancel(message);
                            return Some(Err(self.budget.breach_error()));
                        }
                        self.emitted_rows = next_rows;
                    }
                }
                Some(Ok(batch))
            }
        }
    }
}

fn format_duration(duration: Duration) -> String {
    if duration.subsec_nanos() == 0 {
        format!("{}s", duration.as_secs())
    } else if duration.as_secs() == 0 && duration.subsec_nanos() % 1_000_000 == 0 {
        format!("{}ms", duration.as_millis())
    } else {
        format!("{duration:?}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlson_planner::{JoinType, PhysicalSortKey, ScalarExpr, SetOperator, SortDirection};
    use sqlson_types::{
        Array, Catalog, DataType, Field, ScanMorsel, ScanMorselSource, ScanRequest, Schema,
    };
    use std::sync::atomic::AtomicUsize;

    use crate::Executor;

    struct SlowCatalog {
        schema: Arc<Schema>,
        batches: usize,
        delay: Duration,
        pulled: Arc<AtomicUsize>,
    }

    impl Catalog for SlowCatalog {
        fn table_schema(&self, _table: &str) -> Result<Arc<Schema>> {
            Ok(Arc::clone(&self.schema))
        }

        fn table_names(&self) -> Result<Vec<String>> {
            Ok(vec!["slow".to_string()])
        }

        fn scan(&self, _table: &str, _projection: &[usize]) -> Result<Box<dyn BatchStream>> {
            let schema = Arc::clone(&self.schema);
            let delay = self.delay;
            let pulled = Arc::clone(&self.pulled);
            let mut remaining = self.batches;
            Ok(Box::new(std::iter::from_fn(move || {
                if remaining == 0 {
                    return None;
                }
                remaining -= 1;
                std::thread::sleep(delay);
                let index = pulled.fetch_add(1, Ordering::Relaxed) as i64;
                Some(Batch::try_new(
                    Arc::clone(&schema),
                    vec![Array::Int64(vec![Some(index)])],
                ))
            })))
        }

        fn scan_morsels(
            &self,
            _table: &str,
            _request: &ScanRequest,
        ) -> Result<Option<Box<dyn ScanMorselSource>>> {
            struct Source {
                schema: Arc<Schema>,
                next: usize,
                total: usize,
                delay: Duration,
                pulled: Arc<AtomicUsize>,
            }
            impl ScanMorselSource for Source {
                fn next_morsel(&mut self) -> Result<Option<ScanMorsel>> {
                    if self.next >= self.total {
                        return Ok(None);
                    }
                    let ordinal = self.next;
                    self.next += 1;
                    let schema = Arc::clone(&self.schema);
                    let delay = self.delay;
                    let pulled = Arc::clone(&self.pulled);
                    let stream = std::iter::once(()).map(move |()| {
                        std::thread::sleep(delay);
                        pulled.fetch_add(1, Ordering::Relaxed);
                        Batch::try_new(
                            Arc::clone(&schema),
                            vec![Array::Int64(vec![Some(ordinal as i64)])],
                        )
                    });
                    Ok(Some(ScanMorsel {
                        ordinal,
                        stream: Box::new(stream),
                    }))
                }
                fn morsel_count(&self) -> Option<usize> {
                    Some(self.total)
                }
            }
            Ok(Some(Box::new(Source {
                schema: Arc::clone(&self.schema),
                next: 0,
                total: self.batches,
                delay: self.delay,
                pulled: Arc::clone(&self.pulled),
            })))
        }
    }

    fn int_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::qualified(
            "slow",
            "id",
            DataType::Int64,
            true,
        )]))
    }

    #[test]
    fn timeout_aborts_serial_and_parallel_scans_cleanly() {
        let schema = int_schema();
        for workers in [1usize, 4] {
            let pulled = Arc::new(AtomicUsize::new(0));
            let catalog = Arc::new(SlowCatalog {
                schema: Arc::clone(&schema),
                batches: 20,
                delay: Duration::from_millis(30),
                pulled: Arc::clone(&pulled),
            });
            let plan = sqlson_planner::PhysicalPlan::Scan {
                table: "slow".to_string(),
                projection: vec![0],
                filters: Vec::new(),
                schema: Arc::clone(&schema),
            };
            let config = ExecutionConfig::default()
                .with_workers(workers)
                .with_timeout(Duration::from_millis(50));
            let error = Executor::new(catalog)
                .with_config(config)
                .execute_collect(&plan)
                .unwrap_err();
            assert!(
                matches!(error, Error::ResourceLimit(_)),
                "workers={workers}: got {error:?}"
            );
            assert!(error.to_string().contains("timeout"), "{error}");
        }
    }

    #[test]
    fn memory_tracker_releases_on_drop_and_cancels_on_breach() {
        let config = ExecutionConfig::default().with_max_memory_bytes(100);
        let budget = ExecutionBudget::from_config(config);
        {
            let mut tracker = budget.tracker();
            tracker.grow(60).unwrap();
            assert_eq!(budget.memory_used.load(Ordering::Relaxed), 60);
        }
        assert_eq!(budget.memory_used.load(Ordering::Relaxed), 0);

        let mut tracker = budget.tracker();
        tracker.grow(60).unwrap();
        let error = tracker.grow(60).unwrap_err();
        assert!(matches!(error, Error::ResourceLimit(_)));
        assert!(budget.is_cancelled());
        drop(tracker);
        assert_eq!(budget.memory_used.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn max_output_rows_enforced_in_serial_and_parallel() {
        let schema = int_schema();
        let batch = Batch::try_new(
            Arc::clone(&schema),
            vec![Array::Int64((0..10).map(Some).collect())],
        )
        .unwrap();
        struct MemCatalog {
            schema: Arc<Schema>,
            batch: Batch,
        }
        impl Catalog for MemCatalog {
            fn table_schema(&self, _table: &str) -> Result<Arc<Schema>> {
                Ok(Arc::clone(&self.schema))
            }
            fn table_names(&self) -> Result<Vec<String>> {
                Ok(vec!["t".to_string()])
            }
            fn scan(&self, _table: &str, _projection: &[usize]) -> Result<Box<dyn BatchStream>> {
                Ok(Box::new(std::iter::once(Ok(self.batch.clone()))))
            }
        }
        let catalog = Arc::new(MemCatalog {
            schema: Arc::clone(&schema),
            batch,
        });
        let plan = sqlson_planner::PhysicalPlan::Scan {
            table: "t".to_string(),
            projection: vec![0],
            filters: Vec::new(),
            schema,
        };
        for workers in [1usize, 4] {
            let config = ExecutionConfig::default()
                .with_workers(workers)
                .with_max_output_rows(5);
            let error = Executor::new(Arc::clone(&catalog) as Arc<dyn Catalog>)
                .with_config(config)
                .execute_collect(&plan)
                .unwrap_err();
            assert!(
                matches!(error, Error::ResourceLimit(_)),
                "workers={workers}: got {error:?}"
            );
            assert!(error.to_string().contains("row limit"), "{error}");
        }
    }

    #[test]
    fn max_memory_bytes_enforced_across_blocking_operators() {
        let schema = Arc::new(Schema::new(vec![Field::qualified(
            "t",
            "k",
            DataType::Utf8,
            true,
        )]));
        let big: Vec<Option<String>> = (0..100)
            .map(|i| Some(format!("value-{i:04}-padding")))
            .collect();
        let batch = Batch::try_new(Arc::clone(&schema), vec![Array::Utf8(big)]).unwrap();
        struct MemCatalog {
            schema: Arc<Schema>,
            batch: Batch,
        }
        impl Catalog for MemCatalog {
            fn table_schema(&self, _table: &str) -> Result<Arc<Schema>> {
                Ok(Arc::clone(&self.schema))
            }
            fn table_names(&self) -> Result<Vec<String>> {
                Ok(vec!["t".to_string()])
            }
            fn scan(&self, _table: &str, _projection: &[usize]) -> Result<Box<dyn BatchStream>> {
                Ok(Box::new(std::iter::once(Ok(self.batch.clone()))))
            }
        }
        let catalog: Arc<dyn Catalog> = Arc::new(MemCatalog {
            schema: Arc::clone(&schema),
            batch,
        });
        let scan = sqlson_planner::PhysicalPlan::Scan {
            table: "t".to_string(),
            projection: vec![0],
            filters: Vec::new(),
            schema: Arc::clone(&schema),
        };
        let col = ScalarExpr::Column {
            index: 0,
            data_type: DataType::Utf8,
            name: "k".to_string(),
        };
        let plans = vec![
            sqlson_planner::PhysicalPlan::Sort {
                input: Box::new(scan.clone()),
                keys: vec![PhysicalSortKey {
                    expr: col.clone(),
                    direction: SortDirection::Asc,
                }],
                dropped: 0,
                schema: Arc::clone(&schema),
            },
            sqlson_planner::PhysicalPlan::HashJoin {
                left: Box::new(scan.clone()),
                right: Box::new(scan.clone()),
                join_type: JoinType::Inner,
                left_keys: vec![col.clone()],
                right_keys: vec![col.clone()],
                filter: None,
                schema: Arc::new(schema.concat(&schema)),
            },
            sqlson_planner::PhysicalPlan::HashAggregate {
                input: Box::new(scan.clone()),
                group_exprs: vec![col.clone()],
                aggregates: Vec::new(),
                schema: Arc::clone(&schema),
            },
            sqlson_planner::PhysicalPlan::Distinct {
                input: Box::new(scan.clone()),
                schema: Arc::clone(&schema),
            },
            sqlson_planner::PhysicalPlan::SetOp {
                op: SetOperator::Union,
                all: false,
                left: Box::new(scan.clone()),
                right: Box::new(scan),
                schema: Arc::clone(&schema),
            },
        ];
        for plan in plans {
            let config = ExecutionConfig::default()
                .with_workers(1)
                .with_max_memory_bytes(128);
            let error = Executor::new(Arc::clone(&catalog))
                .with_config(config)
                .execute_collect(&plan)
                .unwrap_err();
            assert!(
                matches!(error, Error::ResourceLimit(_)),
                "plan={} got {error:?}",
                plan.node_name()
            );
        }
    }
}
