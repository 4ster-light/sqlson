//! Execution context shared by batch operators and subquery evaluation.

use std::fmt;
use std::sync::{Arc, OnceLock};

use sqlson_planner::{PhysicalPlan, ScalarExpr};
use sqlson_types::{BatchStream, Catalog, Result, ScanExpr, ScanPredicate, ScanRequest, Value};

use crate::aggregate::HashAggregateStream;
use crate::join::HashJoinStream;
use crate::operators::{
    DistinctStream, EmptyRelationStream, FilterProjectStream, FilterStream, LimitStream,
    ProjectStream, SetOpStream,
};
use crate::parallel::WorkerPool;
use crate::pushdown;
use crate::sort::SortStream;
use crate::{ExecutionBudget, ExecutionConfig};

/// Execution context for one query block: the catalog runtime plus the
/// correlation parameter values supplied by the enclosing query.
#[derive(Clone)]
pub(crate) struct EvalContext {
    pub(crate) runtime: Arc<Runtime>,
    pub(crate) params: Arc<[Value]>,
}

impl fmt::Debug for EvalContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EvalContext")
            .field("params", &self.params)
            .finish_non_exhaustive()
    }
}

/// Shared catalog handle used to build and execute subquery plans.
///
/// The runtime also owns the worker configuration and the lazily started
/// worker pool shared by every parallel operator of one query.
pub(crate) struct Runtime {
    catalog: Arc<dyn Catalog>,
    config: ExecutionConfig,
    budget: Arc<ExecutionBudget>,
    pool: OnceLock<Result<Arc<WorkerPool>, String>>,
}

impl Runtime {
    pub(crate) fn new(catalog: Arc<dyn Catalog>) -> Arc<Self> {
        Self::with_config(catalog, ExecutionConfig::default())
    }

    /// Creates a runtime that executes queries with `config`.
    pub(crate) fn with_config(catalog: Arc<dyn Catalog>, config: ExecutionConfig) -> Arc<Self> {
        Arc::new(Self {
            catalog,
            config,
            budget: ExecutionBudget::from_config(config),
            pool: OnceLock::new(),
        })
    }

    /// Shared execution budget for this query.
    pub(crate) fn budget(&self) -> &Arc<ExecutionBudget> {
        &self.budget
    }

    /// Configured number of worker threads.
    pub(crate) fn workers(&self) -> usize {
        self.config.workers()
    }

    /// True when operators may split their work across workers.
    ///
    /// It is false inside a worker thread: a task evaluating a nested
    /// subquery must run it serially, because the task already occupies a
    /// worker and waiting for nested work could deadlock the pool.
    pub(crate) fn parallel_enabled(&self) -> bool {
        self.config.workers() > 1 && !crate::parallel::in_worker()
    }

    /// The shared worker pool, started on first use.
    ///
    /// A failed start is remembered so every later use reports the same
    /// error instead of retrying thread creation for every task.
    pub(crate) fn pool(&self) -> Result<Arc<WorkerPool>> {
        self.pool
            .get_or_init(|| {
                WorkerPool::start(self.config.workers())
                    .map(Arc::new)
                    .map_err(|error| error.to_string())
            })
            .clone()
            .map_err(sqlson_types::Error::Internal)
    }

    /// True while the pool can still produce results, or has not been needed
    /// yet. Used to turn a lost task into an error instead of an endless wait.
    pub(crate) fn pool_alive(&self) -> bool {
        self.pool
            .get()
            .is_none_or(|pool| pool.as_ref().is_ok_and(|pool| pool.is_alive()))
    }

    /// True once the worker pool has been started.
    #[cfg(test)]
    pub(crate) fn pool_started(&self) -> bool {
        self.pool.get().is_some()
    }

    /// Builds the operator tree for `plan` with the given correlation
    /// parameters.
    pub(crate) fn build(
        self: &Arc<Self>,
        plan: &PhysicalPlan,
        params: Arc<[Value]>,
    ) -> Result<Box<dyn BatchStream>> {
        let ctx = EvalContext {
            runtime: Arc::clone(self),
            params,
        };
        self.build_with_limit(plan, ctx, None)
    }

    fn build_with_limit(
        self: &Arc<Self>,
        plan: &PhysicalPlan,
        ctx: EvalContext,
        limit: Option<usize>,
    ) -> Result<Box<dyn BatchStream>> {
        match plan {
            PhysicalPlan::EmptyRelation { .. } => {
                let stream: Box<dyn BatchStream> = Box::new(EmptyRelationStream::new());
                Ok(self.apply_limit(stream, limit))
            }
            PhysicalPlan::SetOp {
                op,
                all,
                left,
                right,
                schema,
            } => {
                let left_stream = self.build_with_limit(left, ctx.clone(), None)?;
                let right_stream = self.build_with_limit(right, ctx.clone(), None)?;
                let set_op: Box<dyn BatchStream> = Box::new(SetOpStream::new(
                    *op,
                    *all,
                    left_stream,
                    right_stream,
                    Arc::clone(schema),
                    Arc::clone(&ctx.runtime.budget),
                )?);
                Ok(self.apply_limit(set_op, limit))
            }
            PhysicalPlan::Scan {
                table,
                projection,
                filters,
                ..
            } => self.build_scan(table, projection, filters, limit, ctx),
            PhysicalPlan::SubqueryAlias { input, .. } => self.build_with_limit(input, ctx, limit),
            PhysicalPlan::Filter {
                input, predicate, ..
            } => {
                let stream = self.build_with_limit(input, ctx.clone(), None)?;
                let filtered: Box<dyn BatchStream> =
                    Box::new(FilterStream::new(stream, vec![predicate.clone()], ctx));
                Ok(self.apply_limit(filtered, limit))
            }
            PhysicalPlan::Project {
                input,
                exprs,
                schema,
            } => match input.as_ref() {
                PhysicalPlan::Scan {
                    table,
                    projection,
                    filters,
                    ..
                } if !filters.is_empty() => {
                    let pure_projection = exprs
                        .iter()
                        .all(|expr| matches!(expr, ScalarExpr::Column { .. }));
                    let scan_limit = if pure_projection { limit } else { None };
                    let (stream, filters_above, limit_pushed) =
                        self.build_scan_stream(table, projection, filters, scan_limit)?;
                    let projected: Box<dyn BatchStream> = if filters_above.is_empty() {
                        Box::new(ProjectStream::new(
                            stream,
                            exprs.clone(),
                            Arc::clone(schema),
                            ctx,
                        ))
                    } else {
                        Box::new(FilterProjectStream::new(
                            stream,
                            filters_above,
                            exprs.clone(),
                            Arc::clone(schema),
                            ctx,
                        ))
                    };
                    if limit_pushed {
                        Ok(projected)
                    } else {
                        Ok(self.apply_limit(projected, limit))
                    }
                }
                PhysicalPlan::Filter {
                    input: filter_input,
                    predicate,
                    ..
                } => {
                    let stream = self.build_with_limit(filter_input, ctx.clone(), None)?;
                    let projected: Box<dyn BatchStream> = Box::new(FilterProjectStream::new(
                        stream,
                        vec![predicate.clone()],
                        exprs.clone(),
                        Arc::clone(schema),
                        ctx,
                    ));
                    Ok(self.apply_limit(projected, limit))
                }
                _ => {
                    // Limit can move below a pure column projection without
                    // changing which rows or expression errors are observed.
                    let pure_projection = exprs
                        .iter()
                        .all(|expr| matches!(expr, ScalarExpr::Column { .. }));
                    let stream = self.build_with_limit(
                        input,
                        ctx.clone(),
                        if pure_projection { limit } else { None },
                    )?;
                    let projected: Box<dyn BatchStream> = Box::new(ProjectStream::new(
                        stream,
                        exprs.clone(),
                        Arc::clone(schema),
                        ctx,
                    ));
                    if pure_projection {
                        Ok(projected)
                    } else {
                        Ok(self.apply_limit(projected, limit))
                    }
                }
            },
            PhysicalPlan::HashAggregate {
                input,
                group_exprs,
                aggregates,
                schema,
            } => {
                let stream = self.build_with_limit(input, ctx.clone(), None)?;
                let aggregate: Box<dyn BatchStream> = Box::new(HashAggregateStream::new(
                    stream,
                    group_exprs,
                    aggregates,
                    Arc::clone(schema),
                    ctx,
                )?);
                Ok(self.apply_limit(aggregate, limit))
            }
            PhysicalPlan::HashJoin {
                left,
                right,
                join_type,
                left_keys,
                right_keys,
                filter,
                schema,
            } => {
                let left_stream = self.build_with_limit(left, ctx.clone(), None)?;
                let right_stream = self.build_with_limit(right, ctx.clone(), None)?;
                let right_width = schema.len().saturating_sub(left.schema().len());
                let build_rows_hint = self.estimate_rows(right);
                let join: Box<dyn BatchStream> = Box::new(HashJoinStream::new(
                    left_stream,
                    right_stream,
                    *join_type,
                    left_keys.clone(),
                    right_keys.clone(),
                    filter.clone(),
                    Arc::clone(schema),
                    right_width,
                    build_rows_hint,
                    ctx,
                )?);
                Ok(self.apply_limit(join, limit))
            }
            PhysicalPlan::Sort {
                input,
                keys,
                dropped,
                schema,
            } => {
                let stream = self.build_with_limit(input, ctx.clone(), None)?;
                let sorted: Box<dyn BatchStream> = Box::new(SortStream::new(
                    stream,
                    keys,
                    *dropped,
                    Arc::clone(schema),
                    ctx,
                )?);
                Ok(self.apply_limit(sorted, limit))
            }
            PhysicalPlan::Distinct { input, .. } => {
                let stream = self.build_with_limit(input, ctx.clone(), None)?;
                let distinct: Box<dyn BatchStream> =
                    Box::new(DistinctStream::new(stream, Arc::clone(&ctx.runtime.budget)));
                Ok(self.apply_limit(distinct, limit))
            }
            PhysicalPlan::Limit {
                input,
                limit: inner_limit,
                offset,
                ..
            } => {
                if *offset == 0 {
                    let combined = match (limit, *inner_limit) {
                        (Some(outer), Some(inner)) => Some(outer.min(inner)),
                        (Some(outer), None) => Some(outer),
                        (None, Some(inner)) => Some(inner),
                        (None, None) => None,
                    };
                    return self.build_with_limit(input, ctx, combined);
                }
                let stream = self.build_with_limit(input, ctx, None)?;
                let sliced: Box<dyn BatchStream> =
                    Box::new(LimitStream::new(stream, *inner_limit, *offset));
                Ok(self.apply_limit(sliced, limit))
            }
        }
    }

    fn build_scan(
        self: &Arc<Self>,
        table: &str,
        projection: &[usize],
        filters: &[ScalarExpr],
        limit: Option<usize>,
        ctx: EvalContext,
    ) -> Result<Box<dyn BatchStream>> {
        let (stream, filters_above, limit_pushed) =
            self.build_scan_stream(table, projection, filters, limit)?;
        let stream: Box<dyn BatchStream> = if filters_above.is_empty() {
            stream
        } else {
            Box::new(FilterStream::new(stream, filters_above, ctx))
        };
        if limit_pushed {
            Ok(stream)
        } else {
            Ok(self.apply_limit(stream, limit))
        }
    }

    /// Builds the storage-side scan request and returns the raw stream, the
    /// filters that still need executor evaluation, and whether `limit` was
    /// pushed into storage.
    fn build_scan_stream(
        self: &Arc<Self>,
        table: &str,
        projection: &[usize],
        filters: &[ScalarExpr],
        limit: Option<usize>,
    ) -> Result<(Box<dyn BatchStream>, Vec<ScalarExpr>, bool)> {
        let pushdown_enabled = self.catalog.supports_scan_pushdown();
        let mut pushable = Vec::new();
        let mut residual = Vec::new();
        for filter in filters {
            match pushdown::to_scan_expr(filter) {
                Some(expr) => pushable.push(expr),
                None => residual.push(filter.clone()),
            }
        }
        let predicate = pushable.into_iter().reduce(|left, right| ScanExpr::And {
            left: Box::new(left),
            right: Box::new(right),
        });
        // Storage may only apply a limit after every filter has been applied,
        // so a residual filter prevents pushing the limit into the scan.
        let pushed_limit = if residual.is_empty() { limit } else { None };
        let request = ScanRequest {
            projection: projection.to_vec(),
            predicate: predicate.map(ScanPredicate::from_expr),
            limit: pushed_limit,
            statistics: true,
        };
        // With workers available, prefer independently scannable slices when
        // the catalog offers enough of them. The limit stays out of the
        // slices: each one would otherwise stop at `limit` rows on its own.
        if self.parallel_enabled() {
            let morsel_request = ScanRequest {
                limit: None,
                ..request.clone()
            };
            if let Ok(Some(source)) = self.catalog.scan_morsels(table, &morsel_request) {
                if source.morsel_count().is_none_or(|count| count >= 2) {
                    let stream = crate::parallel::morsel_tasks(self, source);
                    let filters_above = if pushdown_enabled {
                        residual
                    } else {
                        filters.to_vec()
                    };
                    return Ok((Box::new(stream), filters_above, false));
                }
            }
        }
        let stream = self.catalog.scan_with(table, &request)?;
        let filters_above = if pushdown_enabled {
            residual
        } else {
            // Catalogs that do not apply hints still need the executor's full
            // filter stream for correctness.
            filters.to_vec()
        };
        let limit_pushed = pushdown_enabled && pushed_limit.is_some();
        Ok((stream, filters_above, limit_pushed))
    }

    /// Estimates the number of rows a subtree will feed to a join build side.
    ///
    /// Statistics are optional hints: a missing or failing statistic simply
    /// disables the estimate and never changes query results.
    fn estimate_rows(&self, plan: &PhysicalPlan) -> Option<usize> {
        match plan {
            PhysicalPlan::Scan { table, filters, .. } if filters.is_empty() => self
                .catalog
                .table_statistics(table)
                .ok()
                .flatten()
                .map(|statistics| statistics.row_count),
            PhysicalPlan::EmptyRelation { .. } => Some(1),
            PhysicalPlan::Limit {
                input,
                limit,
                offset,
                ..
            } => self.estimate_rows(input).map(|rows| {
                let after_offset = rows.saturating_sub(*offset);
                match limit {
                    Some(limit) => after_offset.min(*limit),
                    None => after_offset,
                }
            }),
            PhysicalPlan::Project { input, .. }
            | PhysicalPlan::Filter { input, .. }
            | PhysicalPlan::SubqueryAlias { input, .. } => self.estimate_rows(input),
            _ => None,
        }
    }

    fn apply_limit(
        &self,
        stream: Box<dyn BatchStream>,
        limit: Option<usize>,
    ) -> Box<dyn BatchStream> {
        match limit {
            Some(limit) => Box::new(LimitStream::new(stream, Some(limit), 0)),
            None => stream,
        }
    }
}

#[cfg(test)]
pub(crate) struct EmptyTestCatalog;

#[cfg(test)]
impl Catalog for EmptyTestCatalog {
    fn table_schema(&self, table: &str) -> Result<Arc<sqlson_types::Schema>> {
        Err(sqlson_types::Error::semantic(format!(
            "unknown table '{table}'"
        )))
    }

    fn table_names(&self) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    fn scan(
        &self,
        _table: &str,
        _projection: &[usize],
    ) -> Result<Box<dyn sqlson_types::BatchStream>> {
        Ok(Box::new(std::iter::empty::<Result<sqlson_types::Batch>>()))
    }
}

#[cfg(test)]
pub(crate) fn test_context() -> EvalContext {
    EvalContext {
        runtime: Runtime::new(Arc::new(EmptyTestCatalog)),
        params: Arc::from(Vec::<Value>::new()),
    }
}
