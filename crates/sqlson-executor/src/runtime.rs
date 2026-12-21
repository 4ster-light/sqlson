//! Execution context shared by batch operators and subquery evaluation.

use std::fmt;
use std::sync::Arc;

use sqlson_planner::{PhysicalPlan, ScalarExpr};
use sqlson_types::{BatchStream, Catalog, Result, ScanExpr, ScanPredicate, ScanRequest, Value};

use crate::aggregate::HashAggregateStream;
use crate::join::HashJoinStream;
use crate::operators::{
    DistinctStream, FilterProjectStream, FilterStream, LimitStream, ProjectStream,
};
use crate::pushdown;
use crate::sort::SortStream;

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
pub(crate) struct Runtime {
    catalog: Arc<dyn Catalog>,
}

impl Runtime {
    pub(crate) fn new(catalog: Arc<dyn Catalog>) -> Arc<Self> {
        Arc::new(Self { catalog })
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
                let stream = self.build_with_limit(input, ctx, None)?;
                let distinct: Box<dyn BatchStream> = Box::new(DistinctStream::new(stream));
                Ok(self.apply_limit(distinct, limit))
            }
            PhysicalPlan::Limit {
                input,
                limit: inner_limit,
                ..
            } => {
                let combined = match limit {
                    Some(outer) => outer.min(*inner_limit),
                    None => *inner_limit,
                };
                self.build_with_limit(input, ctx, Some(combined))
            }
        }
    }

    fn build_scan(
        &self,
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
        &self,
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
            PhysicalPlan::Limit { input, limit, .. } => {
                self.estimate_rows(input).map(|rows| rows.min(*limit))
            }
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
            Some(limit) => Box::new(LimitStream::new(stream, limit)),
            None => stream,
        }
    }
}

#[cfg(test)]
struct EmptyTestCatalog;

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
