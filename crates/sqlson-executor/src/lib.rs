//! Vectorized batch execution for sqlson.
//!
//! Every operator consumes and produces [`Batch`]es of up to
//! [`BATCH_SIZE`](sqlson_types::BATCH_SIZE) rows. Streaming operators
//! (scan, filter, project, limit) work one batch at a time; blocking
//! operators (hash join, hash aggregate, sort) materialize their input.

#![deny(missing_docs)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

mod aggregate;
mod eval;
mod join;
mod operators;
mod sort;

use std::fmt;
use std::sync::Arc;

use sqlson_planner::PhysicalPlan;
use sqlson_types::{Batch, BatchStream, Catalog, Result, ScanPredicate, ScanRequest};

/// Runs physical plans against a catalog.
pub struct Executor {
    catalog: Arc<dyn Catalog>,
}

impl Executor {
    /// Creates an executor over `catalog`.
    pub fn new(catalog: Arc<dyn Catalog>) -> Self {
        Self { catalog }
    }

    /// Builds the operator tree for `plan` and returns its output stream.
    pub fn execute(&self, plan: &PhysicalPlan) -> Result<Box<dyn BatchStream>> {
        self.build(plan)
    }

    fn build(&self, plan: &PhysicalPlan) -> Result<Box<dyn BatchStream>> {
        match plan {
            PhysicalPlan::Scan {
                table,
                projection,
                filters,
                ..
            } => {
                let request = ScanRequest {
                    projection: projection.clone(),
                    predicate: (!filters.is_empty()).then(|| ScanPredicate::new(filters.clone())),
                    ..ScanRequest::default()
                };
                let stream = self.catalog.scan_with(table, &request)?;
                if filters.is_empty() {
                    Ok(stream)
                } else {
                    Ok(Box::new(operators::FilterStream::new(
                        stream,
                        filters.clone(),
                    )))
                }
            }
            PhysicalPlan::Filter {
                input, predicate, ..
            } => Ok(Box::new(operators::FilterStream::new(
                self.build(input)?,
                vec![predicate.clone()],
            ))),
            PhysicalPlan::Project {
                input,
                exprs,
                schema,
            } => Ok(Box::new(operators::ProjectStream::new(
                self.build(input)?,
                exprs.clone(),
                Arc::clone(schema),
            ))),
            PhysicalPlan::HashAggregate {
                input,
                group_exprs,
                aggregates,
                schema,
            } => Ok(Box::new(aggregate::HashAggregateStream::new(
                self.build(input)?,
                group_exprs,
                aggregates,
                Arc::clone(schema),
            )?)),
            PhysicalPlan::HashJoin {
                left,
                right,
                join_type,
                left_keys,
                right_keys,
                filter,
                schema,
            } => {
                let left_stream = self.build(left)?;
                let right_width = schema.len().saturating_sub(left.schema().len());
                Ok(Box::new(join::HashJoinStream::new(
                    left_stream,
                    self.build(right)?,
                    *join_type,
                    left_keys.clone(),
                    right_keys.clone(),
                    filter.clone(),
                    Arc::clone(schema),
                    right_width,
                )?))
            }
            PhysicalPlan::Sort {
                input,
                keys,
                dropped,
                schema,
            } => Ok(Box::new(sort::SortStream::new(
                self.build(input)?,
                keys,
                *dropped,
                Arc::clone(schema),
            )?)),
            PhysicalPlan::Distinct { input, .. } => {
                Ok(Box::new(operators::DistinctStream::new(self.build(input)?)))
            }
            PhysicalPlan::Limit { input, limit, .. } => Ok(Box::new(operators::LimitStream::new(
                self.build(input)?,
                *limit,
            ))),
        }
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
