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
mod pushdown;
mod sort;

use std::fmt;
use std::sync::Arc;

use sqlson_planner::{PhysicalPlan, ScalarExpr};
use sqlson_types::{Batch, BatchStream, Catalog, Result, ScanExpr, ScanPredicate, ScanRequest};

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
        self.build(plan, None)
    }

    fn build(&self, plan: &PhysicalPlan, limit: Option<usize>) -> Result<Box<dyn BatchStream>> {
        match plan {
            PhysicalPlan::Scan {
                table,
                projection,
                filters,
                ..
            } => self.build_scan(table, projection, filters, limit),
            PhysicalPlan::Filter {
                input, predicate, ..
            } => {
                let stream = self.build(input, None)?;
                let filtered: Box<dyn BatchStream> = Box::new(operators::FilterStream::new(
                    stream,
                    vec![predicate.clone()],
                ));
                Ok(self.apply_limit(filtered, limit))
            }
            PhysicalPlan::Project {
                input,
                exprs,
                schema,
            } => {
                // Limit can move below a pure column projection without
                // changing which rows or expression errors are observed.
                let pure_projection = exprs
                    .iter()
                    .all(|expr| matches!(expr, ScalarExpr::Column { .. }));
                let stream = self.build(input, if pure_projection { limit } else { None })?;
                let projected: Box<dyn BatchStream> = Box::new(operators::ProjectStream::new(
                    stream,
                    exprs.clone(),
                    Arc::clone(schema),
                ));
                if pure_projection {
                    Ok(projected)
                } else {
                    Ok(self.apply_limit(projected, limit))
                }
            }
            PhysicalPlan::HashAggregate {
                input,
                group_exprs,
                aggregates,
                schema,
            } => {
                let stream = self.build(input, None)?;
                let aggregate: Box<dyn BatchStream> =
                    Box::new(aggregate::HashAggregateStream::new(
                        stream,
                        group_exprs,
                        aggregates,
                        Arc::clone(schema),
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
                let left_stream = self.build(left, None)?;
                let right_stream = self.build(right, None)?;
                let right_width = schema.len().saturating_sub(left.schema().len());
                let join: Box<dyn BatchStream> = Box::new(join::HashJoinStream::new(
                    left_stream,
                    right_stream,
                    *join_type,
                    left_keys.clone(),
                    right_keys.clone(),
                    filter.clone(),
                    Arc::clone(schema),
                    right_width,
                )?);
                Ok(self.apply_limit(join, limit))
            }
            PhysicalPlan::Sort {
                input,
                keys,
                dropped,
                schema,
            } => {
                let stream = self.build(input, None)?;
                let sorted: Box<dyn BatchStream> = Box::new(sort::SortStream::new(
                    stream,
                    keys,
                    *dropped,
                    Arc::clone(schema),
                )?);
                Ok(self.apply_limit(sorted, limit))
            }
            PhysicalPlan::Distinct { input, .. } => {
                let stream = self.build(input, None)?;
                let distinct: Box<dyn BatchStream> =
                    Box::new(operators::DistinctStream::new(stream));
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
                self.build(input, Some(combined))
            }
        }
    }

    fn build_scan(
        &self,
        table: &str,
        projection: &[usize],
        filters: &[ScalarExpr],
        limit: Option<usize>,
    ) -> Result<Box<dyn BatchStream>> {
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
        let stream: Box<dyn BatchStream> = if filters_above.is_empty() {
            stream
        } else {
            Box::new(operators::FilterStream::new(stream, filters_above))
        };
        if pushdown_enabled && pushed_limit.is_some() {
            Ok(stream)
        } else {
            Ok(self.apply_limit(stream, limit))
        }
    }

    fn apply_limit(
        &self,
        stream: Box<dyn BatchStream>,
        limit: Option<usize>,
    ) -> Box<dyn BatchStream> {
        match limit {
            Some(limit) => Box::new(operators::LimitStream::new(stream, limit)),
            None => stream,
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

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use std::sync::Mutex;

    use sqlson_planner::{BinaryOp, ScalarFunction};
    use sqlson_types::{
        BatchBuilder, DataType, Field, ScanComparison, ScanExpr, ScanOperand, Schema, Value,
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
            limit,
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
}
