//! Streaming operators that transform batches one at a time.
//!
//! Each stateless operator (filter, filter-project, project) keeps its
//! per-batch logic in one function that both execution paths call: the serial
//! path runs it on the input batch directly, and the parallel path runs it as
//! a task through [`BatchTaskStream`]. The two paths therefore cannot drift
//! apart, and differ only in which thread evaluates a batch.

use std::collections::HashSet;
use std::sync::Arc;

use sqlson_planner::ScalarExpr;
use sqlson_types::{
    Array, Batch, BatchStream, Error, Key, Result, Schema, SelectionVector, StringDictionary, Value,
};

use crate::EvalContext;
use crate::eval::{evaluate, evaluate_selected};
use crate::parallel::{BatchTaskStream, TaskOutput, TaskSource};

/// Batches a stateless operator evaluates on the calling thread before it
/// starts dispatching batches to workers. Small inputs never leave this
/// range, so they pay no dispatch cost and never start the worker pool.
const MAP_INLINE_BATCHES: usize = 2;

/// Turns a batch stream into ordered tasks by applying `transform` to every
/// input batch on whichever thread runs the task.
///
/// An error read from `input` becomes a failing task at its own position, so
/// it surfaces in input order exactly as a serial operator would report it.
fn map_source(
    mut input: Box<dyn BatchStream>,
    transform: Arc<dyn Fn(Batch) -> Result<Vec<Batch>> + Send + Sync>,
) -> TaskSource<Vec<Batch>> {
    let mut exhausted = false;
    Box::new(move || {
        if exhausted {
            return None;
        }
        match input.next() {
            None => {
                exhausted = true;
                None
            }
            Some(Err(error)) => {
                exhausted = true;
                Some(Box::new(move || TaskOutput::failed(Vec::new(), error)))
            }
            Some(Ok(batch)) => {
                let transform = Arc::clone(&transform);
                Some(Box::new(move || {
                    TaskOutput::catching_panics(|| match transform(batch) {
                        Ok(value) => TaskOutput::ok(value),
                        Err(error) => TaskOutput::failed(Vec::new(), error),
                    })
                }))
            }
        }
    })
}

/// Wraps `transform` in a batch stream that runs on workers when the runtime
/// allows parallel execution, or inline otherwise.
fn map_stream(
    runtime: &Arc<crate::Runtime>,
    input: Box<dyn BatchStream>,
    transform: impl Fn(Batch) -> Result<Vec<Batch>> + Send + Sync + 'static,
) -> BatchTaskStream {
    BatchTaskStream::new(
        runtime,
        MAP_INLINE_BATCHES,
        map_source(input, Arc::new(transform)),
    )
}

/// Applies one or more predicates to every batch.
///
/// The predicate is evaluated against the full batch and produces a
/// [`SelectionVector`]; only selected rows are gathered into the output batch.
pub(crate) struct FilterStream {
    stream: BatchTaskStream,
}

impl FilterStream {
    pub(crate) fn new(
        input: Box<dyn BatchStream>,
        predicates: Vec<ScalarExpr>,
        ctx: EvalContext,
    ) -> Self {
        let predicates: Arc<[ScalarExpr]> = Arc::from(predicates);
        let runtime = Arc::clone(&ctx.runtime);
        let stream = map_stream(&runtime, input, move |batch| {
            Ok(filter_batch(&predicates, &ctx, batch)?
                .into_iter()
                .collect())
        });
        Self { stream }
    }
}

impl Iterator for FilterStream {
    type Item = Result<Batch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.stream.next()
    }
}

/// Evaluates the predicates and returns the surviving rows, or `None` when
/// every row was rejected.
fn filter_batch(
    predicates: &[ScalarExpr],
    ctx: &EvalContext,
    batch: Batch,
) -> Result<Option<Batch>> {
    if batch.num_rows() == 0 {
        return Ok(Some(batch));
    }
    let selection = predicate_selection(&batch, predicates, ctx)?;
    if selection.is_empty() {
        return Ok(None);
    }
    Ok(Some(batch.take_selection(&selection)?))
}

/// Applies predicates and projection expressions in one pass.
///
/// This is the late-materialization path: predicates run over the full input
/// batch to produce a selection vector, then only columns referenced by the
/// projection are gathered for selected rows. Predicate-only columns are never
/// copied into an intermediate batch.
pub(crate) struct FilterProjectStream {
    stream: BatchTaskStream,
}

impl FilterProjectStream {
    pub(crate) fn new(
        input: Box<dyn BatchStream>,
        predicates: Vec<ScalarExpr>,
        exprs: Vec<ScalarExpr>,
        schema: Arc<Schema>,
        ctx: EvalContext,
    ) -> Self {
        let predicates: Arc<[ScalarExpr]> = Arc::from(predicates);
        let exprs: Arc<[ScalarExpr]> = Arc::from(exprs);
        let runtime = Arc::clone(&ctx.runtime);
        let stream = map_stream(&runtime, input, move |batch| {
            filter_project_batch(&predicates, &exprs, &schema, &ctx, batch)
        });
        Self { stream }
    }
}

impl Iterator for FilterProjectStream {
    type Item = Result<Batch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.stream.next()
    }
}

fn filter_project_batch(
    predicates: &[ScalarExpr],
    exprs: &[ScalarExpr],
    schema: &Arc<Schema>,
    ctx: &EvalContext,
    batch: Batch,
) -> Result<Vec<Batch>> {
    let selection = if batch.num_rows() == 0 {
        // An empty input batch still produces an empty projected batch.
        SelectionVector::new()
    } else {
        let selection = predicate_selection(&batch, predicates, ctx)?;
        if selection.is_empty() {
            return Ok(Vec::new());
        }
        selection
    };
    let mut columns = Vec::with_capacity(exprs.len());
    for expr in exprs {
        columns.push(evaluate_selected(expr, &batch, &selection, ctx)?);
    }
    Ok(vec![Batch::try_new(Arc::clone(schema), columns)?])
}

/// Evaluates `predicates` with AND semantics and returns selected row positions.
fn predicate_selection(
    batch: &Batch,
    predicates: &[ScalarExpr],
    ctx: &EvalContext,
) -> Result<SelectionVector> {
    let mut keep = vec![true; batch.num_rows()];
    for predicate in predicates {
        let mask = evaluate(predicate, batch, ctx)?;
        match &mask {
            Array::Boolean(values) => {
                for (row, keep) in keep.iter_mut().enumerate() {
                    if *keep {
                        *keep = values.get(row).copied().flatten() == Some(true);
                    }
                }
            }
            Array::Null(_) => keep.fill(false),
            other => {
                return Err(Error::type_error(format!(
                    "filter predicate produced {}, expected boolean",
                    other.data_type()
                )));
            }
        }
    }
    Ok(SelectionVector::from_mask(&keep))
}

/// Evaluates projection expressions for every batch.
pub(crate) struct ProjectStream {
    stream: BatchTaskStream,
}

impl ProjectStream {
    pub(crate) fn new(
        input: Box<dyn BatchStream>,
        exprs: Vec<ScalarExpr>,
        schema: Arc<Schema>,
        ctx: EvalContext,
    ) -> Self {
        let exprs: Arc<[ScalarExpr]> = Arc::from(exprs);
        let runtime = Arc::clone(&ctx.runtime);
        let stream = map_stream(&runtime, input, move |batch| {
            Ok(vec![project_batch(&exprs, &schema, &ctx, batch)?])
        });
        Self { stream }
    }
}

impl Iterator for ProjectStream {
    type Item = Result<Batch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.stream.next()
    }
}

fn project_batch(
    exprs: &[ScalarExpr],
    schema: &Arc<Schema>,
    ctx: &EvalContext,
    batch: Batch,
) -> Result<Batch> {
    let mut columns = Vec::with_capacity(exprs.len());
    for expr in exprs {
        columns.push(evaluate(expr, &batch, ctx)?);
    }
    Batch::try_new(Arc::clone(schema), columns)
}

/// A batch stream that is always exhausted.
fn exhausted_stream() -> Box<dyn BatchStream> {
    Box::new(std::iter::empty())
}

/// Truncates the input after a number of rows.
///
/// Once the limit is satisfied, or the input fails, the upstream stream is
/// dropped. A parallel upstream cancels its outstanding work at that moment,
/// so rows beyond the limit are neither computed nor reported, and an error
/// that only a skipped row would have raised never surfaces.
pub(crate) struct LimitStream {
    input: Box<dyn BatchStream>,
    remaining: usize,
}

impl LimitStream {
    pub(crate) fn new(input: Box<dyn BatchStream>, limit: usize) -> Self {
        Self {
            input,
            remaining: limit,
        }
    }

    fn release(&mut self) {
        self.input = exhausted_stream();
    }
}

impl Iterator for LimitStream {
    type Item = Result<Batch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            self.release();
            return None;
        }
        let batch = match self.input.next() {
            None => {
                self.release();
                return None;
            }
            Some(Err(error)) => {
                self.release();
                return Some(Err(error));
            }
            Some(Ok(batch)) => batch,
        };
        if batch.num_rows() < self.remaining {
            self.remaining -= batch.num_rows();
            return Some(Ok(batch));
        }
        // This batch satisfies the limit: nothing upstream can be observed
        // any more, so release the producer before handing the rows over.
        let selection = SelectionVector::from_range(0, self.remaining);
        self.remaining = 0;
        self.release();
        Some(batch.take_selection(&selection))
    }
}

/// Materializes one row of `batch` as owned values.
pub(crate) fn row_values(batch: &Batch, row: usize) -> Result<Vec<Value>> {
    batch
        .row(row)
        .ok_or_else(|| Error::Internal(format!("row {row} is out of bounds for the batch")))
}

/// Deduplicates rows over all columns, remembering rows seen in earlier
/// batches.
///
/// Text columns are encoded through a persistent [`StringDictionary`] so seen
/// rows are compared by dense codes without allocating strings per row.
///
/// This operator stays serial: whether a row survives depends on every row
/// seen before it, so there is no independent unit of work to hand to a
/// worker.
pub(crate) struct DistinctStream {
    input: Box<dyn BatchStream>,
    seen: HashSet<Vec<Key>>,
    dictionary: StringDictionary,
}

impl DistinctStream {
    pub(crate) fn new(input: Box<dyn BatchStream>) -> Self {
        Self {
            input,
            seen: HashSet::new(),
            dictionary: StringDictionary::new(),
        }
    }
}

impl Iterator for DistinctStream {
    type Item = Result<Batch>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let batch = match self.input.next() {
                None => return None,
                Some(Err(error)) => return Some(Err(error)),
                Some(Ok(batch)) => batch,
            };
            if batch.num_rows() == 0 {
                return Some(Ok(batch));
            }
            let mut selection = SelectionVector::new();
            let mut key = Vec::with_capacity(batch.num_columns());
            let columns = match (0..batch.num_columns())
                .map(|index| batch.column(index))
                .collect::<Result<Vec<_>>>()
            {
                Ok(columns) => columns,
                Err(error) => return Some(Err(error)),
            };
            for row in 0..batch.num_rows() {
                key.clear();
                for column in &columns {
                    let part = match column {
                        Array::Utf8(values) => {
                            match values.get(row).and_then(|value| value.as_deref()) {
                                Some(text) => match self.dictionary.intern(text) {
                                    Ok(code) => Key::Int64(i64::from(code)),
                                    Err(error) => return Some(Err(error)),
                                },
                                None => Key::Null,
                            }
                        }
                        other => other.value_ref(row).to_key(),
                    };
                    key.push(part);
                }
                if !self.seen.contains(key.as_slice()) {
                    self.seen.insert(key.clone());
                    selection.push(row);
                }
            }
            if selection.is_empty() {
                continue;
            }
            return Some(batch.take_selection(&selection));
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use sqlson_planner::{BinaryOp, ScalarFunction};
    use sqlson_types::{DataType, Field};

    fn stream(batches: Vec<Batch>) -> Box<dyn BatchStream> {
        Box::new(batches.into_iter().map(Ok))
    }

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("region", DataType::Utf8, true),
            Field::new("amount", DataType::Float64, true),
        ]))
    }

    fn batch(
        ids: Vec<Option<i64>>,
        regions: Vec<Option<&str>>,
        amounts: Vec<Option<f64>>,
    ) -> Batch {
        Batch::try_new(
            schema(),
            vec![
                Array::Int64(ids),
                Array::Utf8(
                    regions
                        .into_iter()
                        .map(|value| value.map(str::to_string))
                        .collect(),
                ),
                Array::Float64(amounts),
            ],
        )
        .unwrap()
    }

    fn column(index: usize, data_type: DataType) -> ScalarExpr {
        ScalarExpr::Column {
            index,
            data_type,
            name: "c".to_string(),
        }
    }

    #[test]
    fn filter_uses_a_selection_vector_and_drops_empty_batches() {
        let input = stream(vec![
            batch(
                vec![Some(1), Some(2), Some(3)],
                vec![Some("a"), Some("b"), None],
                vec![Some(1.0), Some(10.0), Some(20.0)],
            ),
            batch(vec![Some(4)], vec![Some("c")], vec![Some(0.5)]),
        ]);
        let predicate = ScalarExpr::Binary {
            op: BinaryOp::Gt,
            left: Box::new(column(2, DataType::Float64)),
            right: Box::new(ScalarExpr::Literal(Value::Float64(5.0))),
        };
        let mut filter = FilterStream::new(input, vec![predicate], crate::runtime::test_context());
        let output = filter.next().unwrap().unwrap();
        assert_eq!(output.num_rows(), 2);
        assert_eq!(
            output.column(0).unwrap(),
            &Array::Int64(vec![Some(2), Some(3)])
        );
        assert!(filter.next().is_none());
    }

    #[test]
    fn late_materialized_projection_matches_filter_then_project() {
        let input = stream(vec![batch(
            vec![Some(1), Some(2), None],
            vec![Some("a"), Some("b"), Some("c")],
            vec![Some(1.0), Some(10.0), Some(20.0)],
        )]);
        let predicate = ScalarExpr::Binary {
            op: BinaryOp::Gt,
            left: Box::new(column(2, DataType::Float64)),
            right: Box::new(ScalarExpr::Literal(Value::Float64(5.0))),
        };
        let projection = ScalarExpr::Function {
            function: ScalarFunction::Upper,
            args: vec![column(1, DataType::Utf8)],
        };
        let output_schema = Arc::new(Schema::new(vec![Field::new("up", DataType::Utf8, true)]));
        let mut project = FilterProjectStream::new(
            input,
            vec![predicate],
            vec![projection],
            output_schema,
            crate::runtime::test_context(),
        );
        let output = project.next().unwrap().unwrap();
        assert_eq!(
            output.column(0).unwrap(),
            &Array::Utf8(vec![Some("B".to_string()), Some("C".to_string())])
        );
        assert!(project.next().is_none());
    }

    #[test]
    fn distinct_uses_dictionary_codes_across_batches() {
        let input = stream(vec![
            batch(vec![Some(1)], vec![Some("north")], vec![Some(1.0)]),
            batch(
                vec![Some(2), Some(3)],
                vec![Some("north"), Some("south")],
                vec![Some(2.0), Some(3.0)],
            ),
        ]);
        let output_schema = Arc::new(Schema::new(vec![Field::new(
            "region",
            DataType::Utf8,
            true,
        )]));
        let stream_schema = Arc::clone(&output_schema);
        let projected: Box<dyn BatchStream> = Box::new(input.map(move |batch| {
            let batch = batch?;
            let values = batch.column(1)?.clone();
            Batch::try_new(Arc::clone(&stream_schema), vec![values])
        }));
        let mut distinct = DistinctStream::new(projected);
        let first = distinct.next().unwrap().unwrap();
        assert_eq!(
            first.column(0).unwrap(),
            &Array::Utf8(vec![Some("north".to_string())])
        );
        let second = distinct.next().unwrap().unwrap();
        assert_eq!(
            second.column(0).unwrap(),
            &Array::Utf8(vec![Some("south".to_string())])
        );
        assert!(distinct.next().is_none());
        assert_eq!(distinct.dictionary.len(), 2);
    }

    fn parallel_context() -> EvalContext {
        EvalContext {
            runtime: crate::Runtime::with_config(
                Arc::new(crate::runtime::EmptyTestCatalog),
                crate::ExecutionConfig::default().with_workers(2),
            ),
            params: Arc::from(Vec::<Value>::new()),
        }
    }

    fn id_batches(count: usize, per_batch: usize) -> Vec<Batch> {
        (0..count)
            .map(|batch_index| {
                batch(
                    (0..per_batch)
                        .map(|row| Some((batch_index * per_batch + row) as i64))
                        .collect(),
                    (0..per_batch).map(|_| Some("x")).collect(),
                    (0..per_batch).map(|_| Some(1.5)).collect(),
                )
            })
            .collect()
    }

    /// Six batches exceed the inline range, so the trailing batches are
    /// dispatched to workers; the rows must still come back in input order.
    #[test]
    fn parallel_filter_and_project_preserve_input_order() {
        let predicate = ScalarExpr::Binary {
            op: BinaryOp::NotEq,
            left: Box::new(column(0, DataType::Int64)),
            right: Box::new(ScalarExpr::Literal(Value::Int64(7))),
        };
        let input = stream(id_batches(6, 5));
        let ctx = parallel_context();
        assert!(ctx.runtime.parallel_enabled());
        let filter = FilterStream::new(input, vec![predicate], ctx.clone());
        let ids: Vec<i64> = filter
            .flat_map(|batch| batch.unwrap().rows().collect::<Vec<_>>())
            .map(|row| match row[0] {
                Value::Int64(id) => id,
                ref other => panic!("unexpected value {other:?}"),
            })
            .collect();
        let expected: Vec<i64> = (0..30).filter(|id| *id != 7).collect();
        assert_eq!(ids, expected);
        assert!(ctx.runtime.pool_started(), "later batches used the pool");

        let projection = ScalarExpr::Binary {
            op: BinaryOp::Add,
            left: Box::new(column(0, DataType::Int64)),
            right: Box::new(ScalarExpr::Literal(Value::Int64(100))),
        };
        let output_schema = Arc::new(Schema::new(vec![Field::new(
            "shifted",
            DataType::Int64,
            true,
        )]));
        let project = ProjectStream::new(
            stream(id_batches(6, 5)),
            vec![projection],
            output_schema,
            parallel_context(),
        );
        let shifted: Vec<i64> = project
            .flat_map(|batch| batch.unwrap().rows().collect::<Vec<_>>())
            .map(|row| match row[0] {
                Value::Int64(id) => id,
                ref other => panic!("unexpected value {other:?}"),
            })
            .collect();
        assert_eq!(shifted, (100..130).collect::<Vec<_>>());
    }

    #[test]
    fn limit_releases_its_upstream_once_satisfied_or_failed() {
        let input = stream(id_batches(3, 4));
        let mut limit = LimitStream::new(input, 5);
        assert_eq!(limit.next().unwrap().unwrap().num_rows(), 4);
        assert_eq!(limit.next().unwrap().unwrap().num_rows(), 1);
        assert!(limit.next().is_none());
        assert_eq!(limit.remaining, 0);

        let mut exact = LimitStream::new(stream(id_batches(3, 4)), 8);
        assert_eq!(exact.next().unwrap().unwrap().num_rows(), 4);
        assert_eq!(exact.next().unwrap().unwrap().num_rows(), 4);
        // The limit was met by whole batches; the producer must already be
        // released even though the consumer has not asked for another batch.
        assert_eq!(exact.remaining, 0);
        assert!(exact.next().is_none());
    }

    #[test]
    fn map_source_reports_an_input_error_in_input_order() {
        let failing: Box<dyn BatchStream> = Box::new(
            vec![
                Ok(batch(vec![Some(1)], vec![Some("a")], vec![Some(1.0)])),
                Err(Error::semantic("bad row")),
            ]
            .into_iter(),
        );
        let transform: Arc<dyn Fn(Batch) -> Result<Vec<Batch>> + Send + Sync> =
            Arc::new(|batch| Ok(vec![batch]));
        let mut source = map_source(failing, transform);
        let first = source().unwrap()();
        assert_eq!(first.value.len(), 1);
        assert!(first.error.is_none());
        let second = source().unwrap()();
        assert!(second.value.is_empty());
        assert_eq!(second.error.unwrap().to_string(), "semantic error: bad row");
        assert!(source().is_none(), "the source stops after an input error");
    }
}
