//! Streaming operators that transform batches one at a time.

use std::collections::HashSet;
use std::sync::Arc;

use sqlson_planner::ScalarExpr;
use sqlson_types::{
    Array, Batch, BatchStream, Error, Key, Result, Schema, SelectionVector, StringDictionary, Value,
};

use crate::EvalContext;
use crate::eval::{evaluate, evaluate_selected};

/// Applies one or more predicates to every batch.
///
/// The predicate is evaluated against the full batch and produces a
/// [`SelectionVector`]; only selected rows are gathered into the output batch.
pub(crate) struct FilterStream {
    input: Box<dyn BatchStream>,
    predicates: Vec<ScalarExpr>,
    ctx: EvalContext,
}

impl FilterStream {
    pub(crate) fn new(
        input: Box<dyn BatchStream>,
        predicates: Vec<ScalarExpr>,
        ctx: EvalContext,
    ) -> Self {
        Self {
            input,
            predicates,
            ctx,
        }
    }
}

impl Iterator for FilterStream {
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

            let selection = match predicate_selection(&batch, &self.predicates, &self.ctx) {
                Ok(selection) => selection,
                Err(error) => return Some(Err(error)),
            };
            if selection.is_empty() {
                continue;
            }
            return Some(batch.take_selection(&selection));
        }
    }
}

/// Applies predicates and projection expressions in one pass.
///
/// This is the late-materialization path: predicates run over the full input
/// batch to produce a selection vector, then only columns referenced by the
/// projection are gathered for selected rows. Predicate-only columns are never
/// copied into an intermediate batch.
pub(crate) struct FilterProjectStream {
    input: Box<dyn BatchStream>,
    predicates: Vec<ScalarExpr>,
    exprs: Vec<ScalarExpr>,
    schema: Arc<Schema>,
    ctx: EvalContext,
}

impl FilterProjectStream {
    pub(crate) fn new(
        input: Box<dyn BatchStream>,
        predicates: Vec<ScalarExpr>,
        exprs: Vec<ScalarExpr>,
        schema: Arc<Schema>,
        ctx: EvalContext,
    ) -> Self {
        Self {
            input,
            predicates,
            exprs,
            schema,
            ctx,
        }
    }

    fn project(&self, batch: &Batch, selection: &SelectionVector) -> Result<Batch> {
        let mut columns = Vec::with_capacity(self.exprs.len());
        for expr in &self.exprs {
            columns.push(evaluate_selected(expr, batch, selection, &self.ctx)?);
        }
        Batch::try_new(Arc::clone(&self.schema), columns)
    }
}

impl Iterator for FilterProjectStream {
    type Item = Result<Batch>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let batch = match self.input.next() {
                None => return None,
                Some(Err(error)) => return Some(Err(error)),
                Some(Ok(batch)) => batch,
            };
            if batch.num_rows() == 0 {
                let empty = SelectionVector::new();
                return Some(self.project(&batch, &empty));
            }
            let selection = match predicate_selection(&batch, &self.predicates, &self.ctx) {
                Ok(selection) => selection,
                Err(error) => return Some(Err(error)),
            };
            if selection.is_empty() {
                continue;
            }
            return Some(self.project(&batch, &selection));
        }
    }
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
    input: Box<dyn BatchStream>,
    exprs: Vec<ScalarExpr>,
    schema: Arc<Schema>,
    ctx: EvalContext,
}

impl ProjectStream {
    pub(crate) fn new(
        input: Box<dyn BatchStream>,
        exprs: Vec<ScalarExpr>,
        schema: Arc<Schema>,
        ctx: EvalContext,
    ) -> Self {
        Self {
            input,
            exprs,
            schema,
            ctx,
        }
    }
}

impl Iterator for ProjectStream {
    type Item = Result<Batch>;

    fn next(&mut self) -> Option<Self::Item> {
        let batch = match self.input.next() {
            None => return None,
            Some(Err(error)) => return Some(Err(error)),
            Some(Ok(batch)) => batch,
        };
        let mut columns = Vec::with_capacity(self.exprs.len());
        for expr in &self.exprs {
            match evaluate(expr, &batch, &self.ctx) {
                Ok(column) => columns.push(column),
                Err(error) => return Some(Err(error)),
            }
        }
        Some(Batch::try_new(Arc::clone(&self.schema), columns))
    }
}

/// Truncates the input after a number of rows.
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
}

impl Iterator for LimitStream {
    type Item = Result<Batch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        let batch = match self.input.next() {
            None => return None,
            Some(Err(error)) => return Some(Err(error)),
            Some(Ok(batch)) => batch,
        };
        if batch.num_rows() <= self.remaining {
            self.remaining -= batch.num_rows();
            return Some(Ok(batch));
        }
        let selection = SelectionVector::from_range(0, self.remaining);
        self.remaining = 0;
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
}
