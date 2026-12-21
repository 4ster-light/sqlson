//! Streaming operators that transform batches one at a time.

use std::collections::HashSet;
use std::sync::Arc;

use sqlson_planner::ScalarExpr;
use sqlson_types::{Batch, BatchStream, Key, Result, Schema, Value};

use crate::EvalContext;
use crate::eval::evaluate;

/// Applies one or more predicates to every batch.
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

            let mut keep = vec![true; batch.num_rows()];
            for predicate in &self.predicates {
                let mask = match evaluate(predicate, &batch, &self.ctx) {
                    Ok(mask) => mask,
                    Err(error) => return Some(Err(error)),
                };
                for (row, keep) in keep.iter_mut().enumerate() {
                    if *keep {
                        *keep = matches!(mask.value(row), Some(Value::Boolean(true)));
                    }
                }
            }

            let selection: Vec<usize> = keep
                .iter()
                .enumerate()
                .filter_map(|(row, keep)| keep.then_some(row))
                .collect();
            if selection.is_empty() {
                continue;
            }
            return Some(take_rows(&batch, &selection));
        }
    }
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
        let selection: Vec<usize> = (0..self.remaining).collect();
        self.remaining = 0;
        Some(take_rows(&batch, &selection))
    }
}

/// Gathers selected rows from `batch` into a new batch.
pub(crate) fn take_rows(batch: &Batch, selection: &[usize]) -> Result<Batch> {
    let mut columns = Vec::with_capacity(batch.num_columns());
    for index in 0..batch.num_columns() {
        columns.push(batch.column(index)?.take(selection));
    }
    Batch::try_new(Arc::clone(batch.schema()), columns)
}

/// Materializes one row of `batch` as owned values.
pub(crate) fn row_values(batch: &Batch, row: usize) -> Result<Vec<Value>> {
    batch.row(row).ok_or_else(|| {
        sqlson_types::Error::Internal(format!("row {row} is out of bounds for the batch"))
    })
}

/// Deduplicates rows over all columns, remembering rows seen in earlier
/// batches.
pub(crate) struct DistinctStream {
    input: Box<dyn BatchStream>,
    seen: HashSet<Vec<Key>>,
}

impl DistinctStream {
    pub(crate) fn new(input: Box<dyn BatchStream>) -> Self {
        Self {
            input,
            seen: HashSet::new(),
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
            let mut selection = Vec::new();
            for (row, values) in batch.rows().enumerate() {
                if self.seen.insert(Key::from_values(&values)) {
                    selection.push(row);
                }
            }
            if selection.is_empty() {
                continue;
            }
            return Some(take_rows(&batch, &selection));
        }
    }
}
