//! Streaming operators that transform batches one at a time.
//!
//! Each stateless operator (filter, filter-project, project) keeps its
//! per-batch logic in one function that both execution paths call: the serial
//! path runs it on the input batch directly, and the parallel path runs it as
//! a task through [`BatchTaskStream`]. The two paths therefore cannot drift
//! apart, and differ only in which thread evaluates a batch.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use sqlson_planner::{ScalarExpr, SetOperator};
use sqlson_types::{
    Array, ArrayBuilder, Batch, BatchStream, DataType, Error, Key, Result, Schema, SelectionVector,
    StringDictionary, Value,
};

use crate::eval::{evaluate, evaluate_selected};
use crate::parallel::{BatchTaskStream, TaskOutput, TaskSource};
use crate::{EvalContext, ExecutionBudget, MemoryTracker};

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
    budget: Arc<ExecutionBudget>,
    transform: Arc<dyn Fn(Batch) -> Result<Vec<Batch>> + Send + Sync>,
) -> TaskSource<Vec<Batch>> {
    let mut exhausted = false;
    Box::new(move || {
        if exhausted {
            return None;
        }
        if let Err(error) = budget.check() {
            exhausted = true;
            return Some(Box::new(move || TaskOutput::failed(Vec::new(), error)));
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
                let budget = Arc::clone(&budget);
                Some(Box::new(move || {
                    TaskOutput::catching_panics(|| {
                        if let Err(error) = budget.check() {
                            return TaskOutput::failed(Vec::new(), error);
                        }
                        match transform(batch) {
                            Ok(value) => TaskOutput::ok(value),
                            Err(error) => TaskOutput::failed(Vec::new(), error),
                        }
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
        map_source(input, Arc::clone(runtime.budget()), Arc::new(transform)),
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

/// Skips `offset` leading rows and truncates the input after `limit` rows.
///
/// Once the limit is satisfied, or the input fails, the upstream stream is
/// dropped. A parallel upstream cancels its outstanding work at that moment,
/// so rows beyond the limit are neither computed nor reported, and an error
/// that only a skipped row would have raised never surfaces.
pub(crate) struct LimitStream {
    input: Box<dyn BatchStream>,
    skip: usize,
    remaining: Option<usize>,
}

impl LimitStream {
    pub(crate) fn new(input: Box<dyn BatchStream>, limit: Option<usize>, offset: usize) -> Self {
        Self {
            input,
            skip: offset,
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
        if self.remaining == Some(0) {
            self.release();
            return None;
        }
        loop {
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
            let rows = batch.num_rows();
            if rows == 0 {
                continue;
            }
            if self.skip >= rows {
                self.skip -= rows;
                continue;
            }
            let start = self.skip;
            self.skip = 0;
            let available = rows - start;
            if let Some(remaining) = self.remaining {
                if available >= remaining {
                    // This batch satisfies the limit: nothing upstream can be
                    // observed any more, so release the producer first.
                    let selection = SelectionVector::from_range(start, start + remaining);
                    self.remaining = Some(0);
                    self.release();
                    return Some(batch.take_selection(&selection));
                }
                self.remaining = Some(remaining - available);
            }
            if start == 0 {
                return Some(Ok(batch));
            }
            let selection = SelectionVector::from_range(start, rows);
            return Some(batch.take_selection(&selection));
        }
    }
}

/// Emits one zero-column batch representing a single logical row.
pub(crate) struct EmptyRelationStream {
    emitted: bool,
}

impl EmptyRelationStream {
    pub(crate) fn new() -> Self {
        Self { emitted: false }
    }
}

impl Iterator for EmptyRelationStream {
    type Item = Result<Batch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.emitted {
            return None;
        }
        self.emitted = true;
        Some(Ok(Batch::empty_columns(1)))
    }
}

enum SetOpState {
    UnionAll {
        left: Box<dyn BatchStream>,
        right: Box<dyn BatchStream>,
        left_done: bool,
    },
    UnionDistinct {
        left: Box<dyn BatchStream>,
        right: Box<dyn BatchStream>,
        left_done: bool,
        seen: HashSet<Vec<Key>>,
    },
    IntersectDistinct {
        left: Box<dyn BatchStream>,
        right_keys: HashSet<Vec<Key>>,
    },
    IntersectAll {
        left: Box<dyn BatchStream>,
        right_counts: HashMap<Vec<Key>, usize>,
    },
    ExceptDistinct {
        left: Box<dyn BatchStream>,
        right_keys: HashSet<Vec<Key>>,
    },
    ExceptAll {
        left: Box<dyn BatchStream>,
        right_counts: HashMap<Vec<Key>, usize>,
    },
    Done,
}

/// Combines two streams according to SQL `UNION`, `INTERSECT`, or `EXCEPT`
/// semantics, widening branch columns to the unified output schema.
pub(crate) struct SetOpStream {
    state: SetOpState,
    schema: Arc<Schema>,
    memory: MemoryTracker,
}

impl SetOpStream {
    pub(crate) fn new(
        op: SetOperator,
        all: bool,
        left: Box<dyn BatchStream>,
        right: Box<dyn BatchStream>,
        schema: Arc<Schema>,
        budget: Arc<ExecutionBudget>,
    ) -> Result<Self> {
        let mut memory = budget.tracker();
        let state = match (op, all) {
            (SetOperator::Union, true) => SetOpState::UnionAll {
                left,
                right,
                left_done: false,
            },
            (SetOperator::Union, false) => SetOpState::UnionDistinct {
                left,
                right,
                left_done: false,
                seen: HashSet::new(),
            },
            (SetOperator::Intersect, false) => SetOpState::IntersectDistinct {
                left,
                right_keys: collect_key_set(right, &schema, &mut memory)?,
            },
            (SetOperator::Intersect, true) => SetOpState::IntersectAll {
                left,
                right_counts: collect_key_counts(right, &schema, &mut memory)?,
            },
            (SetOperator::Except, false) => SetOpState::ExceptDistinct {
                left,
                right_keys: collect_key_set(right, &schema, &mut memory)?,
            },
            (SetOperator::Except, true) => SetOpState::ExceptAll {
                left,
                right_counts: collect_key_counts(right, &schema, &mut memory)?,
            },
        };
        Ok(Self {
            state,
            schema,
            memory,
        })
    }
}

fn coerce_batch_to_schema(batch: Batch, schema: &Arc<Schema>) -> Result<Batch> {
    if batch.num_columns() != schema.len() {
        return Err(Error::Internal(format!(
            "set operation branch produced {} columns, expected {}",
            batch.num_columns(),
            schema.len()
        )));
    }
    let rows = batch.num_rows();
    let mut columns = Vec::with_capacity(schema.len());
    for (index, field) in schema.fields().iter().enumerate() {
        let source = batch.column(index)?;
        if source.data_type() == field.data_type || source.data_type() == DataType::Null {
            columns.push(source.clone());
        } else {
            let mut builder = ArrayBuilder::with_capacity(field.data_type, rows);
            builder.append_array(source)?;
            columns.push(builder.finish());
        }
    }
    Batch::try_new(Arc::clone(schema), columns)
}

fn batch_row_key(batch: &Batch, row: usize) -> Result<Vec<Key>> {
    let mut key = Vec::with_capacity(batch.num_columns());
    for col in 0..batch.num_columns() {
        key.push(batch.column(col)?.value_ref(row).to_key());
    }
    Ok(key)
}

fn key_row_bytes(key: &[Key]) -> usize {
    std::mem::size_of::<Vec<Key>>()
        .saturating_add(16)
        .saturating_add(
            key.iter()
                .map(Key::estimated_memory_bytes)
                .fold(0usize, usize::saturating_add),
        )
}

fn collect_key_set(
    stream: Box<dyn BatchStream>,
    schema: &Arc<Schema>,
    memory: &mut MemoryTracker,
) -> Result<HashSet<Vec<Key>>> {
    let mut keys = HashSet::new();
    for batch in stream {
        memory.check()?;
        let batch = coerce_batch_to_schema(batch?, schema)?;
        for row in 0..batch.num_rows() {
            let key = batch_row_key(&batch, row)?;
            if !keys.contains(&key) {
                memory.grow(key_row_bytes(&key))?;
                keys.insert(key);
            }
        }
    }
    Ok(keys)
}

fn collect_key_counts(
    stream: Box<dyn BatchStream>,
    schema: &Arc<Schema>,
    memory: &mut MemoryTracker,
) -> Result<HashMap<Vec<Key>, usize>> {
    let mut counts = HashMap::new();
    for batch in stream {
        memory.check()?;
        let batch = coerce_batch_to_schema(batch?, schema)?;
        for row in 0..batch.num_rows() {
            let key = batch_row_key(&batch, row)?;
            if let Some(count) = counts.get_mut(&key) {
                *count += 1;
            } else {
                memory.grow(key_row_bytes(&key))?;
                counts.insert(key, 1);
            }
        }
    }
    Ok(counts)
}

fn next_union_batch(
    left: &mut Box<dyn BatchStream>,
    right: &mut Box<dyn BatchStream>,
    left_done: &mut bool,
) -> Option<Result<Batch>> {
    loop {
        let next = if *left_done {
            right.next()
        } else {
            left.next()
        };
        match next {
            Some(item) => return Some(item),
            None if !*left_done => *left_done = true,
            None => return None,
        }
    }
}

impl Iterator for SetOpStream {
    type Item = Result<Batch>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Err(error) = self.memory.check() {
                self.state = SetOpState::Done;
                return Some(Err(error));
            }
            match &mut self.state {
                SetOpState::Done => return None,
                SetOpState::UnionAll {
                    left,
                    right,
                    left_done,
                } => match next_union_batch(left, right, left_done) {
                    None => {
                        self.state = SetOpState::Done;
                        return None;
                    }
                    Some(Err(error)) => {
                        self.state = SetOpState::Done;
                        return Some(Err(error));
                    }
                    Some(Ok(batch)) => {
                        if batch.num_rows() == 0 {
                            continue;
                        }
                        return Some(coerce_batch_to_schema(batch, &self.schema));
                    }
                },
                SetOpState::UnionDistinct {
                    left,
                    right,
                    left_done,
                    seen,
                } => match next_union_batch(left, right, left_done) {
                    None => {
                        self.state = SetOpState::Done;
                        return None;
                    }
                    Some(Err(error)) => {
                        self.state = SetOpState::Done;
                        return Some(Err(error));
                    }
                    Some(Ok(batch)) => {
                        let batch = match coerce_batch_to_schema(batch, &self.schema) {
                            Ok(batch) => batch,
                            Err(error) => {
                                self.state = SetOpState::Done;
                                return Some(Err(error));
                            }
                        };
                        let mut selection = SelectionVector::with_capacity(batch.num_rows());
                        for row in 0..batch.num_rows() {
                            match batch_row_key(&batch, row) {
                                Ok(key) => {
                                    if !seen.contains(&key) {
                                        if let Err(error) = self.memory.grow(key_row_bytes(&key)) {
                                            self.state = SetOpState::Done;
                                            return Some(Err(error));
                                        }
                                        seen.insert(key);
                                        selection.push(row);
                                    }
                                }
                                Err(error) => {
                                    self.state = SetOpState::Done;
                                    return Some(Err(error));
                                }
                            }
                        }
                        if selection.is_empty() {
                            continue;
                        }
                        return Some(batch.take_selection(&selection));
                    }
                },
                SetOpState::IntersectDistinct { left, right_keys } => match left.next() {
                    None => {
                        self.state = SetOpState::Done;
                        return None;
                    }
                    Some(Err(error)) => {
                        self.state = SetOpState::Done;
                        return Some(Err(error));
                    }
                    Some(Ok(batch)) => {
                        let batch = match coerce_batch_to_schema(batch, &self.schema) {
                            Ok(batch) => batch,
                            Err(error) => {
                                self.state = SetOpState::Done;
                                return Some(Err(error));
                            }
                        };
                        let mut selection = SelectionVector::with_capacity(batch.num_rows());
                        for row in 0..batch.num_rows() {
                            match batch_row_key(&batch, row) {
                                Ok(key) => {
                                    if right_keys.remove(&key) {
                                        selection.push(row);
                                    }
                                }
                                Err(error) => {
                                    self.state = SetOpState::Done;
                                    return Some(Err(error));
                                }
                            }
                        }
                        if selection.is_empty() {
                            continue;
                        }
                        return Some(batch.take_selection(&selection));
                    }
                },
                SetOpState::IntersectAll { left, right_counts } => match left.next() {
                    None => {
                        self.state = SetOpState::Done;
                        return None;
                    }
                    Some(Err(error)) => {
                        self.state = SetOpState::Done;
                        return Some(Err(error));
                    }
                    Some(Ok(batch)) => {
                        let batch = match coerce_batch_to_schema(batch, &self.schema) {
                            Ok(batch) => batch,
                            Err(error) => {
                                self.state = SetOpState::Done;
                                return Some(Err(error));
                            }
                        };
                        let mut selection = SelectionVector::with_capacity(batch.num_rows());
                        for row in 0..batch.num_rows() {
                            match batch_row_key(&batch, row) {
                                Ok(key) => {
                                    if let Some(count) = right_counts.get_mut(&key) {
                                        if *count > 0 {
                                            *count -= 1;
                                            selection.push(row);
                                        }
                                    }
                                }
                                Err(error) => {
                                    self.state = SetOpState::Done;
                                    return Some(Err(error));
                                }
                            }
                        }
                        if selection.is_empty() {
                            continue;
                        }
                        return Some(batch.take_selection(&selection));
                    }
                },
                SetOpState::ExceptDistinct { left, right_keys } => match left.next() {
                    None => {
                        self.state = SetOpState::Done;
                        return None;
                    }
                    Some(Err(error)) => {
                        self.state = SetOpState::Done;
                        return Some(Err(error));
                    }
                    Some(Ok(batch)) => {
                        let batch = match coerce_batch_to_schema(batch, &self.schema) {
                            Ok(batch) => batch,
                            Err(error) => {
                                self.state = SetOpState::Done;
                                return Some(Err(error));
                            }
                        };
                        let mut selection = SelectionVector::with_capacity(batch.num_rows());
                        for row in 0..batch.num_rows() {
                            match batch_row_key(&batch, row) {
                                Ok(key) => {
                                    if !right_keys.contains(&key) {
                                        if let Err(error) = self.memory.grow(key_row_bytes(&key)) {
                                            self.state = SetOpState::Done;
                                            return Some(Err(error));
                                        }
                                        right_keys.insert(key);
                                        selection.push(row);
                                    }
                                }
                                Err(error) => {
                                    self.state = SetOpState::Done;
                                    return Some(Err(error));
                                }
                            }
                        }
                        if selection.is_empty() {
                            continue;
                        }
                        return Some(batch.take_selection(&selection));
                    }
                },
                SetOpState::ExceptAll { left, right_counts } => match left.next() {
                    None => {
                        self.state = SetOpState::Done;
                        return None;
                    }
                    Some(Err(error)) => {
                        self.state = SetOpState::Done;
                        return Some(Err(error));
                    }
                    Some(Ok(batch)) => {
                        let batch = match coerce_batch_to_schema(batch, &self.schema) {
                            Ok(batch) => batch,
                            Err(error) => {
                                self.state = SetOpState::Done;
                                return Some(Err(error));
                            }
                        };
                        let mut selection = SelectionVector::with_capacity(batch.num_rows());
                        for row in 0..batch.num_rows() {
                            match batch_row_key(&batch, row) {
                                Ok(key) => {
                                    if let Some(count) = right_counts.get_mut(&key) {
                                        if *count > 0 {
                                            *count -= 1;
                                            continue;
                                        }
                                    }
                                    selection.push(row);
                                }
                                Err(error) => {
                                    self.state = SetOpState::Done;
                                    return Some(Err(error));
                                }
                            }
                        }
                        if selection.is_empty() {
                            continue;
                        }
                        return Some(batch.take_selection(&selection));
                    }
                },
            }
        }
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
    memory: MemoryTracker,
}

impl DistinctStream {
    pub(crate) fn new(input: Box<dyn BatchStream>, budget: Arc<ExecutionBudget>) -> Self {
        Self {
            input,
            seen: HashSet::new(),
            dictionary: StringDictionary::new(),
            memory: budget.tracker(),
        }
    }
}

impl Iterator for DistinctStream {
    type Item = Result<Batch>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Err(error) = self.memory.check() {
                return Some(Err(error));
            }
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
                    if let Err(error) = self.memory.grow(key_row_bytes(&key)) {
                        return Some(Err(error));
                    }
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
        let mut distinct = DistinctStream::new(
            projected,
            ExecutionBudget::from_config(crate::ExecutionConfig::default()),
        );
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
        let mut limit = LimitStream::new(input, Some(5), 0);
        assert_eq!(limit.next().unwrap().unwrap().num_rows(), 4);
        assert_eq!(limit.next().unwrap().unwrap().num_rows(), 1);
        assert!(limit.next().is_none());
        assert_eq!(limit.remaining, Some(0));

        let mut exact = LimitStream::new(stream(id_batches(3, 4)), Some(8), 0);
        assert_eq!(exact.next().unwrap().unwrap().num_rows(), 4);
        assert_eq!(exact.next().unwrap().unwrap().num_rows(), 4);
        // The limit was met by whole batches; the producer must already be
        // released even though the consumer has not asked for another batch.
        assert_eq!(exact.remaining, Some(0));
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
        let mut source = map_source(
            failing,
            ExecutionBudget::from_config(crate::ExecutionConfig::default()),
            transform,
        );
        let first = source().unwrap()();
        assert_eq!(first.value.len(), 1);
        assert!(first.error.is_none());
        let second = source().unwrap()();
        assert!(second.value.is_empty());
        assert_eq!(second.error.unwrap().to_string(), "semantic error: bad row");
        assert!(source().is_none(), "the source stops after an input error");
    }
}
