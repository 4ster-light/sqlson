//! Radix-partitioned, dictionary-accelerated hash join.
//!
//! The build side is materialized column by column. Join keys are canonicalised
//! into encoded columns matching exact [`sqlson_types::Key`] equality; text keys
//! are interned in a shared string dictionary so dotted probe rows hash and
//! compare dense codes rather than allocating owned strings. Build rows are
//! partitioned into a small radix table by key hash, and probe rows visit only
//! their partition while retaining probe order (and build order for duplicate
//! keys).
//!
//! Build keys containing nulls never match, and null keys on the probe side
//! never match either, which is the SQL equality semantics for nulls. `ON`
//! conjuncts that are not equality keys are evaluated over the candidate
//! pairs of each probe row, so rows of the preserved side still survive when
//! no pair satisfies the condition.

use std::collections::{HashMap, VecDeque};
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use sqlson_planner::{JoinType, ScalarExpr};
use sqlson_types::{
    Array, ArrayBuilder, BATCH_SIZE, Batch, BatchStream, DataType, Error, Key, Result, Schema,
    StringDictionary, Value, ValueRef,
};

use crate::eval::{constant_array, evaluate};
use crate::parallel::{BatchTaskStream, TaskOutput, TaskSource};
use crate::{EvalContext, MemoryTracker};

/// Probe batches evaluated on the calling thread before probing moves to
/// workers.
const PROBE_INLINE_BATCHES: usize = 2;

/// One key column encoded for hashing and equality.
///
/// Non-text values keep their exact canonical [`Key`], so mixed
/// `int64`/`float64`/`decimal` keys compare and hash exactly across types,
/// including boundary values beyond `2^53`. Text values are stored as
/// [`StringDictionary`] codes so no per-row owned string key is allocated.
#[derive(Debug)]
enum EncodedKeyColumn {
    Canonical(Vec<Option<Key>>),
    Utf8(Vec<Option<u32>>),
    Null(usize),
    Empty,
}

impl EncodedKeyColumn {
    fn new() -> Self {
        Self::Empty
    }

    fn append_build(&mut self, array: &Array, dictionary: &mut StringDictionary) -> Result<()> {
        match array {
            Array::Utf8(source) => self.append_build_utf8(source, dictionary),
            Array::Null(rows) => {
                self.append_null(*rows);
                Ok(())
            }
            other => self.append_build_canonical(other),
        }
    }

    fn append_build_utf8(
        &mut self,
        source: &[Option<String>],
        dictionary: &mut StringDictionary,
    ) -> Result<()> {
        match self {
            Self::Empty => *self = Self::Utf8(Vec::with_capacity(source.len())),
            Self::Null(rows) => {
                let rows = *rows;
                *self = Self::Utf8(vec![None; rows]);
            }
            Self::Utf8(_) => {}
            Self::Canonical(_) => {
                return Err(Error::Internal(
                    "join key column type changed between batches".to_string(),
                ));
            }
        }
        let Self::Utf8(codes) = self else {
            return Err(Error::Internal(
                "join key column is not a text column".to_string(),
            ));
        };
        codes.reserve(source.len());
        for value in source {
            codes.push(match value {
                Some(text) => Some(dictionary.intern(text)?),
                None => None,
            });
        }
        Ok(())
    }

    fn append_build_canonical(&mut self, array: &Array) -> Result<()> {
        let encoded = canonical_values(array);
        match self {
            Self::Empty => *self = Self::Canonical(encoded),
            Self::Canonical(values) => values.extend(encoded),
            Self::Null(rows) => {
                let rows = *rows;
                let mut values = vec![None; rows];
                values.extend(encoded);
                *self = Self::Canonical(values);
            }
            Self::Utf8(_) => {
                return Err(Error::Internal(
                    "join key column type changed between batches".to_string(),
                ));
            }
        }
        Ok(())
    }

    fn append_null(&mut self, rows: usize) {
        match self {
            Self::Empty => *self = Self::Null(rows),
            Self::Null(len) => *len += rows,
            Self::Canonical(values) => values.resize(values.len() + rows, None),
            Self::Utf8(codes) => codes.resize(codes.len() + rows, None),
        }
    }

    fn finish(self) -> Self {
        match self {
            Self::Empty => Self::Null(0),
            other => other,
        }
    }

    fn encode_probe(array: &Array, dictionary: &StringDictionary) -> Self {
        match array {
            Array::Utf8(source) => Self::Utf8(
                source
                    .iter()
                    .map(|value| value.as_deref().and_then(|text| dictionary.lookup(text)))
                    .collect(),
            ),
            Array::Null(rows) => Self::Null(*rows),
            other => Self::Canonical(canonical_values(other)),
        }
    }
}

fn canonical_values(array: &Array) -> Vec<Option<Key>> {
    (0..array.len())
        .map(|row| {
            let value = array.value_ref(row);
            if matches!(value, ValueRef::Null) {
                None
            } else {
                Some(value.to_key())
            }
        })
        .collect()
}

fn finish_hash(mut hash: u64) -> u64 {
    hash ^= hash >> 30;
    hash = hash.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    hash ^= hash >> 27;
    hash = hash.wrapping_mul(0x94D0_49BB_1331_11EB);
    hash ^ (hash >> 31)
}

struct RowHasher {
    state: u64,
}

impl RowHasher {
    fn new() -> Self {
        Self {
            state: 0xCBF2_9CE4_8422_2325,
        }
    }

    fn mix(&mut self, value: u64) {
        self.state = (self.state ^ value).wrapping_mul(0x0000_0100_0000_01B3);
    }
}

impl Hasher for RowHasher {
    fn finish(&self) -> u64 {
        finish_hash(self.state)
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.mix(u64::from(*byte));
        }
    }

    fn write_u8(&mut self, value: u8) {
        self.mix(u64::from(value));
    }

    fn write_u32(&mut self, value: u32) {
        self.mix(u64::from(value));
    }

    fn write_u64(&mut self, value: u64) {
        self.mix(value);
    }

    fn write_i64(&mut self, value: i64) {
        self.mix(value as u64);
    }

    fn write_u128(&mut self, value: u128) {
        self.mix(value as u64);
        self.mix((value >> 64) as u64);
    }

    fn write_i128(&mut self, value: i128) {
        self.write_u128(value as u128);
    }
}

fn row_hash(columns: &[EncodedKeyColumn], row: usize) -> Option<u64> {
    let mut hasher = RowHasher::new();
    for (index, column) in columns.iter().enumerate() {
        hasher.write_u64(index as u64);
        match column {
            EncodedKeyColumn::Canonical(values) => {
                let key = values.get(row)?.as_ref()?;
                key.hash(&mut hasher);
            }
            EncodedKeyColumn::Utf8(codes) => {
                let code = codes.get(row)?.as_ref()?;
                hasher.write_u8(6);
                hasher.write_u32(*code);
            }
            EncodedKeyColumn::Null(_) | EncodedKeyColumn::Empty => return None,
        }
    }
    Some(finish_hash(hasher.state))
}

fn keys_equal(
    build_columns: &[EncodedKeyColumn],
    build_row: usize,
    probe_columns: &[EncodedKeyColumn],
    probe_row: usize,
) -> bool {
    if build_columns.len() != probe_columns.len() {
        return false;
    }
    for (build, probe) in build_columns.iter().zip(probe_columns) {
        match (build, probe) {
            (EncodedKeyColumn::Canonical(build), EncodedKeyColumn::Canonical(probe)) => {
                match (build.get(build_row), probe.get(probe_row)) {
                    (Some(Some(build)), Some(Some(probe))) => {
                        if build != probe {
                            return false;
                        }
                    }
                    _ => return false,
                }
            }
            (EncodedKeyColumn::Utf8(build), EncodedKeyColumn::Utf8(probe)) => {
                match (build.get(build_row), probe.get(probe_row)) {
                    (Some(Some(build)), Some(Some(probe))) => {
                        if build != probe {
                            return false;
                        }
                    }
                    _ => return false,
                }
            }
            _ => return false,
        }
    }
    true
}

/// Radix partition count chosen from an estimated or actual build row count.
///
/// A finite set of partitions keeps the shared build table small and cache
/// friendly for large joins. The choice never affects results.
pub(crate) fn radix_bits_for_rows(rows: usize) -> u8 {
    if rows <= 1_024 {
        4
    } else if rows <= 65_536 {
        6
    } else {
        8
    }
}

fn bucket_for(hash: u64, radix_bits: u8) -> usize {
    if radix_bits == 0 {
        0
    } else {
        (hash >> (64 - u32::from(radix_bits))) as usize
    }
}

/// Immutable build side plus the probe parameters shared by every probe task.
struct JoinState {
    right_columns: Vec<Array>,
    build_keys: Vec<EncodedKeyColumn>,
    dictionary: StringDictionary,
    partitions: Vec<HashMap<u64, Vec<usize>>>,
    radix_bits: u8,
    left_keys: Vec<ScalarExpr>,
    filter: Option<ScalarExpr>,
    join_type: JoinType,
    schema: Arc<Schema>,
    left_width: usize,
    right_width: usize,
    /// Which build rows matched, for RIGHT and FULL joins. Probe tasks mark
    /// matches atomically; the unmatched tail is read after they all finish.
    matched_right: Option<Vec<AtomicBool>>,
    ctx: EvalContext,
    _memory: MemoryTracker,
}

/// Joins its left input against a fully materialized right input.
///
/// The build side is materialized serially while the stream is constructed.
/// Probing is a pure function of one probe batch, so with workers available
/// the probe batches run as ordered tasks against the shared build side.
pub(crate) struct HashJoinStream {
    state: Arc<JoinState>,
    /// Serial probe input, when probing inline.
    input: Option<Box<dyn BatchStream>>,
    /// Parallel probe stream, when probing on workers.
    probe: Option<BatchTaskStream>,
    pending: VecDeque<Batch>,
    done: bool,
    tail_emitted: bool,
}

impl HashJoinStream {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        left_input: Box<dyn BatchStream>,
        right_input: Box<dyn BatchStream>,
        join_type: JoinType,
        left_keys: Vec<ScalarExpr>,
        right_keys: Vec<ScalarExpr>,
        filter: Option<ScalarExpr>,
        schema: Arc<Schema>,
        right_width: usize,
        build_rows_hint: Option<usize>,
        ctx: EvalContext,
    ) -> Result<Self> {
        let left_width = schema.len().saturating_sub(right_width);
        let right_types: Vec<DataType> = schema
            .fields()
            .iter()
            .skip(left_width)
            .map(|field| field.data_type)
            .collect();
        if right_types.len() != right_width {
            return Err(Error::Internal(format!(
                "join schema has {} right columns, expected {right_width}",
                right_types.len()
            )));
        }

        let radix_bits = radix_bits_for_rows(build_rows_hint.unwrap_or(0));
        let mut partitions: Vec<HashMap<u64, Vec<usize>>> = (0..(1usize << radix_bits))
            .map(|_| HashMap::new())
            .collect();
        let mut build_keys: Vec<EncodedKeyColumn> =
            right_keys.iter().map(|_| EncodedKeyColumn::new()).collect();
        let mut dictionary = StringDictionary::new();
        let mut right_builders: Vec<ArrayBuilder> = right_types
            .iter()
            .map(|data_type| ArrayBuilder::new(*data_type))
            .collect();
        let mut memory = ctx.runtime.budget().tracker();
        let mut right_rows = 0usize;

        for batch in right_input {
            memory.check()?;
            let batch = batch?;
            let row_overhead = batch.num_rows().saturating_mul(24);
            memory.grow(batch.estimated_memory_bytes().saturating_add(row_overhead))?;
            let mut key_arrays = Vec::with_capacity(right_keys.len());
            for expr in &right_keys {
                key_arrays.push(evaluate(expr, &batch, &ctx)?);
            }
            for (column, array) in build_keys.iter_mut().zip(&key_arrays) {
                column.append_build(array, &mut dictionary)?;
            }
            for (builder, column_index) in right_builders.iter_mut().zip(0..right_width) {
                builder.append_array(batch.column(column_index)?)?;
            }
            let batch_start = right_rows;
            right_rows += batch.num_rows();
            for row in batch_start..right_rows {
                if let Some(hash) = row_hash(&build_keys, row) {
                    let bucket = bucket_for(hash, radix_bits);
                    partitions[bucket].entry(hash).or_default().push(row);
                }
            }
        }

        let build_keys = build_keys
            .into_iter()
            .map(EncodedKeyColumn::finish)
            .collect();
        let right_columns = right_builders
            .into_iter()
            .map(ArrayBuilder::finish)
            .collect();
        let matched_right = match join_type {
            JoinType::Right | JoinType::Full => {
                Some((0..right_rows).map(|_| AtomicBool::new(false)).collect())
            }
            JoinType::Inner | JoinType::Left => None,
        };
        // Probe batches are independent once the build side is complete.
        // Inline probing keeps tiny joins free of dispatch overhead.
        let parallel = ctx.runtime.parallel_enabled();
        let runtime = Arc::clone(&ctx.runtime);
        let state = Arc::new(JoinState {
            right_columns,
            build_keys,
            dictionary,
            partitions,
            radix_bits,
            left_keys,
            filter,
            join_type,
            schema,
            left_width,
            right_width,
            matched_right,
            ctx,
            _memory: memory,
        });

        let (input, probe) = if parallel {
            let task_state = Arc::clone(&state);
            let budget = Arc::clone(runtime.budget());
            let source: TaskSource<Vec<Batch>> = {
                let mut input = left_input;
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
                            let state = Arc::clone(&task_state);
                            let budget = Arc::clone(&budget);
                            Some(Box::new(move || {
                                TaskOutput::catching_panics(|| {
                                    if let Err(error) = budget.check() {
                                        return TaskOutput::failed(Vec::new(), error);
                                    }
                                    match probe_batch(&state, &batch) {
                                        Ok(batches) => TaskOutput::ok(batches),
                                        Err(error) => TaskOutput::failed(Vec::new(), error),
                                    }
                                })
                            }))
                        }
                    }
                })
            };
            (
                None,
                Some(BatchTaskStream::new(&runtime, PROBE_INLINE_BATCHES, source)),
            )
        } else {
            (Some(left_input), None)
        };

        Ok(Self {
            state,
            input,
            probe,
            pending: VecDeque::new(),
            done: false,
            tail_emitted: false,
        })
    }

    /// Emits build rows that never matched, padded with nulls on the left,
    /// for RIGHT and FULL joins.
    fn emit_unmatched_right(&mut self) -> Result<()> {
        let state = &self.state;
        let unmatched: Vec<usize> = match state.matched_right.as_ref() {
            Some(flags) => flags
                .iter()
                .enumerate()
                .filter(|(_, matched)| !matched.load(Ordering::Acquire))
                .map(|(index, _)| index)
                .collect(),
            None => Vec::new(),
        };
        for chunk in unmatched.chunks(BATCH_SIZE) {
            let rows = chunk.len();
            let right_selector: Vec<Option<usize>> =
                chunk.iter().map(|index| Some(*index)).collect();
            let mut columns = Vec::with_capacity(state.schema.len());
            for field in state.schema.fields().iter().take(state.left_width) {
                columns.push(null_array(field.data_type, rows));
            }
            for column_index in 0..state.right_width {
                let column = state.right_columns.get(column_index).ok_or_else(|| {
                    Error::Internal(format!(
                        "join build column {column_index} is missing from the materialized side"
                    ))
                })?;
                columns.push(column.take_optional(&right_selector));
            }
            self.pending
                .push_back(Batch::try_new(Arc::clone(&state.schema), columns)?);
        }
        Ok(())
    }
}

/// Probes `batch` against the shared build side, producing the join output
/// for its rows in probe order.
///
/// Every probe row visits its matching build rows in build order, so output
/// rows appear in exactly the order a serial probe would produce them.
fn probe_batch(state: &JoinState, batch: &Batch) -> Result<Vec<Batch>> {
    let mut probe_keys = Vec::with_capacity(state.left_keys.len());
    for expr in &state.left_keys {
        let array = evaluate(expr, batch, &state.ctx)?;
        probe_keys.push(EncodedKeyColumn::encode_probe(&array, &state.dictionary));
    }

    let mut batches = Vec::new();
    let mut left_selector: Vec<Option<usize>> = Vec::new();
    let mut right_selector: Vec<Option<usize>> = Vec::new();
    let mut candidates: Vec<usize> = Vec::new();
    let mut passing: Vec<usize> = Vec::new();

    for row in 0..batch.num_rows() {
        candidates.clear();
        if let Some(hash) = row_hash(&probe_keys, row) {
            let bucket = bucket_for(hash, state.radix_bits);
            if let Some(list) = state
                .partitions
                .get(bucket)
                .and_then(|table| table.get(&hash))
            {
                for &build_row in list {
                    if keys_equal(&state.build_keys, build_row, &probe_keys, row) {
                        candidates.push(build_row);
                    }
                }
            }
        }

        passing.clear();
        if !candidates.is_empty() {
            if let Some(filter) = &state.filter {
                passing_candidates(state, batch, row, &candidates, filter, &mut passing)?;
            } else {
                passing.extend_from_slice(&candidates);
            }
        }

        let matched = !passing.is_empty();
        for &right_index in &passing {
            if let Some(flags) = state.matched_right.as_ref() {
                if let Some(flag) = flags.get(right_index) {
                    flag.store(true, Ordering::Release);
                }
            }
            left_selector.push(Some(row));
            right_selector.push(Some(right_index));
            if left_selector.len() >= BATCH_SIZE {
                batches.push(emit_probe_rows(
                    state,
                    batch,
                    &left_selector,
                    &right_selector,
                )?);
                left_selector.clear();
                right_selector.clear();
            }
        }

        if !matched && matches!(state.join_type, JoinType::Left | JoinType::Full) {
            left_selector.push(Some(row));
            right_selector.push(None);
            if left_selector.len() >= BATCH_SIZE {
                batches.push(emit_probe_rows(
                    state,
                    batch,
                    &left_selector,
                    &right_selector,
                )?);
                left_selector.clear();
                right_selector.clear();
            }
        }
    }
    if !left_selector.is_empty() {
        batches.push(emit_probe_rows(
            state,
            batch,
            &left_selector,
            &right_selector,
        )?);
    }
    Ok(batches)
}

fn emit_probe_rows(
    state: &JoinState,
    probe_batch: &Batch,
    left_selector: &[Option<usize>],
    right_selector: &[Option<usize>],
) -> Result<Batch> {
    let mut columns = Vec::with_capacity(state.schema.len());
    for column_index in 0..state.left_width {
        columns.push(
            probe_batch
                .column(column_index)?
                .take_optional(left_selector),
        );
    }
    for column_index in 0..state.right_width {
        let column = state.right_columns.get(column_index).ok_or_else(|| {
            Error::Internal(format!(
                "join build column {column_index} is missing from the materialized side"
            ))
        })?;
        columns.push(column.take_optional(right_selector));
    }
    Batch::try_new(Arc::clone(&state.schema), columns)
}

/// Evaluates the residual `ON` predicate over the candidate pairs of one
/// probe row, building a small vectorized batch for the candidates.
fn passing_candidates(
    state: &JoinState,
    probe_batch: &Batch,
    probe_row: usize,
    candidates: &[usize],
    filter: &ScalarExpr,
    output: &mut Vec<usize>,
) -> Result<()> {
    let rows = candidates.len();
    let mut columns = Vec::with_capacity(state.schema.len());
    for column_index in 0..state.left_width {
        let value = probe_batch
            .column(column_index)?
            .value(probe_row)
            .unwrap_or(Value::Null);
        columns.push(constant_array(&value, rows));
    }
    for column_index in 0..state.right_width {
        let column = state.right_columns.get(column_index).ok_or_else(|| {
            Error::Internal(format!(
                "join build column {column_index} is missing from the materialized side"
            ))
        })?;
        columns.push(column.take(candidates));
    }
    let candidate_batch = Batch::try_new(Arc::clone(&state.schema), columns)?;
    let mask = evaluate(filter, &candidate_batch, &state.ctx)?;
    match mask {
        Array::Boolean(flags) => {
            for (offset, candidate) in candidates.iter().enumerate() {
                if flags.get(offset).copied().flatten() == Some(true) {
                    output.push(*candidate);
                }
            }
        }
        Array::Null(_) => {}
        other => {
            return Err(Error::type_error(format!(
                "join predicate produced {}, expected boolean",
                other.data_type()
            )));
        }
    }
    Ok(())
}

impl Iterator for HashJoinStream {
    type Item = Result<Batch>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(batch) = self.pending.pop_front() {
                return Some(Ok(batch));
            }
            if self.done {
                if self.tail_emitted {
                    return None;
                }
                self.tail_emitted = true;
                if matches!(self.state.join_type, JoinType::Right | JoinType::Full) {
                    if let Err(error) = self.emit_unmatched_right() {
                        return Some(Err(error));
                    }
                    continue;
                }
                return None;
            }
            // Pull from whichever probe path is active.
            let pulled = match (self.probe.as_mut(), self.input.as_mut()) {
                (Some(probe), _) => probe.next(),
                (None, Some(input)) => input.next(),
                (None, None) => None,
            };
            match pulled {
                None => self.done = true,
                Some(Err(error)) => {
                    self.done = true;
                    return Some(Err(error));
                }
                Some(Ok(batch)) => {
                    // The parallel path yields already-probed output batches.
                    if self.probe.is_some() {
                        self.pending.push_back(batch);
                        continue;
                    }
                    match self.state.ctx.runtime.budget().check() {
                        Ok(()) => {}
                        Err(error) => {
                            self.done = true;
                            return Some(Err(error));
                        }
                    }
                    match probe_batch(&self.state, &batch) {
                        Ok(batches) => self.pending.extend(batches),
                        Err(error) => {
                            self.done = true;
                            return Some(Err(error));
                        }
                    }
                }
            }
        }
    }
}

fn null_array(data_type: DataType, rows: usize) -> Array {
    match data_type {
        DataType::Boolean => Array::Boolean(vec![None; rows]),
        DataType::Int64 => Array::Int64(vec![None; rows]),
        DataType::Float64 => Array::Float64(vec![None; rows]),
        DataType::Decimal => Array::Decimal(vec![None; rows]),
        DataType::Date => Array::Date(vec![None; rows]),
        DataType::Timestamp => Array::Timestamp(vec![None; rows]),
        DataType::Utf8 => Array::Utf8(vec![None; rows]),
        DataType::Null => Array::Null(rows),
    }
}

#[cfg(test)]
mod tests {

    use super::*;
    use sqlson_planner::BinaryOp;
    use sqlson_types::{Decimal, Field};

    fn stream(batches: Vec<Batch>) -> Box<dyn BatchStream> {
        Box::new(batches.into_iter().map(Ok))
    }

    fn left_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::qualified("l", "id", DataType::Int64, true),
            Field::qualified("l", "code", DataType::Utf8, true),
        ]))
    }

    fn right_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::qualified("r", "code", DataType::Utf8, true),
            Field::qualified("r", "name", DataType::Utf8, true),
        ]))
    }

    fn left_batch() -> Batch {
        Batch::try_new(
            left_schema(),
            vec![
                Array::Int64(vec![Some(1), Some(2), Some(3)]),
                Array::Utf8(vec![
                    Some("north".to_string()),
                    Some("nowhere".to_string()),
                    None,
                ]),
            ],
        )
        .unwrap()
    }

    fn right_batch() -> Batch {
        Batch::try_new(
            right_schema(),
            vec![
                Array::Utf8(vec![Some("north".to_string())]),
                Array::Utf8(vec![Some("North".to_string())]),
            ],
        )
        .unwrap()
    }

    fn extra_right_batch() -> Batch {
        Batch::try_new(
            right_schema(),
            vec![
                Array::Utf8(vec![Some("west".to_string())]),
                Array::Utf8(vec![Some("West".to_string())]),
            ],
        )
        .unwrap()
    }

    fn keys() -> (Vec<ScalarExpr>, Vec<ScalarExpr>) {
        let left = ScalarExpr::Column {
            index: 1,
            data_type: DataType::Utf8,
            name: "code".to_string(),
        };
        let right = ScalarExpr::Column {
            index: 0,
            data_type: DataType::Utf8,
            name: "code".to_string(),
        };
        (vec![left], vec![right])
    }

    #[test]
    fn inner_join_drops_unmatched_and_null_keys() {
        let (left_keys, right_keys) = keys();
        let schema = Arc::new(left_schema().concat(&right_schema()));
        let mut join = HashJoinStream::new(
            stream(vec![left_batch()]),
            stream(vec![right_batch()]),
            JoinType::Inner,
            left_keys,
            right_keys,
            None,
            schema,
            2,
            None,
            crate::runtime::test_context(),
        )
        .unwrap();
        let batch = join.next().unwrap().unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(
            batch.row(0).unwrap(),
            vec![
                Value::Int64(1),
                Value::Utf8("north".to_string()),
                Value::Utf8("north".to_string()),
                Value::Utf8("North".to_string()),
            ]
        );
        assert!(join.next().is_none());
    }

    #[test]
    fn left_join_emits_null_padded_unmatched_rows() {
        let (left_keys, right_keys) = keys();
        let schema = Arc::new(left_schema().concat(&right_schema()));
        let join = HashJoinStream::new(
            stream(vec![left_batch()]),
            stream(vec![right_batch()]),
            JoinType::Left,
            left_keys,
            right_keys,
            None,
            schema,
            2,
            None,
            crate::runtime::test_context(),
        )
        .unwrap();
        let rows: Vec<Vec<Value>> = join
            .flat_map(|batch| batch.unwrap().rows().collect::<Vec<_>>())
            .collect();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[1][1], Value::Utf8("nowhere".to_string()));
        assert_eq!(rows[1][2], Value::Null);
        assert_eq!(rows[1][3], Value::Null);
        assert_eq!(rows[2][1], Value::Null);
    }

    #[test]
    fn residual_on_predicates_filter_candidate_pairs() {
        let (left_keys, right_keys) = keys();
        let filter = Some(ScalarExpr::Binary {
            op: BinaryOp::Gt,
            left: Box::new(ScalarExpr::Column {
                index: 0,
                data_type: DataType::Int64,
                name: "id".to_string(),
            }),
            right: Box::new(ScalarExpr::Literal(Value::Int64(1))),
        });
        let schema = Arc::new(left_schema().concat(&right_schema()));

        // The only key match fails the residual, so the inner join is empty.
        let mut inner = HashJoinStream::new(
            stream(vec![left_batch()]),
            stream(vec![right_batch()]),
            JoinType::Inner,
            left_keys.clone(),
            right_keys.clone(),
            filter.clone(),
            Arc::clone(&schema),
            2,
            None,
            crate::runtime::test_context(),
        )
        .unwrap();
        assert!(inner.next().is_none());

        // A left join keeps the probe rows, padded with nulls.
        let left = HashJoinStream::new(
            stream(vec![left_batch()]),
            stream(vec![right_batch()]),
            JoinType::Left,
            left_keys,
            right_keys,
            filter,
            schema,
            2,
            None,
            crate::runtime::test_context(),
        )
        .unwrap();
        let rows: Vec<Vec<Value>> = left
            .flat_map(|batch| batch.unwrap().rows().collect::<Vec<_>>())
            .collect();
        assert_eq!(rows.len(), 3);
        assert!(rows.iter().all(|row| row[2] == Value::Null));
    }

    #[test]
    fn right_join_appends_unmatched_build_rows() {
        let (left_keys, right_keys) = keys();
        let schema = Arc::new(left_schema().concat(&right_schema()));
        let join = HashJoinStream::new(
            stream(vec![left_batch()]),
            stream(vec![right_batch(), extra_right_batch()]),
            JoinType::Right,
            left_keys,
            right_keys,
            None,
            schema,
            2,
            None,
            crate::runtime::test_context(),
        )
        .unwrap();
        let rows: Vec<Vec<Value>> = join
            .flat_map(|batch| batch.unwrap().rows().collect::<Vec<_>>())
            .collect();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0], Value::Int64(1));
        assert_eq!(rows[1][0], Value::Null);
        assert_eq!(rows[1][2], Value::Utf8("west".to_string()));
        assert_eq!(rows[1][3], Value::Utf8("West".to_string()));
    }

    #[test]
    fn full_join_covers_both_sides() {
        let (left_keys, right_keys) = keys();
        let schema = Arc::new(left_schema().concat(&right_schema()));
        let join = HashJoinStream::new(
            stream(vec![left_batch()]),
            stream(vec![right_batch(), extra_right_batch()]),
            JoinType::Full,
            left_keys,
            right_keys,
            None,
            schema,
            2,
            None,
            crate::runtime::test_context(),
        )
        .unwrap();
        let rows: Vec<Vec<Value>> = join
            .flat_map(|batch| batch.unwrap().rows().collect::<Vec<_>>())
            .collect();
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[0][0], Value::Int64(1));
        assert_eq!(rows[1][1], Value::Utf8("nowhere".to_string()));
        assert_eq!(rows[2][1], Value::Null);
        assert_eq!(rows[3][0], Value::Null);
        assert_eq!(rows[3][2], Value::Utf8("west".to_string()));
    }

    fn mixed_left_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("l_id", DataType::Int64, true),
            Field::new("l_tag", DataType::Utf8, true),
        ]))
    }

    fn mixed_right_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("r_id", DataType::Float64, true),
            Field::new("r_tag", DataType::Utf8, true),
        ]))
    }

    fn mixed_left_batch() -> Batch {
        Batch::try_new(
            mixed_left_schema(),
            vec![
                Array::Int64(vec![
                    Some(9_007_199_254_740_992),
                    Some(9_007_199_254_740_993),
                    Some(9_007_199_254_740_994),
                    Some(i64::MIN),
                    Some(i64::MAX),
                    None,
                ]),
                Array::Utf8(vec![
                    Some("two53".to_string()),
                    Some("two53_plus_one".to_string()),
                    Some("even".to_string()),
                    Some("min".to_string()),
                    Some("max".to_string()),
                    Some("null".to_string()),
                ]),
            ],
        )
        .unwrap()
    }

    fn mixed_right_batch() -> Batch {
        Batch::try_new(
            mixed_right_schema(),
            vec![
                Array::Float64(vec![
                    Some(9_007_199_254_740_992.0),
                    Some(9_007_199_254_740_994.0),
                    Some(-9_223_372_036_854_775_808.0),
                    Some(9_223_372_036_854_775_808.0),
                    Some(f64::NAN),
                ]),
                Array::Utf8(vec![
                    Some("f_two53".to_string()),
                    Some("f_even".to_string()),
                    Some("f_min".to_string()),
                    Some("f_two63".to_string()),
                    Some("f_nan".to_string()),
                ]),
            ],
        )
        .unwrap()
    }

    fn run_mixed_numeric_join(residual: bool) -> Vec<Vec<Value>> {
        let schema = Arc::new(mixed_left_schema().concat(&mixed_right_schema()));
        let left_key = ScalarExpr::Column {
            index: 0,
            data_type: DataType::Int64,
            name: "l_id".to_string(),
        };
        let right_key = ScalarExpr::Column {
            index: 0,
            data_type: DataType::Float64,
            name: "r_id".to_string(),
        };
        let (left_keys, right_keys, filter) = if residual {
            (
                Vec::new(),
                Vec::new(),
                Some(ScalarExpr::Binary {
                    op: BinaryOp::Eq,
                    left: Box::new(left_key),
                    right: Box::new(ScalarExpr::Column {
                        index: 2,
                        data_type: DataType::Float64,
                        name: "r_id".to_string(),
                    }),
                }),
            )
        } else {
            (vec![left_key], vec![right_key], None)
        };
        let join = HashJoinStream::new(
            stream(vec![mixed_left_batch()]),
            stream(vec![mixed_right_batch()]),
            JoinType::Inner,
            left_keys,
            right_keys,
            filter,
            schema,
            2,
            None,
            crate::runtime::test_context(),
        )
        .unwrap();
        join.flat_map(|batch| batch.unwrap().rows().collect::<Vec<_>>())
            .collect()
    }

    #[test]
    fn mixed_numeric_join_keys_match_compare_values_exactly() {
        let keyed = run_mixed_numeric_join(false);
        let residual = run_mixed_numeric_join(true);
        assert_eq!(keyed, residual);
        let pairs: Vec<(Value, Value)> = keyed
            .iter()
            .map(|row| (row[1].clone(), row[3].clone()))
            .collect();
        assert_eq!(
            pairs,
            vec![
                (
                    Value::Utf8("two53".to_string()),
                    Value::Utf8("f_two53".to_string()),
                ),
                (
                    Value::Utf8("even".to_string()),
                    Value::Utf8("f_even".to_string()),
                ),
                (
                    Value::Utf8("min".to_string()),
                    Value::Utf8("f_min".to_string()),
                ),
            ]
        );
    }

    #[test]
    fn mixed_decimal_join_keys_match_compare_values_exactly() {
        let left_schema = Arc::new(Schema::new(vec![
            Field::new("l_value", DataType::Int64, true),
            Field::new("l_tag", DataType::Utf8, true),
        ]));
        let right_schema = Arc::new(Schema::new(vec![
            Field::new("r_value", DataType::Decimal, true),
            Field::new("r_tag", DataType::Utf8, true),
        ]));
        let left = Batch::try_new(
            Arc::clone(&left_schema),
            vec![
                Array::Int64(vec![
                    Some(1),
                    Some(9_007_199_254_740_993),
                    Some(9_007_199_254_740_995),
                    None,
                ]),
                Array::Utf8(vec![
                    Some("one".to_string()),
                    Some("two53_plus_one".to_string()),
                    Some("odd".to_string()),
                    Some("null".to_string()),
                ]),
            ],
        )
        .unwrap();
        let right = Batch::try_new(
            Arc::clone(&right_schema),
            vec![
                Array::Decimal(vec![
                    Some(Decimal::parse("1.00").unwrap()),
                    Some(Decimal::parse("9007199254740993").unwrap()),
                    Some(Decimal::parse("2.5").unwrap()),
                ]),
                Array::Utf8(vec![
                    Some("d_one".to_string()),
                    Some("d_two53_plus_one".to_string()),
                    Some("d_two_point_five".to_string()),
                ]),
            ],
        )
        .unwrap();
        let schema = Arc::new(left_schema.concat(&right_schema));
        let join = HashJoinStream::new(
            stream(vec![left]),
            stream(vec![right]),
            JoinType::Inner,
            vec![ScalarExpr::Column {
                index: 0,
                data_type: DataType::Int64,
                name: "l_value".to_string(),
            }],
            vec![ScalarExpr::Column {
                index: 0,
                data_type: DataType::Decimal,
                name: "r_value".to_string(),
            }],
            None,
            schema,
            2,
            None,
            crate::runtime::test_context(),
        )
        .unwrap();
        let rows: Vec<Vec<Value>> = join
            .flat_map(|batch| batch.unwrap().rows().collect::<Vec<_>>())
            .collect();
        let pairs: Vec<(Value, Value)> = rows
            .iter()
            .map(|row| (row[1].clone(), row[3].clone()))
            .collect();
        assert_eq!(
            pairs,
            vec![
                (
                    Value::Utf8("one".to_string()),
                    Value::Utf8("d_one".to_string()),
                ),
                (
                    Value::Utf8("two53_plus_one".to_string()),
                    Value::Utf8("d_two53_plus_one".to_string()),
                ),
            ]
        );
    }

    #[test]
    fn duplicate_build_keys_keep_build_order() {
        let right_schema = right_schema();
        let duplicate = Batch::try_new(
            Arc::clone(&right_schema),
            vec![
                Array::Utf8(vec![Some("north".to_string()), Some("north".to_string())]),
                Array::Utf8(vec![Some("first".to_string()), Some("second".to_string())]),
            ],
        )
        .unwrap();
        let (left_keys, right_keys) = keys();
        let schema = Arc::new(left_schema().concat(&right_schema));
        let join = HashJoinStream::new(
            stream(vec![left_batch()]),
            stream(vec![right_batch(), duplicate]),
            JoinType::Inner,
            left_keys,
            right_keys,
            None,
            schema,
            2,
            Some(1_000_000),
            crate::runtime::test_context(),
        )
        .unwrap();
        let rows: Vec<Vec<Value>> = join
            .flat_map(|batch| batch.unwrap().rows().collect::<Vec<_>>())
            .collect();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0][3], Value::Utf8("North".to_string()));
        assert_eq!(rows[1][3], Value::Utf8("first".to_string()));
        assert_eq!(rows[2][3], Value::Utf8("second".to_string()));
    }

    #[test]
    fn dictionary_interns_only_distinct_build_keys() {
        let (left_keys, right_keys) = keys();
        let schema = Arc::new(left_schema().concat(&right_schema()));
        let join = HashJoinStream::new(
            stream(vec![left_batch()]),
            stream(vec![right_batch(), extra_right_batch()]),
            JoinType::Inner,
            left_keys,
            right_keys,
            None,
            schema,
            2,
            None,
            crate::runtime::test_context(),
        )
        .unwrap();
        assert_eq!(join.state.dictionary.len(), 2);
    }

    #[test]
    fn statistics_hint_selects_more_radix_partitions() {
        assert!(radix_bits_for_rows(1_000_000) > radix_bits_for_rows(10));
        let (left_keys, right_keys) = keys();
        let schema = Arc::new(left_schema().concat(&right_schema()));
        let join = HashJoinStream::new(
            stream(vec![left_batch()]),
            stream(vec![right_batch()]),
            JoinType::Inner,
            left_keys,
            right_keys,
            None,
            schema,
            2,
            Some(1_000_000),
            crate::runtime::test_context(),
        )
        .unwrap();
        assert_eq!(join.state.radix_bits, radix_bits_for_rows(1_000_000));
        assert_eq!(join.state.partitions.len(), 1usize << join.state.radix_bits);
    }
}
