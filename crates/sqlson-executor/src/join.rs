//! Hash join with a materialized build side.
//!
//! The right input is materialized and hashed; the left input streams as the
//! probe side. The planner puts the smaller estimated input on the right for
//! inner joins and leaves outer-join inputs in their semantic order.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use sqlson_planner::{JoinType, ScalarExpr};
use sqlson_types::{Array, Batch, BatchBuilder, BatchStream, Error, Key, Result, Schema, Value};

use crate::EvalContext;
use crate::eval::{constant_array, evaluate};
use crate::operators::row_values;

/// Joins its left input against a fully materialized right input.
///
/// Build keys containing nulls never match, and null keys on the probe side
/// never match either, which is the SQL equality semantics for nulls. `ON`
/// conjuncts that are not equality keys are evaluated over the candidate
/// pairs of each probe row, so rows of the preserved side still survive when
/// no pair satisfies the condition.
pub(crate) struct HashJoinStream {
    input: Box<dyn BatchStream>,
    right_rows: Vec<Vec<Value>>,
    right_index: HashMap<Vec<Key>, Vec<usize>>,
    left_keys: Vec<ScalarExpr>,
    filter: Option<ScalarExpr>,
    join_type: JoinType,
    schema: Arc<Schema>,
    left_width: usize,
    right_null_row: Vec<Value>,
    left_null_row: Vec<Value>,
    matched_right: Option<Vec<bool>>,
    pending: VecDeque<Batch>,
    done: bool,
    tail_emitted: bool,
    ctx: EvalContext,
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
        ctx: EvalContext,
    ) -> Result<Self> {
        let mut right_rows = Vec::new();
        let mut right_index: HashMap<Vec<Key>, Vec<usize>> = HashMap::new();

        for batch in right_input {
            let batch = batch?;
            let mut key_arrays = Vec::with_capacity(right_keys.len());
            for expr in &right_keys {
                key_arrays.push(evaluate(expr, &batch, &ctx)?);
            }
            for row in 0..batch.num_rows() {
                let key_values: Vec<Value> = key_arrays
                    .iter()
                    .map(|array| array.value(row).unwrap_or(Value::Null))
                    .collect();
                let index = right_rows.len();
                right_rows.push(row_values(&batch, row)?);
                if key_values.iter().any(Value::is_null) {
                    continue;
                }
                right_index
                    .entry(Key::from_values(&key_values))
                    .or_default()
                    .push(index);
            }
        }

        let matched_right = match join_type {
            JoinType::Right | JoinType::Full => Some(vec![false; right_rows.len()]),
            JoinType::Inner | JoinType::Left => None,
        };
        let left_width = schema.len().saturating_sub(right_width);

        Ok(Self {
            input: left_input,
            right_rows,
            right_index,
            left_keys,
            filter,
            join_type,
            schema,
            left_width,
            right_null_row: vec![Value::Null; right_width],
            left_null_row: vec![Value::Null; left_width],
            matched_right,
            pending: VecDeque::new(),
            done: false,
            tail_emitted: false,
            ctx,
        })
    }

    fn join_batch(&mut self, batch: &Batch) -> Result<Vec<Batch>> {
        let mut key_arrays = Vec::with_capacity(self.left_keys.len());
        for expr in &self.left_keys {
            key_arrays.push(evaluate(expr, batch, &self.ctx)?);
        }

        let mut batches = Vec::new();
        let mut builder = BatchBuilder::new(Arc::clone(&self.schema));
        for row in 0..batch.num_rows() {
            let left_row = row_values(batch, row)?;
            let key_values: Vec<Value> = key_arrays
                .iter()
                .map(|array| array.value(row).unwrap_or(Value::Null))
                .collect();
            let candidates = if key_values.iter().any(Value::is_null) {
                Vec::new()
            } else {
                match self.right_index.get(&Key::from_values(&key_values)) {
                    Some(list) => self.passing_candidates(&left_row, list)?,
                    None => Vec::new(),
                }
            };

            let mut matched = false;
            for right_index in candidates {
                let right = self.right_rows.get(right_index).ok_or_else(|| {
                    Error::Internal(format!("join build row {right_index} is out of bounds"))
                })?;
                if let Some(flags) = self.matched_right.as_mut() {
                    if let Some(flag) = flags.get_mut(right_index) {
                        *flag = true;
                    }
                }
                matched = true;
                let mut values = left_row.clone();
                values.extend(right.iter().cloned());
                builder.push_row(&values)?;
                if builder.is_full() {
                    batches.push(builder.finish()?);
                    builder = BatchBuilder::new(Arc::clone(&self.schema));
                }
            }

            if !matched && matches!(self.join_type, JoinType::Left | JoinType::Full) {
                let mut values = left_row;
                values.extend(self.right_null_row.iter().cloned());
                builder.push_row(&values)?;
                if builder.is_full() {
                    batches.push(builder.finish()?);
                    builder = BatchBuilder::new(Arc::clone(&self.schema));
                }
            }
        }
        if !builder.is_empty() {
            batches.push(builder.finish()?);
        }
        Ok(batches)
    }

    /// Evaluates the residual `ON` predicate over the candidate pairs of one
    /// probe row. The pairs are built as a small batch, so the predicate is
    /// still evaluated column by column.
    fn passing_candidates(&self, left_row: &[Value], candidates: &[usize]) -> Result<Vec<usize>> {
        let Some(filter) = &self.filter else {
            return Ok(candidates.to_vec());
        };
        let rows = candidates.len();
        let mut columns = Vec::with_capacity(self.schema.len());
        for value in left_row.iter().take(self.left_width) {
            columns.push(constant_array(value, rows));
        }
        for column in self.left_width..self.schema.len() {
            let right_column = column - self.left_width;
            let mut values = Vec::with_capacity(rows);
            for index in candidates {
                values.push(
                    self.right_rows
                        .get(*index)
                        .and_then(|row| row.get(right_column))
                        .cloned()
                        .unwrap_or(Value::Null),
                );
            }
            columns.push(Array::from_values(values)?);
        }
        let batch = Batch::try_new(Arc::clone(&self.schema), columns)?;
        let mask = evaluate(filter, &batch, &self.ctx)?;
        let mut kept = Vec::with_capacity(rows);
        for (row, index) in candidates.iter().enumerate() {
            if matches!(mask.value(row), Some(Value::Boolean(true))) {
                kept.push(*index);
            }
        }
        Ok(kept)
    }

    /// Emits build rows that never matched, padded with nulls on the left,
    /// for RIGHT and FULL joins.
    fn emit_unmatched_right(&mut self) -> Result<()> {
        let unmatched: Vec<usize> = match self.matched_right.as_ref() {
            Some(flags) => flags
                .iter()
                .enumerate()
                .filter(|(_, matched)| !**matched)
                .map(|(index, _)| index)
                .collect(),
            None => Vec::new(),
        };
        let mut builder = BatchBuilder::new(Arc::clone(&self.schema));
        for index in unmatched {
            let right = self.right_rows.get(index).ok_or_else(|| {
                Error::Internal(format!("join build row {index} is out of bounds"))
            })?;
            let mut values = self.left_null_row.clone();
            values.extend(right.iter().cloned());
            builder.push_row(&values)?;
            if builder.is_full() {
                self.pending.push_back(builder.finish()?);
                builder = BatchBuilder::new(Arc::clone(&self.schema));
            }
        }
        if !builder.is_empty() {
            self.pending.push_back(builder.finish()?);
        }
        Ok(())
    }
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
                if matches!(self.join_type, JoinType::Right | JoinType::Full) {
                    if let Err(error) = self.emit_unmatched_right() {
                        return Some(Err(error));
                    }
                    continue;
                }
                return None;
            }
            match self.input.next() {
                None => self.done = true,
                Some(Err(error)) => {
                    self.done = true;
                    return Some(Err(error));
                }
                Some(Ok(batch)) => match self.join_batch(&batch) {
                    Ok(batches) => self.pending.extend(batches),
                    Err(error) => {
                        self.done = true;
                        return Some(Err(error));
                    }
                },
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use sqlson_planner::BinaryOp;
    use sqlson_types::{Array, DataType, Field};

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
}
