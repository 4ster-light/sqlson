//! Hash join with a materialized build side.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use sqlson_planner::{JoinType, ScalarExpr};
use sqlson_types::{Batch, BatchBuilder, BatchStream, Error, Key, Result, Schema, Value};

use crate::eval::evaluate;
use crate::operators::row_values;

/// Joins its left input against a fully materialized right input.
///
/// Build keys containing nulls never match, and null keys on the probe side
/// never match either, which is the SQL equality semantics for nulls.
pub(crate) struct HashJoinStream {
    input: Box<dyn BatchStream>,
    right_rows: Vec<Vec<Value>>,
    right_index: HashMap<Vec<Key>, Vec<usize>>,
    left_keys: Vec<ScalarExpr>,
    join_type: JoinType,
    schema: Arc<Schema>,
    right_null_row: Vec<Value>,
    pending: VecDeque<Batch>,
    done: bool,
}

impl HashJoinStream {
    pub(crate) fn new(
        left_input: Box<dyn BatchStream>,
        right_input: Box<dyn BatchStream>,
        join_type: JoinType,
        left_keys: Vec<ScalarExpr>,
        right_keys: Vec<ScalarExpr>,
        schema: Arc<Schema>,
        right_width: usize,
    ) -> Result<Self> {
        let mut right_rows = Vec::new();
        let mut right_index: HashMap<Vec<Key>, Vec<usize>> = HashMap::new();

        for batch in right_input {
            let batch = batch?;
            let mut key_arrays = Vec::with_capacity(right_keys.len());
            for expr in &right_keys {
                key_arrays.push(evaluate(expr, &batch)?);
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

        Ok(Self {
            input: left_input,
            right_rows,
            right_index,
            left_keys,
            join_type,
            schema,
            right_null_row: vec![Value::Null; right_width],
            pending: VecDeque::new(),
            done: false,
        })
    }

    fn join_batch(&self, batch: &Batch) -> Result<Vec<Batch>> {
        let mut key_arrays = Vec::with_capacity(self.left_keys.len());
        for expr in &self.left_keys {
            key_arrays.push(evaluate(expr, batch)?);
        }

        let mut batches = Vec::new();
        let mut builder = BatchBuilder::new(Arc::clone(&self.schema));
        for row in 0..batch.num_rows() {
            let left_row = row_values(batch, row)?;
            let key_values: Vec<Value> = key_arrays
                .iter()
                .map(|array| array.value(row).unwrap_or(Value::Null))
                .collect();
            let matches = if key_values.iter().any(Value::is_null) {
                None
            } else {
                self.right_index.get(&Key::from_values(&key_values))
            };

            match matches {
                Some(matches) => {
                    for right_index in matches {
                        let right = self.right_rows.get(*right_index).ok_or_else(|| {
                            Error::Internal(format!(
                                "join build row {right_index} is out of bounds"
                            ))
                        })?;
                        let mut values = left_row.clone();
                        values.extend(right.iter().cloned());
                        builder.push_row(&values)?;
                        if builder.is_full() {
                            batches.push(builder.finish()?);
                            builder = BatchBuilder::new(Arc::clone(&self.schema));
                        }
                    }
                }
                None if self.join_type == JoinType::Left => {
                    let mut values = left_row;
                    values.extend(self.right_null_row.iter().cloned());
                    builder.push_row(&values)?;
                    if builder.is_full() {
                        batches.push(builder.finish()?);
                        builder = BatchBuilder::new(Arc::clone(&self.schema));
                    }
                }
                None => {}
            }
        }
        if !builder.is_empty() {
            batches.push(builder.finish()?);
        }
        Ok(batches)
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
                return None;
            }
            match self.input.next() {
                None => {
                    self.done = true;
                    return None;
                }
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
            schema,
            2,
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
            schema,
            2,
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
}
