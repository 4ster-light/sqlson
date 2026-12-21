//! Blocking sort over materialized rows.

use std::cmp::Ordering;
use std::sync::Arc;

use sqlson_planner::{PhysicalSortKey, SortDirection};
use sqlson_types::{BATCH_SIZE, Batch, BatchBuilder, BatchStream, Result, Schema, Value};

use crate::EvalContext;
use crate::eval::evaluate;
use crate::operators::row_values;

/// Sorts all input rows and emits them in batches.
///
/// Nulls sort last for ascending keys and first for descending keys, matching
/// PostgreSQL's default.
#[derive(Debug)]
pub(crate) struct SortStream {
    rows: Vec<Vec<Value>>,
    schema: Arc<Schema>,
    dropped: usize,
    emitted: usize,
}

impl SortStream {
    pub(crate) fn new(
        input: Box<dyn BatchStream>,
        keys: &[PhysicalSortKey],
        dropped: usize,
        schema: Arc<Schema>,
        ctx: EvalContext,
    ) -> Result<Self> {
        let mut rows: Vec<Vec<Value>> = Vec::new();
        let mut key_values: Vec<Vec<Value>> = Vec::new();

        for batch in input {
            let batch = batch?;
            let mut key_arrays = Vec::with_capacity(keys.len());
            for key in keys {
                key_arrays.push(evaluate(&key.expr, &batch, &ctx)?);
            }
            for row in 0..batch.num_rows() {
                rows.push(row_values(&batch, row)?);
                key_values.push(
                    key_arrays
                        .iter()
                        .map(|array| array.value(row).unwrap_or(Value::Null))
                        .collect(),
                );
            }
        }

        let mut order: Vec<usize> = (0..rows.len()).collect();
        order.sort_by(|left, right| {
            let left = key_values.get(*left).map(Vec::as_slice).unwrap_or_default();
            let right = key_values
                .get(*right)
                .map(Vec::as_slice)
                .unwrap_or_default();
            compare_keys(left, right, keys)
        });

        let mut sorted = Vec::with_capacity(rows.len());
        for index in order {
            if let Some(row) = rows.get(index) {
                sorted.push(row.clone());
            }
        }

        Ok(Self {
            rows: sorted,
            schema,
            dropped,
            emitted: 0,
        })
    }
}

impl Iterator for SortStream {
    type Item = Result<Batch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.emitted >= self.rows.len() {
            return None;
        }
        let end = (self.emitted + BATCH_SIZE).min(self.rows.len());
        let visible = self
            .rows
            .first()
            .map_or(self.schema.len(), Vec::len)
            .saturating_sub(self.dropped);
        let mut builder = BatchBuilder::new(Arc::clone(&self.schema));
        for row in &self.rows[self.emitted..end] {
            let mut values = row.clone();
            values.truncate(visible);
            if let Err(error) = builder.push_row(&values) {
                return Some(Err(error));
            }
        }
        self.emitted = end;
        Some(builder.finish())
    }
}

fn compare_keys(left: &[Value], right: &[Value], keys: &[PhysicalSortKey]) -> Ordering {
    for (index, key) in keys.iter().enumerate() {
        let left = left.get(index).unwrap_or(&Value::Null);
        let right = right.get(index).unwrap_or(&Value::Null);
        let ascending = key.direction == SortDirection::Asc;
        let ordering = match (left.is_null(), right.is_null()) {
            (true, true) => Ordering::Equal,
            (true, false) => {
                if ascending {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (false, true) => {
                if ascending {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (false, false) => {
                let ordering = left.compare(right).unwrap_or(Ordering::Equal);
                if ascending {
                    ordering
                } else {
                    ordering.reverse()
                }
            }
        };
        if ordering != Ordering::Equal {
            return ordering;
        }
    }
    Ordering::Equal
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use sqlson_planner::ScalarExpr;
    use sqlson_types::{Array, DataType, Field};

    fn stream(batches: Vec<Batch>) -> Box<dyn BatchStream> {
        Box::new(batches.into_iter().map(Ok))
    }

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]))
    }

    fn batch(ids: Vec<Option<i64>>, names: Vec<Option<String>>) -> Batch {
        Batch::try_new(schema(), vec![Array::Int64(ids), Array::Utf8(names)]).unwrap()
    }

    fn key(index: usize, data_type: DataType, direction: SortDirection) -> PhysicalSortKey {
        PhysicalSortKey {
            expr: ScalarExpr::Column {
                index,
                data_type,
                name: "key".to_string(),
            },
            direction,
        }
    }

    #[test]
    fn sorts_by_multiple_keys_with_nulls_last_ascending() {
        let input = stream(vec![batch(
            vec![Some(2), Some(1), None, Some(2)],
            vec![
                Some("b".to_string()),
                Some("a".to_string()),
                Some("c".to_string()),
                Some("a".to_string()),
            ],
        )]);
        let keys = vec![
            key(0, DataType::Int64, SortDirection::Asc),
            key(1, DataType::Utf8, SortDirection::Asc),
        ];
        let mut sort =
            SortStream::new(input, &keys, 0, schema(), crate::runtime::test_context()).unwrap();
        let batch = sort.next().unwrap().unwrap();
        assert_eq!(
            batch.rows().collect::<Vec<_>>(),
            vec![
                vec![Value::Int64(1), Value::Utf8("a".to_string())],
                vec![Value::Int64(2), Value::Utf8("a".to_string())],
                vec![Value::Int64(2), Value::Utf8("b".to_string())],
                vec![Value::Null, Value::Utf8("c".to_string())],
            ]
        );
    }

    #[test]
    fn hidden_sort_columns_are_dropped_from_the_output() {
        let input = stream(vec![batch(
            vec![Some(3), Some(1), Some(2)],
            vec![
                Some("c".to_string()),
                Some("a".to_string()),
                Some("b".to_string()),
            ],
        )]);
        let keys = vec![key(0, DataType::Int64, SortDirection::Asc)];
        let output = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let mut sort =
            SortStream::new(input, &keys, 1, output, crate::runtime::test_context()).unwrap();
        let batch = sort.next().unwrap().unwrap();
        assert_eq!(batch.num_columns(), 1);
        assert_eq!(
            batch.rows().collect::<Vec<_>>(),
            vec![
                vec![Value::Int64(1)],
                vec![Value::Int64(2)],
                vec![Value::Int64(3)],
            ]
        );
    }

    #[test]
    fn descending_order_puts_nulls_first() {
        let input = stream(vec![batch(
            vec![Some(1), None, Some(2)],
            vec![
                Some("a".to_string()),
                Some("b".to_string()),
                Some("c".to_string()),
            ],
        )]);
        let keys = vec![key(0, DataType::Int64, SortDirection::Desc)];
        let mut sort =
            SortStream::new(input, &keys, 0, schema(), crate::runtime::test_context()).unwrap();
        let batch = sort.next().unwrap().unwrap();
        let ids: Vec<Value> = batch.rows().map(|row| row[0].clone()).collect();
        assert_eq!(ids, vec![Value::Null, Value::Int64(2), Value::Int64(1)]);
    }
}
