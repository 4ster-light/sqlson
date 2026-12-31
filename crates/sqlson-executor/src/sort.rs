//! Blocking sort over materialized rows.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::sync::Arc;

use sqlson_planner::{PhysicalSortKey, SortDirection};
use sqlson_types::{BATCH_SIZE, Batch, BatchBuilder, BatchStream, Result, Schema, Value};

use crate::eval::evaluate;
use crate::operators::row_values;
use crate::parallel::{OrderedTasks, TaskOutput, TaskSource};
use crate::{EvalContext, ExecutionBudget, MemoryTracker};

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
    _memory: MemoryTracker,
}

impl SortStream {
    pub(crate) fn new(
        input: Box<dyn BatchStream>,
        keys: &[PhysicalSortKey],
        dropped: usize,
        schema: Arc<Schema>,
        ctx: EvalContext,
    ) -> Result<Self> {
        let mut memory = ctx.runtime.budget().tracker();
        let mut rows: Vec<Vec<Value>> = Vec::new();
        let mut key_values: Vec<Vec<Value>> = Vec::new();

        for batch in input {
            memory.check()?;
            let batch = batch?;
            memory.grow(batch.estimated_memory_bytes())?;
            let mut key_arrays = Vec::with_capacity(keys.len());
            for key in keys {
                let array = evaluate(&key.expr, &batch, &ctx)?;
                memory.grow(array.estimated_memory_bytes())?;
                key_arrays.push(array);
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

        let order = sort_order(&key_values, keys, &ctx)?;

        let mut sorted = Vec::with_capacity(rows.len());
        for index in order {
            memory.check()?;
            if let Some(row) = rows.get(index) {
                sorted.push(row.clone());
            }
        }

        Ok(Self {
            rows: sorted,
            schema,
            dropped,
            emitted: 0,
            _memory: memory,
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

/// Rows per chunk when the sort is split across workers.
const SORT_CHUNK_ROWS: usize = 8_192;

/// Sorts row indices stably by `keys`.
///
/// With workers available and enough rows, chunks of indices are sorted
/// independently and merged; the merge visits equal keys in chunk order and
/// each chunk keeps its internal order, so the result is the stable order.
fn sort_order(
    key_values: &[Vec<Value>],
    keys: &[PhysicalSortKey],
    ctx: &EvalContext,
) -> Result<Vec<usize>> {
    let total = key_values.len();
    let parallel = ctx.runtime.parallel_enabled() && total >= 2 * SORT_CHUNK_ROWS;
    if !parallel {
        let mut order: Vec<usize> = (0..total).collect();
        order.sort_by(|left, right| {
            let left = key_values.get(*left).map(Vec::as_slice).unwrap_or_default();
            let right = key_values
                .get(*right)
                .map(Vec::as_slice)
                .unwrap_or_default();
            compare_keys(left, right, keys)
        });
        return Ok(order);
    }

    let key_values: Arc<[Vec<Value>]> = Arc::from(key_values);
    let keys: Arc<[PhysicalSortKey]> = Arc::from(keys);
    let budget = Arc::clone(ctx.runtime.budget());
    let mut next = 0usize;
    let source: TaskSource<Vec<usize>> = {
        let key_values = Arc::clone(&key_values);
        let keys = Arc::clone(&keys);
        let budget = Arc::clone(&budget);
        Box::new(move || {
            if next >= total || budget.is_cancelled() {
                return None;
            }
            let end = (next + SORT_CHUNK_ROWS).min(total);
            let chunk = next..end;
            next = end;
            let key_values = Arc::clone(&key_values);
            let keys = Arc::clone(&keys);
            let budget = Arc::clone(&budget);
            Some(Box::new(move || {
                TaskOutput::catching_panics(|| {
                    if let Err(error) = budget.check() {
                        return TaskOutput::failed(Vec::new(), error);
                    }
                    let mut order: Vec<usize> = chunk.collect();
                    order.sort_by(|left, right| {
                        compare_keys(&key_values[*left], &key_values[*right], &keys)
                    });
                    if let Err(error) = budget.check() {
                        return TaskOutput::failed(Vec::new(), error);
                    }
                    TaskOutput::ok(order)
                })
            }))
        })
    };
    let chunks = OrderedTasks::new(Arc::clone(&ctx.runtime), 0, source).collect_all()?;
    merge_sorted_chunks(key_values, keys, chunks, &budget)
}

/// K-way merge of sorted chunks; ties go to the earlier chunk.
fn merge_sorted_chunks(
    key_values: Arc<[Vec<Value>]>,
    keys: Arc<[PhysicalSortKey]>,
    chunks: Vec<Vec<usize>>,
    budget: &ExecutionBudget,
) -> Result<Vec<usize>> {
    /// One chunk's smallest unmerged row. Ordering compares sort keys first
    /// and the chunk index second, which makes the merge stable.
    struct Head {
        row: usize,
        chunk: usize,
        key_values: Arc<[Vec<Value>]>,
        keys: Arc<[PhysicalSortKey]>,
    }

    impl PartialEq for Head {
        fn eq(&self, other: &Self) -> bool {
            self.cmp(other) == Ordering::Equal
        }
    }

    impl Eq for Head {}

    impl PartialOrd for Head {
        fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
            Some(self.cmp(other))
        }
    }

    impl Ord for Head {
        fn cmp(&self, other: &Self) -> Ordering {
            let left = self
                .key_values
                .get(self.row)
                .map(Vec::as_slice)
                .unwrap_or_default();
            let right = other
                .key_values
                .get(other.row)
                .map(Vec::as_slice)
                .unwrap_or_default();
            compare_keys(left, right, &self.keys).then_with(|| self.chunk.cmp(&other.chunk))
        }
    }

    let total: usize = chunks.iter().map(Vec::len).sum();
    let mut merged = Vec::with_capacity(total);
    let mut positions = vec![0usize; chunks.len()];
    let mut heap: BinaryHeap<std::cmp::Reverse<Head>> = BinaryHeap::new();
    let head = |row: usize, chunk: usize| {
        std::cmp::Reverse(Head {
            row,
            chunk,
            key_values: Arc::clone(&key_values),
            keys: Arc::clone(&keys),
        })
    };
    for (chunk, rows) in chunks.iter().enumerate() {
        if let Some(&row) = rows.first() {
            heap.push(head(row, chunk));
        }
    }
    while let Some(std::cmp::Reverse(current)) = heap.pop() {
        if merged.len() % 1024 == 0 {
            budget.check()?;
        }
        merged.push(current.row);
        let next = positions[current.chunk] + 1;
        positions[current.chunk] = next;
        if let Some(&row) = chunks[current.chunk].get(next) {
            heap.push(head(row, current.chunk));
        }
    }
    Ok(merged)
}

#[cfg(test)]
mod tests {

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
