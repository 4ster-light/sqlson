//! Hash aggregation over batches.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use sqlson_planner::{AggregateFunction, AggregateSpec, ScalarExpr};
use sqlson_types::{
    Array, BATCH_SIZE, Batch, BatchBuilder, BatchStream, DataType, Decimal, Error, Key, Result,
    Schema, StringDictionary, Value, ValueRef, hash_keys, int64_to_float64,
};

use crate::eval::evaluate;
use crate::parallel::{OrderedTasks, TaskOutput, TaskSource};
use crate::{EvalContext, ExecutionBudget, MemoryTracker};

/// Groups its input and emits one row per group.
///
/// Group output order is unspecified; use `ORDER BY` for deterministic output.
/// Groups are nevertheless emitted in first-seen order, with or without
/// workers, so results do not depend on the worker count.
#[derive(Debug)]
pub(crate) struct HashAggregateStream {
    groups: Vec<GroupEntry>,
    schema: Arc<Schema>,
    emitted: usize,
    _memory: MemoryTracker,
}

#[derive(Debug)]
struct GroupEntry {
    key_values: Vec<Value>,
    accumulators: Vec<GroupAccumulator>,
    /// Global input position of the row that first created this group.
    first_seen: usize,
}

/// Group, argument, and filter arrays evaluated for one input batch.
#[derive(Debug)]
struct EvaluatedBatch {
    groups: Vec<Array>,
    encoded_utf8: Vec<Option<Vec<Option<u32>>>>,
    args: Vec<Option<Array>>,
    filters: Vec<Option<Array>>,
    rows: usize,
    /// Number of input rows before this batch.
    row_offset: usize,
}

/// Minimum input rows before a grouped aggregate is partitioned across
/// workers. Below this the serial hash table is cheaper than any dispatch.
const AGGREGATE_MIN_PARALLEL_ROWS: usize = 16_384;

/// Partitions per worker; several small partitions per worker balance skewed
/// groups better than one.
const AGGREGATE_PARTITIONS_PER_WORKER: usize = 4;

impl HashAggregateStream {
    pub(crate) fn new(
        input: Box<dyn BatchStream>,
        group_exprs: &[ScalarExpr],
        specs: &[AggregateSpec],
        schema: Arc<Schema>,
        ctx: EvalContext,
    ) -> Result<Self> {
        // Expression evaluation and text interning stay on the calling
        // thread: the shared dictionary gives equal text the same code in
        // every batch, which is what makes partition routing consistent.
        let mut memory = ctx.runtime.budget().tracker();
        let mut dictionary = StringDictionary::new();
        let mut batches: Vec<EvaluatedBatch> = Vec::new();
        let mut row_offset = 0usize;
        for batch in input {
            memory.check()?;
            let batch = batch?;
            let rows = batch.num_rows();
            let mut group_arrays = Vec::with_capacity(group_exprs.len());
            for expr in group_exprs {
                let array = evaluate(expr, &batch, &ctx)?;
                memory.grow(array.estimated_memory_bytes())?;
                group_arrays.push(array);
            }
            let mut argument_arrays = Vec::with_capacity(specs.len());
            let mut filter_arrays = Vec::with_capacity(specs.len());
            for spec in specs {
                argument_arrays.push(match &spec.argument {
                    Some(argument) => {
                        let array = evaluate(argument, &batch, &ctx)?;
                        memory.grow(array.estimated_memory_bytes())?;
                        Some(array)
                    }
                    None => None,
                });
                filter_arrays.push(match &spec.filter {
                    Some(filter) => {
                        let mask = evaluate(filter, &batch, &ctx)?;
                        match &mask {
                            Array::Boolean(_) | Array::Null(_) => {
                                memory.grow(mask.estimated_memory_bytes())?;
                                Some(mask)
                            }
                            other => {
                                return Err(Error::type_error(format!(
                                    "FILTER predicate produced {}, expected boolean",
                                    other.data_type()
                                )));
                            }
                        }
                    }
                    None => None,
                });
            }
            let encoded_utf8 = encode_utf8_group_columns(&group_arrays, &mut dictionary)?;
            batches.push(EvaluatedBatch {
                groups: group_arrays,
                encoded_utf8,
                args: argument_arrays,
                filters: filter_arrays,
                rows,
                row_offset,
            });
            row_offset += rows;
        }

        // An aggregate without GROUP BY has a single group, so partitioning
        // cannot help; it is always accumulated in one pass.
        let partitioned = !group_exprs.is_empty()
            && row_offset >= AGGREGATE_MIN_PARALLEL_ROWS
            && ctx.runtime.parallel_enabled();
        let batches = Arc::new(batches);
        let budget = Arc::clone(ctx.runtime.budget());
        let groups = if partitioned {
            let partition_count = ctx.runtime.workers() * AGGREGATE_PARTITIONS_PER_WORKER;
            let routed = route_rows(&batches, partition_count);
            partitioned_groups(Arc::clone(&batches), specs, routed, ctx.runtime.clone())?
        } else {
            let count = batches.len();
            let all = (0..count)
                .flat_map(|batch| (0..batch_rows(&batches[batch])).map(move |row| (batch, row)));
            accumulate(&batches, specs, all, &budget)?
        };

        // An aggregate without GROUP BY over an empty input still produces one
        // row, with count 0 and other aggregates null.
        if group_exprs.is_empty() && groups.is_empty() {
            return Ok(Self {
                groups: vec![GroupEntry {
                    key_values: Vec::new(),
                    accumulators: specs
                        .iter()
                        .map(GroupAccumulator::new)
                        .collect::<Result<Vec<_>>>()?,
                    first_seen: 0,
                }],
                schema,
                emitted: 0,
                _memory: memory,
            });
        }

        Ok(Self {
            groups,
            schema,
            emitted: 0,
            _memory: memory,
        })
    }
}

fn batch_rows(batch: &EvaluatedBatch) -> usize {
    batch.rows
}

/// Fills `key` with the composite group key of one row.
fn row_key(batch: &EvaluatedBatch, row: usize, key: &mut Vec<Key>) {
    key.clear();
    for (index, array) in batch.groups.iter().enumerate() {
        let part = match batch
            .encoded_utf8
            .get(index)
            .and_then(|column| column.as_ref())
        {
            Some(codes) => match codes.get(row).copied().flatten() {
                Some(code) => Key::Int64(i64::from(code)),
                None => Key::Null,
            },
            None => array.value_ref(row).to_key(),
        };
        key.push(part);
    }
}

/// Assigns every input row to a hash partition of its group key.
///
/// Equal keys always hash alike (see `hash_keys`), so a group lives in
/// exactly one partition.
fn route_rows(batches: &[EvaluatedBatch], partition_count: usize) -> Vec<Vec<(usize, usize)>> {
    let mut routed: Vec<Vec<(usize, usize)>> = vec![Vec::new(); partition_count];
    let mut key = Vec::new();
    for (batch_index, batch) in batches.iter().enumerate() {
        for row in 0..batch_rows(batch) {
            row_key(batch, row, &mut key);
            let partition = (hash_keys(&key) as usize) % partition_count;
            routed[partition].push((batch_index, row));
        }
    }
    routed
}

/// Accumulates one partition per task and merges the groups in first-seen
/// order.
///
/// A partition owns every row of each of its groups, and a task updates its
/// groups in input order, so each accumulator sees exactly the value sequence
/// the serial implementation feeds it.
fn partitioned_groups(
    batches: Arc<Vec<EvaluatedBatch>>,
    specs: &[AggregateSpec],
    routed: Vec<Vec<(usize, usize)>>,
    runtime: Arc<crate::Runtime>,
) -> Result<Vec<GroupEntry>> {
    let specs: Arc<[AggregateSpec]> = Arc::from(specs);
    let budget = Arc::clone(runtime.budget());
    let mut remaining = routed.into_iter();
    let source: TaskSource<Vec<GroupEntry>> = Box::new(move || {
        let rows = remaining.next()?;
        let batches = Arc::clone(&batches);
        let specs = Arc::clone(&specs);
        let budget = Arc::clone(&budget);
        Some(Box::new(move || {
            TaskOutput::catching_panics(|| {
                match accumulate(&batches, &specs, rows.into_iter(), &budget) {
                    Ok(groups) => TaskOutput::ok(groups),
                    Err(error) => TaskOutput::failed(Vec::new(), error),
                }
            })
        }))
    });
    let partitions = OrderedTasks::new(runtime, 0, source).collect_all()?;
    let mut groups: Vec<GroupEntry> = partitions.into_iter().flatten().collect();
    // First-seen positions are distinct, so this stable sort is exactly the
    // serial first-seen order.
    groups.sort_by_key(|group| group.first_seen);
    Ok(groups)
}

/// Updates one group's accumulators per distinct key over `rows`, taken in
/// input order.
fn accumulate(
    batches: &[EvaluatedBatch],
    specs: &[AggregateSpec],
    rows: impl Iterator<Item = (usize, usize)>,
    budget: &Arc<ExecutionBudget>,
) -> Result<Vec<GroupEntry>> {
    let mut memory = budget.tracker();
    let mut groups: Vec<GroupEntry> = Vec::new();
    let mut index: HashMap<Vec<Key>, usize> = HashMap::new();
    let mut key = Vec::new();
    for (processed, (batch_index, row)) in rows.enumerate() {
        if processed % 1024 == 0 {
            memory.check()?;
        }
        let batch = batches
            .get(batch_index)
            .ok_or_else(|| Error::Internal("aggregate batch index is out of bounds".to_string()))?;
        row_key(batch, row, &mut key);
        let slot = match index.get(key.as_slice()) {
            Some(slot) => *slot,
            None => {
                let key_values: Vec<Value> = batch
                    .groups
                    .iter()
                    .map(|array| array.value(row).unwrap_or(Value::Null))
                    .collect();
                let key_bytes = key
                    .iter()
                    .map(Key::estimated_memory_bytes)
                    .fold(0usize, usize::saturating_add)
                    .saturating_add(64);
                memory.grow(key_bytes)?;
                let slot = groups.len();
                index.insert(key.clone(), slot);
                groups.push(GroupEntry {
                    key_values,
                    accumulators: specs
                        .iter()
                        .map(GroupAccumulator::new)
                        .collect::<Result<Vec<_>>>()?,
                    first_seen: batch.row_offset + row,
                });
                slot
            }
        };
        let entry = groups.get_mut(slot).ok_or_else(|| {
            Error::Internal("group slot is missing from the aggregate state".to_string())
        })?;
        for (accumulator, (array, filter)) in entry
            .accumulators
            .iter_mut()
            .zip(batch.args.iter().zip(&batch.filters))
        {
            if let Some(mask) = filter {
                let keep = match mask {
                    Array::Boolean(values) => values.get(row).copied().flatten() == Some(true),
                    Array::Null(_) => false,
                    _ => false,
                };
                if !keep {
                    continue;
                }
            }
            let value = array
                .as_ref()
                .map(|array| array.value(row).unwrap_or(Value::Null));
            accumulator.update(value.as_ref())?;
        }
    }
    Ok(groups)
}

fn encode_utf8_group_columns(
    arrays: &[Array],
    dictionary: &mut StringDictionary,
) -> Result<Vec<Option<Vec<Option<u32>>>>> {
    let mut encoded = Vec::with_capacity(arrays.len());
    for array in arrays {
        match array {
            Array::Utf8(values) => {
                let mut codes = Vec::with_capacity(values.len());
                for value in values {
                    codes.push(match value {
                        Some(text) => Some(dictionary.intern(text)?),
                        None => None,
                    });
                }
                encoded.push(Some(codes));
            }
            _ => encoded.push(None),
        }
    }
    Ok(encoded)
}

impl Iterator for HashAggregateStream {
    type Item = Result<Batch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.emitted >= self.groups.len() {
            return None;
        }
        let end = (self.emitted + BATCH_SIZE).min(self.groups.len());
        let mut builder = BatchBuilder::new(Arc::clone(&self.schema));
        for entry in &self.groups[self.emitted..end] {
            let mut values = entry.key_values.clone();
            for accumulator in &entry.accumulators {
                values.push(accumulator.finish());
            }
            if let Err(error) = builder.push_row(&values) {
                return Some(Err(error));
            }
        }
        self.emitted = end;
        Some(builder.finish())
    }
}

#[derive(Debug)]
struct GroupAccumulator {
    inner: Accumulator,
    seen: Option<HashSet<Key>>,
}

impl GroupAccumulator {
    fn new(spec: &AggregateSpec) -> Result<Self> {
        Ok(Self {
            inner: Accumulator::new(spec)?,
            seen: spec.distinct.then(HashSet::new),
        })
    }

    fn update(&mut self, value: Option<&Value>) -> Result<()> {
        if let Some(seen) = &mut self.seen {
            let Some(val) = value else {
                return Ok(());
            };
            if val.is_null() {
                return Ok(());
            }
            if !seen.insert(ValueRef::from(val).to_key()) {
                return Ok(());
            }
        }
        self.inner.update(value)
    }

    fn finish(&self) -> Value {
        self.inner.finish()
    }
}

#[derive(Debug)]
enum Accumulator {
    Count { count: i64, count_rows: bool },
    SumInt { sum: Option<i64> },
    SumFloat { sum: Option<f64> },
    SumDecimal { sum: Option<Decimal> },
    Avg { sum: f64, count: i64 },
    AvgDecimal { sum: Option<Decimal>, count: i64 },
    Min(Option<Value>),
    Max(Option<Value>),
}

impl Accumulator {
    fn new(spec: &AggregateSpec) -> Result<Self> {
        match spec.function {
            AggregateFunction::Count => Ok(Self::Count {
                count: 0,
                count_rows: spec.argument.is_none(),
            }),
            AggregateFunction::Sum => match spec.data_type {
                DataType::Int64 => Ok(Self::SumInt { sum: None }),
                DataType::Float64 => Ok(Self::SumFloat { sum: None }),
                DataType::Decimal => Ok(Self::SumDecimal { sum: None }),
                other => Err(Error::type_error(format!(
                    "sum cannot produce a {other} value"
                ))),
            },
            AggregateFunction::Avg => match spec.data_type {
                DataType::Decimal => Ok(Self::AvgDecimal {
                    sum: None,
                    count: 0,
                }),
                _ => Ok(Self::Avg { sum: 0.0, count: 0 }),
            },
            AggregateFunction::Min => Ok(Self::Min(None)),
            AggregateFunction::Max => Ok(Self::Max(None)),
        }
    }

    fn update(&mut self, value: Option<&Value>) -> Result<()> {
        if let Self::Count { count, count_rows } = self {
            if *count_rows {
                *count += 1;
                return Ok(());
            }
        }
        let Some(value) = value else {
            return Ok(());
        };
        if value.is_null() {
            return Ok(());
        }
        match self {
            Self::Count { count, .. } => *count += 1,
            Self::SumInt { sum } => match value {
                Value::Int64(number) => {
                    let current = sum.unwrap_or_default();
                    *sum = Some(
                        current
                            .checked_add(*number)
                            .ok_or_else(|| Error::type_error("integer overflow in sum"))?,
                    );
                }
                other => {
                    return Err(Error::type_error(format!(
                        "sum expects an int64 argument, found {}",
                        other.data_type()
                    )));
                }
            },
            Self::SumFloat { sum } => match value {
                Value::Float64(number) => *sum = Some(sum.unwrap_or_default() + number),
                Value::Int64(number) => {
                    *sum = Some(sum.unwrap_or_default() + int64_to_float64(*number));
                }
                other => {
                    return Err(Error::type_error(format!(
                        "sum expects a numeric argument, found {}",
                        other.data_type()
                    )));
                }
            },
            Self::SumDecimal { sum } => {
                let number = match value {
                    Value::Decimal(number) => *number,
                    Value::Int64(number) => Decimal::from_i64(*number),
                    other => {
                        return Err(Error::type_error(format!(
                            "sum expects a decimal argument, found {}",
                            other.data_type()
                        )));
                    }
                };
                let current = sum.unwrap_or(Decimal::from_i64(0));
                *sum = Some(
                    current
                        .checked_add(number)
                        .map_err(|_| Error::type_error("decimal overflow in sum"))?,
                );
            }
            Self::Avg { sum, count } => match value {
                Value::Float64(number) => {
                    *sum += number;
                    *count += 1;
                }
                Value::Int64(number) => {
                    *sum += int64_to_float64(*number);
                    *count += 1;
                }
                other => {
                    return Err(Error::type_error(format!(
                        "avg expects a numeric argument, found {}",
                        other.data_type()
                    )));
                }
            },
            Self::AvgDecimal { sum, count } => {
                let number = match value {
                    Value::Decimal(number) => *number,
                    Value::Int64(number) => Decimal::from_i64(*number),
                    other => {
                        return Err(Error::type_error(format!(
                            "avg expects a decimal argument, found {}",
                            other.data_type()
                        )));
                    }
                };
                let current = sum.unwrap_or(Decimal::from_i64(0));
                *sum = Some(
                    current
                        .checked_add(number)
                        .map_err(|_| Error::type_error("decimal overflow in avg"))?,
                );
                *count += 1;
            }
            Self::Min(slot) => update_extreme(slot, value, false)?,
            Self::Max(slot) => update_extreme(slot, value, true)?,
        }
        Ok(())
    }

    fn finish(&self) -> Value {
        match self {
            Self::Count { count, .. } => Value::Int64(*count),
            Self::SumInt { sum } => sum.map_or(Value::Null, Value::Int64),
            Self::SumFloat { sum } => sum.map_or(Value::Null, Value::Float64),
            Self::SumDecimal { sum } => sum.map_or(Value::Null, Value::Decimal),
            Self::Avg { sum, count } => {
                if *count == 0 {
                    Value::Null
                } else {
                    Value::Float64(*sum / *count as f64)
                }
            }
            Self::AvgDecimal { sum, count } => match sum {
                Some(sum) if *count > 0 => sum
                    .checked_div(Decimal::from_i64(*count))
                    .map_or(Value::Null, Value::Decimal),
                _ => Value::Null,
            },
            Self::Min(value) | Self::Max(value) => value.clone().unwrap_or(Value::Null),
        }
    }
}

fn update_extreme(slot: &mut Option<Value>, value: &Value, maximum: bool) -> Result<()> {
    let Some(current) = slot else {
        *slot = Some(value.clone());
        return Ok(());
    };
    let Some(ordering) = value.compare(current) else {
        return Err(Error::type_error(format!(
            "cannot compare {} with {}",
            value.data_type(),
            current.data_type()
        )));
    };
    let replace = if maximum {
        ordering == std::cmp::Ordering::Greater
    } else {
        ordering == std::cmp::Ordering::Less
    };
    if replace {
        *slot = Some(value.clone());
    }
    Ok(())
}

#[cfg(test)]
mod tests {

    use super::*;
    use sqlson_types::{Array, Field};

    fn stream(batches: Vec<Batch>) -> Box<dyn BatchStream> {
        Box::new(batches.into_iter().map(Ok))
    }

    fn column(values: Vec<Option<i64>>) -> Batch {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
        Batch::try_new(schema, vec![Array::Int64(values)]).unwrap()
    }

    #[test]
    fn counts_sums_and_averages_across_batches() {
        let output_schema = Arc::new(Schema::new(vec![
            Field::new("__agg_0", DataType::Int64, true),
            Field::new("__agg_1", DataType::Int64, true),
            Field::new("__agg_2", DataType::Float64, true),
        ]));
        let argument = ScalarExpr::Column {
            index: 0,
            data_type: DataType::Int64,
            name: "v".to_string(),
        };
        let specs = vec![
            AggregateSpec {
                function: AggregateFunction::Count,
                distinct: false,
                argument: None,
                filter: None,
                data_type: DataType::Int64,
            },
            AggregateSpec {
                function: AggregateFunction::Sum,
                distinct: false,
                argument: Some(argument.clone()),
                filter: None,
                data_type: DataType::Int64,
            },
            AggregateSpec {
                function: AggregateFunction::Avg,
                distinct: false,
                argument: Some(argument),
                filter: None,
                data_type: DataType::Float64,
            },
        ];
        let input = stream(vec![
            column(vec![Some(1), Some(2), None]),
            column(vec![Some(3), Some(4)]),
        ]);
        let mut aggregate = HashAggregateStream::new(
            input,
            &[],
            &specs,
            output_schema,
            crate::runtime::test_context(),
        )
        .unwrap();
        let batch = aggregate.next().unwrap().unwrap();
        assert_eq!(
            batch.row(0).unwrap(),
            vec![Value::Int64(5), Value::Int64(10), Value::Float64(2.5)]
        );
        assert!(aggregate.next().is_none());
    }

    #[test]
    fn text_group_keys_are_dictionary_encoded() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "region",
            DataType::Utf8,
            true,
        )]));
        let batch = Batch::try_new(
            Arc::clone(&schema),
            vec![Array::Utf8(vec![
                Some("north".to_string()),
                Some("south".to_string()),
                Some("north".to_string()),
                None,
            ])],
        )
        .unwrap();
        let output_schema = Arc::new(Schema::new(vec![
            Field::new("region", DataType::Utf8, true),
            Field::new("__agg_0", DataType::Int64, true),
        ]));
        let group = ScalarExpr::Column {
            index: 0,
            data_type: DataType::Utf8,
            name: "region".to_string(),
        };
        let specs = vec![AggregateSpec {
            function: AggregateFunction::Count,
            distinct: false,
            argument: None,
            filter: None,
            data_type: DataType::Int64,
        }];
        let mut aggregated = HashAggregateStream::new(
            stream(vec![batch]),
            &[group],
            &specs,
            output_schema,
            crate::runtime::test_context(),
        )
        .unwrap();
        let batch = aggregated.next().unwrap().unwrap();
        assert_eq!(batch.num_rows(), 3);
        assert!(aggregated.next().is_none());

        let array = Array::Utf8(vec![
            Some("north".to_string()),
            Some("south".to_string()),
            Some("north".to_string()),
            None,
        ]);
        let mut dictionary = StringDictionary::new();
        let encoded = encode_utf8_group_columns(&[array], &mut dictionary).unwrap();
        assert_eq!(dictionary.len(), 2);
        assert_eq!(encoded, vec![Some(vec![Some(0), Some(1), Some(0), None])]);
    }

    #[test]
    fn empty_input_without_group_keys_still_emits_a_row() {
        let output_schema = Arc::new(Schema::new(vec![Field::new(
            "__agg_0",
            DataType::Int64,
            true,
        )]));
        let specs = vec![AggregateSpec {
            function: AggregateFunction::Count,
            distinct: false,
            argument: None,
            filter: None,
            data_type: DataType::Int64,
        }];
        let mut aggregate = HashAggregateStream::new(
            stream(Vec::new()),
            &[],
            &specs,
            output_schema,
            crate::runtime::test_context(),
        )
        .unwrap();
        let batch = aggregate.next().unwrap().unwrap();
        assert_eq!(batch.row(0).unwrap(), vec![Value::Int64(0)]);
    }
    #[test]
    fn sums_and_averages_decimals() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Decimal, true)]));
        let input = Batch::try_new(
            Arc::clone(&schema),
            vec![Array::Decimal(vec![
                Some(Decimal::parse("1.50").unwrap()),
                Some(Decimal::parse("2.5").unwrap()),
                None,
            ])],
        )
        .unwrap();
        let output_schema = Arc::new(Schema::new(vec![
            Field::new("__agg_0", DataType::Decimal, true),
            Field::new("__agg_1", DataType::Decimal, true),
        ]));
        let argument = ScalarExpr::Column {
            index: 0,
            data_type: DataType::Decimal,
            name: "v".to_string(),
        };
        let specs = vec![
            AggregateSpec {
                function: AggregateFunction::Sum,
                distinct: false,
                argument: Some(argument.clone()),
                filter: None,
                data_type: DataType::Decimal,
            },
            AggregateSpec {
                function: AggregateFunction::Avg,
                distinct: false,
                argument: Some(argument),
                filter: None,
                data_type: DataType::Decimal,
            },
        ];
        let mut aggregate = HashAggregateStream::new(
            stream(vec![input]),
            &[],
            &specs,
            output_schema,
            crate::runtime::test_context(),
        )
        .unwrap();
        let batch = aggregate.next().unwrap().unwrap();
        let row = batch.row(0).unwrap();
        assert_eq!(row[0], Value::Decimal(Decimal::parse("4.00").unwrap()));
        assert_eq!(row[1], Value::Decimal(Decimal::parse("2").unwrap()));
    }

    #[test]
    fn reports_decimal_sum_overflow() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Decimal, true)]));
        let max = Decimal::parse(&"9".repeat(38)).unwrap();
        let input = Batch::try_new(
            schema,
            vec![Array::Decimal(vec![Some(max), Some(Decimal::from_i64(1))])],
        )
        .unwrap();
        let output_schema = Arc::new(Schema::new(vec![Field::new(
            "__agg_0",
            DataType::Decimal,
            true,
        )]));
        let specs = vec![AggregateSpec {
            function: AggregateFunction::Sum,
            distinct: false,
            argument: Some(ScalarExpr::Column {
                index: 0,
                data_type: DataType::Decimal,
                name: "v".to_string(),
            }),
            filter: None,
            data_type: DataType::Decimal,
        }];
        let error = HashAggregateStream::new(
            stream(vec![input]),
            &[],
            &specs,
            output_schema,
            crate::runtime::test_context(),
        )
        .unwrap_err();
        assert!(error.to_string().contains("overflow"), "{error}");
    }
}
