//! Columnar batches: the unit of data that moves between operators.

use std::sync::Arc;

use crate::decimal::Decimal;
use crate::error::{Error, Result};
use crate::schema::Schema;
use crate::selection::SelectionVector;
use crate::temporal::{Date, Timestamp};
use crate::value::{DataType, Value, ValueRef, int64_to_float64};

/// Target number of rows in a batch.
///
/// Batches are independent of this constant, but operators and storage aim for
/// it so that per-batch overhead stays amortised.
pub const BATCH_SIZE: usize = 1024;

/// A typed, nullable column of values.
#[derive(Debug, Clone, PartialEq)]
pub enum Array {
    /// Boolean column.
    Boolean(Vec<Option<bool>>),
    /// Integer column.
    Int64(Vec<Option<i64>>),
    /// Floating point column.
    Float64(Vec<Option<f64>>),
    /// Decimal column.
    Decimal(Vec<Option<Decimal>>),
    /// Calendar date column.
    Date(Vec<Option<Date>>),
    /// Naive/UTC timestamp column.
    Timestamp(Vec<Option<Timestamp>>),
    /// Text column.
    Utf8(Vec<Option<String>>),
    /// A column that is null in every row.
    Null(usize),
}

impl Array {
    /// Number of rows.
    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            Self::Boolean(values) => values.len(),
            Self::Int64(values) => values.len(),
            Self::Float64(values) => values.len(),
            Self::Decimal(values) => values.len(),
            Self::Date(values) => values.len(),
            Self::Timestamp(values) => values.len(),
            Self::Utf8(values) => values.len(),
            Self::Null(len) => *len,
        }
    }

    /// True when the column has no rows.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Estimated heap/payload bytes held by this array.
    #[must_use]
    pub fn estimated_memory_bytes(&self) -> usize {
        match self {
            Self::Boolean(values) => values
                .len()
                .saturating_mul(std::mem::size_of::<Option<bool>>()),
            Self::Int64(values) => values
                .len()
                .saturating_mul(std::mem::size_of::<Option<i64>>()),
            Self::Float64(values) => values
                .len()
                .saturating_mul(std::mem::size_of::<Option<f64>>()),
            Self::Decimal(values) => values
                .len()
                .saturating_mul(std::mem::size_of::<Option<Decimal>>()),
            Self::Date(values) => values
                .len()
                .saturating_mul(std::mem::size_of::<Option<Date>>()),
            Self::Timestamp(values) => values
                .len()
                .saturating_mul(std::mem::size_of::<Option<Timestamp>>()),
            Self::Utf8(values) => {
                let slots = values
                    .len()
                    .saturating_mul(std::mem::size_of::<Option<String>>());
                let text: usize = values
                    .iter()
                    .flatten()
                    .map(String::len)
                    .fold(0usize, usize::saturating_add);
                slots.saturating_add(text)
            }
            Self::Null(_) => 0,
        }
    }

    /// The type of the values in this array.
    #[must_use]
    pub fn data_type(&self) -> DataType {
        match self {
            Self::Boolean(_) => DataType::Boolean,
            Self::Int64(_) => DataType::Int64,
            Self::Float64(_) => DataType::Float64,
            Self::Decimal(_) => DataType::Decimal,
            Self::Date(_) => DataType::Date,
            Self::Timestamp(_) => DataType::Timestamp,
            Self::Utf8(_) => DataType::Utf8,
            Self::Null(_) => DataType::Null,
        }
    }

    /// Value at `index`, or `None` when the index is out of bounds.
    #[must_use]
    pub fn value(&self, index: usize) -> Option<Value> {
        match self {
            Self::Boolean(values) => values.get(index).map(|value| match value {
                Some(value) => Value::Boolean(*value),
                None => Value::Null,
            }),
            Self::Int64(values) => values.get(index).map(|value| match value {
                Some(value) => Value::Int64(*value),
                None => Value::Null,
            }),
            Self::Float64(values) => values.get(index).map(|value| match value {
                Some(value) => Value::Float64(*value),
                None => Value::Null,
            }),
            Self::Decimal(values) => values.get(index).map(|value| match value {
                Some(value) => Value::Decimal(*value),
                None => Value::Null,
            }),
            Self::Date(values) => values.get(index).map(|value| match value {
                Some(value) => Value::Date(*value),
                None => Value::Null,
            }),
            Self::Timestamp(values) => values.get(index).map(|value| match value {
                Some(value) => Value::Timestamp(*value),
                None => Value::Null,
            }),
            Self::Utf8(values) => values.get(index).map(|value| match value {
                Some(value) => Value::Utf8(value.clone()),
                None => Value::Null,
            }),
            Self::Null(len) => (*len > index).then_some(Value::Null),
        }
    }

    /// True when `index` is in bounds and null.
    #[must_use]
    pub fn is_null(&self, index: usize) -> bool {
        match self {
            Self::Boolean(values) => values.get(index).is_none_or(Option::is_none),
            Self::Int64(values) => values.get(index).is_none_or(Option::is_none),
            Self::Float64(values) => values.get(index).is_none_or(Option::is_none),
            Self::Decimal(values) => values.get(index).is_none_or(Option::is_none),
            Self::Date(values) => values.get(index).is_none_or(Option::is_none),
            Self::Timestamp(values) => values.get(index).is_none_or(Option::is_none),
            Self::Utf8(values) => values.get(index).is_none_or(Option::is_none),
            Self::Null(_) => true,
        }
    }

    /// Borrows the value at `index` without cloning text.
    #[must_use]
    pub fn value_ref(&self, index: usize) -> ValueRef<'_> {
        match self {
            Self::Boolean(values) => values
                .get(index)
                .copied()
                .flatten()
                .map_or(ValueRef::Null, ValueRef::Boolean),
            Self::Int64(values) => values
                .get(index)
                .copied()
                .flatten()
                .map_or(ValueRef::Null, ValueRef::Int64),
            Self::Float64(values) => values
                .get(index)
                .copied()
                .flatten()
                .map_or(ValueRef::Null, ValueRef::Float64),
            Self::Decimal(values) => values
                .get(index)
                .copied()
                .flatten()
                .map_or(ValueRef::Null, ValueRef::Decimal),
            Self::Date(values) => values
                .get(index)
                .copied()
                .flatten()
                .map_or(ValueRef::Null, ValueRef::Date),
            Self::Timestamp(values) => values
                .get(index)
                .copied()
                .flatten()
                .map_or(ValueRef::Null, ValueRef::Timestamp),
            Self::Utf8(values) => values
                .get(index)
                .and_then(|value| value.as_deref())
                .map_or(ValueRef::Null, ValueRef::Utf8),
            Self::Null(_) => ValueRef::Null,
        }
    }

    /// Gathers the rows at `indices` into a new array.
    ///
    /// Out of bounds indices produce nulls; callers keep indices in range.
    #[must_use]
    pub fn take(&self, indices: &[usize]) -> Self {
        match self {
            Self::Boolean(values) => Self::Boolean(
                indices
                    .iter()
                    .map(|index| values.get(*index).copied().flatten())
                    .collect(),
            ),
            Self::Int64(values) => Self::Int64(
                indices
                    .iter()
                    .map(|index| values.get(*index).copied().flatten())
                    .collect(),
            ),
            Self::Float64(values) => Self::Float64(
                indices
                    .iter()
                    .map(|index| values.get(*index).copied().flatten())
                    .collect(),
            ),
            Self::Decimal(values) => Self::Decimal(
                indices
                    .iter()
                    .map(|index| values.get(*index).copied().flatten())
                    .collect(),
            ),
            Self::Date(values) => Self::Date(
                indices
                    .iter()
                    .map(|index| values.get(*index).copied().flatten())
                    .collect(),
            ),
            Self::Timestamp(values) => Self::Timestamp(
                indices
                    .iter()
                    .map(|index| values.get(*index).copied().flatten())
                    .collect(),
            ),
            Self::Utf8(values) => Self::Utf8(
                indices
                    .iter()
                    .map(|index| values.get(*index).cloned().flatten())
                    .collect(),
            ),
            Self::Null(_) => Self::Null(indices.len()),
        }
    }

    /// Gathers optional positions, producing nulls where the position is
    /// absent or out of bounds.
    ///
    /// Used by outer joins, where output rows may come from one input or the
    /// other and the missing side is padded with nulls.
    #[must_use]
    pub fn take_optional(&self, indices: &[Option<usize>]) -> Self {
        match self {
            Self::Boolean(values) => Self::Boolean(
                indices
                    .iter()
                    .map(|index| index.and_then(|index| values.get(index).copied().flatten()))
                    .collect(),
            ),
            Self::Int64(values) => Self::Int64(
                indices
                    .iter()
                    .map(|index| index.and_then(|index| values.get(index).copied().flatten()))
                    .collect(),
            ),
            Self::Float64(values) => Self::Float64(
                indices
                    .iter()
                    .map(|index| index.and_then(|index| values.get(index).copied().flatten()))
                    .collect(),
            ),
            Self::Decimal(values) => Self::Decimal(
                indices
                    .iter()
                    .map(|index| index.and_then(|index| values.get(index).copied().flatten()))
                    .collect(),
            ),
            Self::Date(values) => Self::Date(
                indices
                    .iter()
                    .map(|index| index.and_then(|index| values.get(index).copied().flatten()))
                    .collect(),
            ),
            Self::Timestamp(values) => Self::Timestamp(
                indices
                    .iter()
                    .map(|index| index.and_then(|index| values.get(index).copied().flatten()))
                    .collect(),
            ),
            Self::Utf8(values) => Self::Utf8(
                indices
                    .iter()
                    .map(|index| index.and_then(|index| values.get(index).cloned().flatten()))
                    .collect(),
            ),
            Self::Null(_) => Self::Null(indices.len()),
        }
    }

    /// Builds an array from values, inferring the type from the first
    /// non-null value.
    pub fn from_values(values: impl IntoIterator<Item = Value>) -> Result<Self> {
        let values: Vec<Value> = values.into_iter().collect();
        let mut data_type = DataType::Null;
        for value in &values {
            if value.is_null() {
                continue;
            }
            let observed = value.data_type();
            data_type = if data_type == DataType::Null {
                observed
            } else {
                DataType::common(data_type, observed).unwrap_or(data_type)
            };
        }
        let mut builder = ArrayBuilder::new(data_type);
        for value in &values {
            builder.push(value)?;
        }
        Ok(builder.finish())
    }
}

/// Incrementally builds an [`Array`].
#[derive(Debug)]
pub enum ArrayBuilder {
    /// Builds a boolean column.
    Boolean(Vec<Option<bool>>),
    /// Builds an integer column.
    Int64(Vec<Option<i64>>),
    /// Builds a floating point column.
    Float64(Vec<Option<f64>>),
    /// Builds a decimal column.
    Decimal(Vec<Option<Decimal>>),
    /// Builds a calendar date column.
    Date(Vec<Option<Date>>),
    /// Builds a naive/UTC timestamp column.
    Timestamp(Vec<Option<Timestamp>>),
    /// Builds a text column.
    Utf8(Vec<Option<String>>),
    /// Builds an all-null column.
    Null(usize),
}

impl ArrayBuilder {
    /// Creates a builder for `data_type` with default capacity.
    #[must_use]
    pub fn new(data_type: DataType) -> Self {
        Self::with_capacity(data_type, BATCH_SIZE)
    }

    /// Creates a builder for `data_type` with room for `capacity` values.
    #[must_use]
    pub fn with_capacity(data_type: DataType, capacity: usize) -> Self {
        match data_type {
            DataType::Boolean => Self::Boolean(Vec::with_capacity(capacity)),
            DataType::Int64 => Self::Int64(Vec::with_capacity(capacity)),
            DataType::Float64 => Self::Float64(Vec::with_capacity(capacity)),
            DataType::Decimal => Self::Decimal(Vec::with_capacity(capacity)),
            DataType::Date => Self::Date(Vec::with_capacity(capacity)),
            DataType::Timestamp => Self::Timestamp(Vec::with_capacity(capacity)),
            DataType::Utf8 => Self::Utf8(Vec::with_capacity(capacity)),
            DataType::Null => Self::Null(0),
        }
    }

    /// The type produced by this builder.
    #[must_use]
    pub fn data_type(&self) -> DataType {
        match self {
            Self::Boolean(_) => DataType::Boolean,
            Self::Int64(_) => DataType::Int64,
            Self::Float64(_) => DataType::Float64,
            Self::Decimal(_) => DataType::Decimal,
            Self::Date(_) => DataType::Date,
            Self::Timestamp(_) => DataType::Timestamp,
            Self::Utf8(_) => DataType::Utf8,
            Self::Null(_) => DataType::Null,
        }
    }

    /// Appends one value, widening integers into float or decimal columns and
    /// decimals into float columns when needed.
    pub fn push(&mut self, value: &Value) -> Result<()> {
        match (self, value) {
            (Self::Boolean(values), Value::Boolean(value)) => values.push(Some(*value)),
            (Self::Boolean(values), Value::Null) => values.push(None),
            (Self::Int64(values), Value::Int64(value)) => values.push(Some(*value)),
            (Self::Int64(values), Value::Null) => values.push(None),
            (Self::Float64(values), Value::Float64(value)) => values.push(Some(*value)),
            (Self::Float64(values), Value::Int64(value)) => {
                values.push(Some(int64_to_float64(*value)));
            }
            (Self::Float64(values), Value::Decimal(value)) => {
                values.push(Some(value.to_f64()));
            }
            (Self::Float64(values), Value::Null) => values.push(None),
            (Self::Decimal(values), Value::Decimal(value)) => values.push(Some(*value)),
            (Self::Decimal(values), Value::Int64(value)) => {
                values.push(Some(Decimal::from_i64(*value)));
            }
            (Self::Decimal(values), Value::Null) => values.push(None),
            (Self::Date(values), Value::Date(value)) => values.push(Some(*value)),
            (Self::Date(values), Value::Null) => values.push(None),
            (Self::Timestamp(values), Value::Timestamp(value)) => values.push(Some(*value)),
            (Self::Timestamp(values), Value::Date(value)) => {
                values.push(Some(value.to_timestamp()));
            }
            (Self::Timestamp(values), Value::Null) => values.push(None),
            (Self::Utf8(values), Value::Utf8(value)) => values.push(Some(value.clone())),
            (Self::Utf8(values), Value::Null) => values.push(None),
            (Self::Null(len), Value::Null) => *len += 1,
            (builder, value) => {
                return Err(Error::type_error(format!(
                    "cannot store a {} value in a {} column",
                    value.data_type(),
                    builder.data_type()
                )));
            }
        }
        Ok(())
    }

    /// Appends a null.
    pub fn push_null(&mut self) {
        match self {
            Self::Boolean(values) => values.push(None),
            Self::Int64(values) => values.push(None),
            Self::Float64(values) => values.push(None),
            Self::Decimal(values) => values.push(None),
            Self::Date(values) => values.push(None),
            Self::Timestamp(values) => values.push(None),
            Self::Utf8(values) => values.push(None),
            Self::Null(len) => *len += 1,
        }
    }

    /// Number of values appended so far.
    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            Self::Boolean(values) => values.len(),
            Self::Int64(values) => values.len(),
            Self::Float64(values) => values.len(),
            Self::Decimal(values) => values.len(),
            Self::Date(values) => values.len(),
            Self::Timestamp(values) => values.len(),
            Self::Utf8(values) => values.len(),
            Self::Null(len) => *len,
        }
    }

    /// True when no values have been appended.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Appends another array's values in bulk.
    ///
    /// Integer columns widen into float builders, matching [`ArrayBuilder::push`].
    pub fn append_array(&mut self, array: &Array) -> Result<()> {
        match (self, array) {
            (Self::Boolean(values), Array::Boolean(source)) => {
                values.extend(source.iter().copied());
            }
            (Self::Int64(values), Array::Int64(source)) => {
                values.extend(source.iter().copied());
            }
            (Self::Float64(values), Array::Float64(source)) => {
                values.extend(source.iter().copied());
            }
            (Self::Float64(values), Array::Int64(source)) => {
                values.extend(source.iter().map(|value| value.map(int64_to_float64)));
            }
            (Self::Float64(values), Array::Decimal(source)) => {
                values.extend(source.iter().map(|value| value.map(Decimal::to_f64)));
            }
            (Self::Decimal(values), Array::Decimal(source)) => {
                values.extend(source.iter().copied());
            }
            (Self::Decimal(values), Array::Int64(source)) => {
                values.extend(source.iter().map(|value| value.map(Decimal::from_i64)));
            }
            (Self::Date(values), Array::Date(source)) => {
                values.extend(source.iter().copied());
            }
            (Self::Timestamp(values), Array::Timestamp(source)) => {
                values.extend(source.iter().copied());
            }
            (Self::Timestamp(values), Array::Date(source)) => {
                values.extend(source.iter().map(|value| value.map(Date::to_timestamp)));
            }
            (Self::Utf8(values), Array::Utf8(source)) => {
                values.extend(source.iter().cloned());
            }
            (Self::Null(len), Array::Null(other)) => {
                *len += *other;
            }
            (builder, Array::Null(rows)) => {
                for _ in 0..*rows {
                    builder.push_null();
                }
            }
            (builder, array) => {
                for row in 0..array.len() {
                    builder.push(&array.value(row).unwrap_or(Value::Null))?;
                }
            }
        }
        Ok(())
    }

    /// Finishes the column.
    #[must_use]
    pub fn finish(self) -> Array {
        match self {
            Self::Boolean(values) => Array::Boolean(values),
            Self::Int64(values) => Array::Int64(values),
            Self::Float64(values) => Array::Float64(values),
            Self::Decimal(values) => Array::Decimal(values),
            Self::Date(values) => Array::Date(values),
            Self::Timestamp(values) => Array::Timestamp(values),
            Self::Utf8(values) => Array::Utf8(values),
            Self::Null(len) => Array::Null(len),
        }
    }
}

/// A block of rows stored column by column.
#[derive(Debug, Clone)]
pub struct Batch {
    schema: Arc<Schema>,
    columns: Vec<Array>,
    num_rows: usize,
}

impl Batch {
    /// Builds a batch, checking that the columns match the schema.
    pub fn try_new(schema: Arc<Schema>, columns: Vec<Array>) -> Result<Self> {
        if columns.len() != schema.len() {
            return Err(Error::Internal(format!(
                "batch has {} columns but its schema has {} fields",
                columns.len(),
                schema.len()
            )));
        }
        let mut row_count: Option<usize> = None;
        for (index, column) in columns.iter().enumerate() {
            if let Some(expected) = row_count {
                if column.len() != expected {
                    return Err(Error::Internal(format!(
                        "batch column {index} has {} rows, expected {expected}",
                        column.len()
                    )));
                }
            } else {
                row_count = Some(column.len());
            }
            if let Some(field) = schema.field(index) {
                if column.data_type() != DataType::Null && column.data_type() != field.data_type {
                    return Err(Error::Internal(format!(
                        "batch column {index} has type {} but field '{}' has type {}",
                        column.data_type(),
                        field.name,
                        field.data_type
                    )));
                }
            }
        }
        Ok(Self {
            schema,
            columns,
            num_rows: row_count.unwrap_or(0),
        })
    }

    /// An empty batch with the given schema.
    pub fn empty(schema: Arc<Schema>) -> Self {
        let columns = schema
            .fields()
            .iter()
            .map(|field| ArrayBuilder::new(field.data_type).finish())
            .collect();
        Self {
            schema,
            columns,
            num_rows: 0,
        }
    }

    /// A zero-column batch carrying `num_rows` logical rows.
    ///
    /// Used for `FROM`-less queries such as `SELECT 1 + 1`, where expressions
    /// evaluate over an empty input schema while still producing rows.
    #[must_use]
    pub fn empty_columns(num_rows: usize) -> Self {
        Self {
            schema: Arc::new(Schema::empty()),
            columns: Vec::new(),
            num_rows,
        }
    }

    /// Schema of the batch.
    #[must_use]
    pub fn schema(&self) -> &Arc<Schema> {
        &self.schema
    }

    /// Number of rows.
    #[must_use]
    pub fn num_rows(&self) -> usize {
        self.num_rows
    }

    /// Number of columns.
    #[must_use]
    pub fn num_columns(&self) -> usize {
        self.columns.len()
    }

    /// True when there are no rows.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.num_rows() == 0
    }

    /// Estimated heap/payload bytes held by all columns in this batch.
    #[must_use]
    pub fn estimated_memory_bytes(&self) -> usize {
        self.columns
            .iter()
            .map(Array::estimated_memory_bytes)
            .fold(0usize, usize::saturating_add)
    }

    /// Column at `index`.
    pub fn column(&self, index: usize) -> Result<&Array> {
        self.columns.get(index).ok_or_else(|| {
            Error::Internal(format!(
                "column index {index} is out of bounds for a batch with {} columns",
                self.columns.len()
            ))
        })
    }

    /// Values of row `index`.
    #[must_use]
    pub fn row(&self, index: usize) -> Option<Vec<Value>> {
        (index < self.num_rows()).then(|| {
            self.columns
                .iter()
                .map(|column| column.value(index).unwrap_or(Value::Null))
                .collect()
        })
    }

    /// Gathers selected rows into a new compact batch.
    pub fn gather(&self, indices: &[usize]) -> Result<Self> {
        if self.columns.is_empty() {
            return Ok(Self::empty_columns(indices.len()));
        }
        let mut columns = Vec::with_capacity(self.columns.len());
        for column in &self.columns {
            columns.push(column.take(indices));
        }
        Self::try_new(Arc::clone(&self.schema), columns)
    }

    /// Gathers the rows at `selection` into a new compact batch.
    pub fn take_selection(&self, selection: &SelectionVector) -> Result<Self> {
        self.gather(selection.as_slice())
    }

    /// Iterates over rows as owned values.
    pub fn rows(&self) -> impl Iterator<Item = Vec<Value>> + '_ {
        (0..self.num_rows()).map(move |index| {
            self.columns
                .iter()
                .map(|column| column.value(index).unwrap_or(Value::Null))
                .collect()
        })
    }
}

/// Builds a [`Batch`] row by row.
#[derive(Debug)]
pub struct BatchBuilder {
    schema: Arc<Schema>,
    builders: Vec<ArrayBuilder>,
    rows: usize,
}

impl BatchBuilder {
    /// Creates a builder for `schema`.
    #[must_use]
    pub fn new(schema: Arc<Schema>) -> Self {
        let builders = schema
            .fields()
            .iter()
            .map(|field| ArrayBuilder::with_capacity(field.data_type, BATCH_SIZE))
            .collect();
        Self {
            schema,
            builders,
            rows: 0,
        }
    }

    /// Appends one row of values in schema order.
    pub fn push_row(&mut self, values: &[Value]) -> Result<()> {
        if values.len() != self.builders.len() {
            return Err(Error::Internal(format!(
                "row has {} values but the batch schema has {} fields",
                values.len(),
                self.builders.len()
            )));
        }
        for (builder, value) in self.builders.iter_mut().zip(values) {
            builder.push(value)?;
        }
        self.rows += 1;
        Ok(())
    }

    /// Number of rows collected so far.
    #[must_use]
    pub fn len(&self) -> usize {
        self.rows
    }

    /// True when no rows have been pushed.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// True once the batch has reached [`BATCH_SIZE`].
    #[must_use]
    pub fn is_full(&self) -> bool {
        self.rows >= BATCH_SIZE
    }

    /// Finishes the batch.
    pub fn finish(self) -> Result<Batch> {
        let columns = self
            .builders
            .into_iter()
            .map(ArrayBuilder::finish)
            .collect();
        Batch::try_new(self.schema, columns)
    }
}

#[cfg(test)]
mod tests {

    use super::*;
    use crate::schema::Field;

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]))
    }

    #[test]
    fn builds_and_reads_rows() {
        let mut builder = BatchBuilder::new(schema());
        builder
            .push_row(&[Value::Int64(1), Value::Utf8("a".into())])
            .unwrap();
        builder.push_row(&[Value::Int64(2), Value::Null]).unwrap();
        let batch = builder.finish().unwrap();

        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.row(1).unwrap(), vec![Value::Int64(2), Value::Null]);
        assert_eq!(batch.rows().count(), 2);
    }

    #[test]
    fn selection_keeps_requested_rows() {
        let array = Array::Int64(vec![Some(10), None, Some(30)]);
        assert_eq!(array.take(&[2, 0]), Array::Int64(vec![Some(30), Some(10)]));
    }

    #[test]
    fn selection_gathers_rows_and_optional_positions() {
        let batch = Batch::try_new(
            schema(),
            vec![
                Array::Int64(vec![Some(1), Some(2), Some(3)]),
                Array::Utf8(vec![Some("a".to_string()), None, Some("c".to_string())]),
            ],
        )
        .unwrap();
        let selection = SelectionVector::from_mask(&[false, true, true]);
        let selected = batch.take_selection(&selection).unwrap();
        assert_eq!(selected.num_rows(), 2);
        assert_eq!(
            selected.column(0).unwrap(),
            &Array::Int64(vec![Some(2), Some(3)])
        );
        assert_eq!(
            selected.column(1).unwrap(),
            &Array::Utf8(vec![None, Some("c".to_string())])
        );

        let gathered = batch.gather(&[2, 0]).unwrap();
        assert_eq!(
            gathered.column(0).unwrap(),
            &Array::Int64(vec![Some(3), Some(1)])
        );
        assert_eq!(
            batch
                .column(0)
                .unwrap()
                .take_optional(&[Some(1), None, Some(0)]),
            Array::Int64(vec![Some(2), None, Some(1)])
        );
    }

    #[test]
    fn builders_append_arrays_and_widen_integers() {
        let mut builder = ArrayBuilder::new(DataType::Float64);
        builder
            .append_array(&Array::Float64(vec![Some(1.5), None]))
            .unwrap();
        builder
            .append_array(&Array::Int64(vec![Some(2), None]))
            .unwrap();
        assert_eq!(
            builder.finish(),
            Array::Float64(vec![Some(1.5), None, Some(2.0), None])
        );
    }

    #[test]
    fn value_refs_and_nulls_do_not_clone_text() {
        let array = Array::Utf8(vec![Some("hello".to_string()), None]);
        assert!(!array.is_null(0));
        assert!(array.is_null(1));
        assert!(array.is_null(9));
        assert_eq!(array.value_ref(0), ValueRef::Utf8("hello"));
        assert_eq!(array.value_ref(1), ValueRef::Null);
    }

    #[test]
    fn rejects_wrong_types() {
        let mut builder = BatchBuilder::new(schema());
        assert!(
            builder
                .push_row(&[Value::Utf8("nope".into()), Value::Null])
                .is_err()
        );
    }
    #[test]
    fn builds_decimal_columns_and_coerces_integers() {
        let decimal_schema = Arc::new(Schema::new(vec![Field::new("d", DataType::Decimal, true)]));
        let mut builder = BatchBuilder::new(Arc::clone(&decimal_schema));
        let one_point_five = Value::Decimal(Decimal::parse("1.5").unwrap());
        builder
            .push_row(std::slice::from_ref(&one_point_five))
            .unwrap();
        builder.push_row(&[Value::Int64(2)]).unwrap();
        builder.push_row(&[Value::Null]).unwrap();
        let batch = builder.finish().unwrap();
        assert_eq!(
            batch.column(0).unwrap().value(1),
            Some(Value::Decimal(Decimal::from_i64(2)))
        );
        assert_eq!(batch.row(2).unwrap(), vec![Value::Null]);

        let coerced = Array::from_values(vec![
            Value::Int64(1),
            Value::Decimal(Decimal::parse("2.5").unwrap()),
        ])
        .unwrap();
        assert_eq!(
            coerced,
            Array::Decimal(vec![
                Some(Decimal::from_i64(1)),
                Some(Decimal::parse("2.5").unwrap()),
            ])
        );
    }

    #[test]
    fn empty_columns_preserves_row_count() {
        let batch = Batch::empty_columns(1);
        assert_eq!(batch.num_columns(), 0);
        assert_eq!(batch.num_rows(), 1);
        assert!(!batch.is_empty());

        let gathered = Batch::empty_columns(3).gather(&[0, 2]).unwrap();
        assert_eq!(gathered.num_columns(), 0);
        assert_eq!(gathered.num_rows(), 2);
    }

    #[test]
    fn estimates_batch_and_value_memory_bytes() {
        let mut builder = BatchBuilder::new(schema());
        builder
            .push_row(&[Value::Int64(1), Value::Utf8("hello".into())])
            .unwrap();
        builder.push_row(&[Value::Int64(2), Value::Null]).unwrap();
        let batch = builder.finish().unwrap();
        assert!(batch.estimated_memory_bytes() >= 2 * std::mem::size_of::<Option<i64>>() + 5);
        assert!(
            Value::Utf8("hello".into()).estimated_memory_bytes()
                >= std::mem::size_of::<Value>() + 5
        );
        assert!(
            Value::Utf8("hello".into())
                .to_key()
                .estimated_memory_bytes()
                >= std::mem::size_of::<crate::value::Key>() + 5
        );
    }
}
