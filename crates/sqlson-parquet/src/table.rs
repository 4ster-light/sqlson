//! One Parquet file exposed as a table and its batch stream.

use std::collections::HashSet;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::types::{
    Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type,
    UInt32Type,
};
use arrow_array::{
    Array, ArrowPrimitiveType, BooleanArray, LargeStringArray, NullArray, PrimitiveArray,
    RecordBatch, StringArray, StringViewArray,
};
use arrow_schema::{DataType as ArrowDataType, Schema as ArrowSchema};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReader,
    ParquetRecordBatchReaderBuilder,
};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::ParquetMetaDataReader;
use sqlson_types::{
    ArrayBuilder, BATCH_SIZE, Batch, DataType, Error, Field, Result, ScanMorsel, ScanMorselSource,
    ScanRequest, Schema, Value,
};

/// One Parquet file exposed as a read-only table.
#[derive(Debug)]
pub(crate) struct Table {
    path: PathBuf,
    schema: Arc<Schema>,
    metadata: ArrowReaderMetadata,
    row_groups: usize,
}

impl Table {
    /// Opens `path` and derives its schema from the Parquet metadata.
    pub(crate) fn open(path: impl Into<PathBuf>, name: impl Into<String>) -> Result<Self> {
        let path = path.into();
        let name = name.into();
        let file = File::open(&path).map_err(|error| Error::io(&path, error))?;
        let footer: Arc<ParquetMetaData> = Arc::new(
            ParquetMetaDataReader::new()
                .parse_and_finish(&file)
                .map_err(|error| Error::parquet(&path, error.to_string()))?,
        );
        let row_groups = footer.num_row_groups();
        let metadata = ArrowReaderMetadata::try_new(footer, ArrowReaderOptions::default())
            .map_err(|error| Error::parquet(&path, error.to_string()))?;
        let schema = Arc::new(map_schema(&path, &name, metadata.schema())?);
        Ok(Self {
            path,
            schema,
            metadata,
            row_groups,
        })
    }

    /// Splits the file into one slice per row group.
    ///
    /// As with [`Table::scan`], only the projection reaches the Parquet
    /// reader; predicate and limit hints stay with the executor.
    pub(crate) fn scan_morsels(&self, request: &ScanRequest) -> ParquetMorselSource {
        ParquetMorselSource {
            table: self.clone_ref(),
            projection: request.projection.clone(),
            row_groups: self.row_groups,
            next: 0,
        }
    }

    fn clone_ref(&self) -> TableRef {
        TableRef {
            path: self.path.clone(),
            schema: Arc::clone(&self.schema),
            metadata: self.metadata.clone(),
        }
    }

    /// Full, unprojected schema.
    pub(crate) fn schema(&self) -> &Arc<Schema> {
        &self.schema
    }

    /// Starts a scan that pushes `projection` into the Parquet reader.
    ///
    /// `projection` holds indices into the table schema and must not be empty:
    /// every batch needs at least one column to carry its row count. The
    /// returned batches have columns in the order requested by `projection`.
    pub(crate) fn scan(&self, projection: &[usize]) -> Result<ParquetBatchStream> {
        if projection.is_empty() {
            return Err(Error::Internal(
                "scan projection must contain at least one column".to_string(),
            ));
        }
        let schema = Arc::new(self.schema.project(projection)?);

        // Parquet's projection mask only selects a set of columns and the
        // reader emits them in file order, so remember how to map the decoded
        // columns back to the requested order.
        let mut selected = projection.to_vec();
        selected.sort_unstable();
        selected.dedup();
        let mut column_sources = Vec::with_capacity(projection.len());
        for index in projection {
            let position = selected.binary_search(index).map_err(|_| {
                Error::Internal(format!("projection column {index} was not selected"))
            })?;
            column_sources.push(position);
        }

        let file = File::open(&self.path).map_err(|error| Error::io(&self.path, error))?;
        let mask = ProjectionMask::roots(self.metadata.parquet_schema(), selected);
        let builder =
            ParquetRecordBatchReaderBuilder::new_with_metadata(file, self.metadata.clone())
                .with_batch_size(BATCH_SIZE)
                .with_projection(mask);
        let reader = builder
            .build()
            .map_err(|error| Error::parquet(&self.path, error.to_string()))?;

        Ok(ParquetBatchStream {
            path: self.path.clone(),
            reader,
            schema,
            column_sources,
        })
    }
}

/// The immutable parts of a [`Table`] a morsel stream needs.
#[derive(Debug, Clone)]
struct TableRef {
    path: PathBuf,
    schema: Arc<Schema>,
    metadata: ArrowReaderMetadata,
}

impl TableRef {
    /// Scans one row group with the same column mapping as [`Table::scan`].
    fn scan_row_group(&self, projection: &[usize], row_group: usize) -> Result<ParquetBatchStream> {
        let schema = Arc::new(self.schema.project(projection)?);
        let mut selected = projection.to_vec();
        selected.sort_unstable();
        selected.dedup();
        let mut column_sources = Vec::with_capacity(projection.len());
        for index in projection {
            let position = selected.binary_search(index).map_err(|_| {
                Error::Internal(format!("projection column {index} was not selected"))
            })?;
            column_sources.push(position);
        }
        let file = File::open(&self.path).map_err(|error| Error::io(&self.path, error))?;
        let mask = ProjectionMask::roots(self.metadata.parquet_schema(), selected);
        let builder =
            ParquetRecordBatchReaderBuilder::new_with_metadata(file, self.metadata.clone())
                .with_batch_size(BATCH_SIZE)
                .with_projection(mask)
                .with_row_groups(vec![row_group]);
        let reader = builder
            .build()
            .map_err(|error| Error::parquet(&self.path, error.to_string()))?;
        Ok(ParquetBatchStream {
            path: self.path.clone(),
            reader,
            schema,
            column_sources,
        })
    }
}

/// Produces one slice per Parquet row group, in file order.
#[derive(Debug)]
pub(crate) struct ParquetMorselSource {
    table: TableRef,
    projection: Vec<usize>,
    row_groups: usize,
    next: usize,
}

impl ScanMorselSource for ParquetMorselSource {
    fn next_morsel(&mut self) -> Result<Option<ScanMorsel>> {
        let total = self.row_groups;
        if self.next >= total {
            return Ok(None);
        }
        let ordinal = self.next;
        self.next += 1;
        Ok(Some(ScanMorsel {
            ordinal,
            stream: Box::new(self.table.scan_row_group(&self.projection, ordinal)?),
        }))
    }

    fn morsel_count(&self) -> Option<usize> {
        Some(self.row_groups)
    }
}

/// Batches decoded from one Parquet table scan.
pub(crate) struct ParquetBatchStream {
    path: PathBuf,
    reader: ParquetRecordBatchReader,
    schema: Arc<Schema>,
    /// For each requested output column, its index in the decoded Arrow batch.
    column_sources: Vec<usize>,
}

impl ParquetBatchStream {
    fn convert(&self, record: RecordBatch) -> Result<Batch> {
        let row_count = record.num_rows();
        let mut builders: Vec<ArrayBuilder> = self
            .schema
            .fields()
            .iter()
            .map(|field| ArrayBuilder::with_capacity(field.data_type, row_count))
            .collect();

        for (index, builder) in builders.iter_mut().enumerate() {
            let source = self.column_sources.get(index).ok_or_else(|| {
                Error::Internal(format!(
                    "projected column {index} is missing from the scan mapping"
                ))
            })?;
            let column = record.columns().get(*source).ok_or_else(|| {
                Error::parquet(
                    &self.path,
                    format!(
                        "decoded batch has {} columns but projection column {source} was expected",
                        record.num_columns()
                    ),
                )
            })?;
            let field = self.schema.field(index).ok_or_else(|| {
                Error::Internal(format!(
                    "projected field {index} is missing from the scan schema"
                ))
            })?;
            append_column(column.as_ref(), builder, &self.path, &field.name)?;
        }

        let arrays = builders
            .into_iter()
            .map(ArrayBuilder::finish)
            .collect::<Vec<_>>();
        Batch::try_new(Arc::clone(&self.schema), arrays)
    }
}

impl Iterator for ParquetBatchStream {
    type Item = Result<Batch>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.reader.next()? {
            Ok(record) => Some(self.convert(record)),
            Err(error) => Some(Err(Error::parquet(&self.path, error.to_string()))),
        }
    }
}

fn map_schema(path: &Path, table: &str, arrow_schema: &ArrowSchema) -> Result<Schema> {
    let mut seen = HashSet::new();
    let mut fields = Vec::with_capacity(arrow_schema.fields().len());
    for field in arrow_schema.fields() {
        let name = field.name();
        if name.is_empty() {
            return Err(Error::parquet(path, "column names must not be empty"));
        }
        if !seen.insert(name.clone()) {
            return Err(Error::parquet(
                path,
                format!("duplicate column name '{name}'"),
            ));
        }
        let data_type = map_data_type(path, name, field.data_type())?;
        fields.push(Field::qualified(
            table,
            name,
            data_type,
            field.is_nullable(),
        ));
    }
    Ok(Schema::new(fields))
}

fn map_data_type(path: &Path, column: &str, arrow_type: &ArrowDataType) -> Result<DataType> {
    match arrow_type {
        ArrowDataType::Null => Ok(DataType::Null),
        ArrowDataType::Boolean => Ok(DataType::Boolean),
        ArrowDataType::Int8
        | ArrowDataType::Int16
        | ArrowDataType::Int32
        | ArrowDataType::Int64
        | ArrowDataType::UInt8
        | ArrowDataType::UInt16
        | ArrowDataType::UInt32 => Ok(DataType::Int64),
        ArrowDataType::Float32 | ArrowDataType::Float64 => Ok(DataType::Float64),
        ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View => {
            Ok(DataType::Utf8)
        }
        other => Err(Error::parquet(
            path,
            format!(
                "column '{column}' has unsupported Parquet type '{other}'; \
                 supported types are boolean, int8/int16/int32/int64, \
                 uint8/uint16/uint32, float, double, utf8 and null"
            ),
        )),
    }
}

fn append_column(
    array: &dyn Array,
    builder: &mut ArrayBuilder,
    path: &Path,
    column: &str,
) -> Result<()> {
    match array.data_type() {
        ArrowDataType::Null => {
            let typed = downcast_array::<NullArray>(array, path, column)?;
            for _ in 0..typed.len() {
                builder.push_null();
            }
        }
        ArrowDataType::Boolean => {
            let typed = downcast_array::<BooleanArray>(array, path, column)?;
            for value in typed.iter() {
                push_optional(builder, value.map(Value::Boolean))?;
            }
        }
        ArrowDataType::Int8 => {
            append_primitive::<Int8Type>(array, builder, path, column, |value| {
                Value::Int64(i64::from(value))
            })?
        }
        ArrowDataType::Int16 => {
            append_primitive::<Int16Type>(array, builder, path, column, |value| {
                Value::Int64(i64::from(value))
            })?;
        }
        ArrowDataType::Int32 => {
            append_primitive::<Int32Type>(array, builder, path, column, |value| {
                Value::Int64(i64::from(value))
            })?;
        }
        ArrowDataType::Int64 => {
            append_primitive::<Int64Type>(array, builder, path, column, Value::Int64)?;
        }
        ArrowDataType::UInt8 => {
            append_primitive::<UInt8Type>(array, builder, path, column, |value| {
                Value::Int64(i64::from(value))
            })?;
        }
        ArrowDataType::UInt16 => {
            append_primitive::<UInt16Type>(array, builder, path, column, |value| {
                Value::Int64(i64::from(value))
            })?;
        }
        ArrowDataType::UInt32 => {
            append_primitive::<UInt32Type>(array, builder, path, column, |value| {
                Value::Int64(i64::from(value))
            })?;
        }
        ArrowDataType::Float32 => {
            append_primitive::<Float32Type>(array, builder, path, column, |value| {
                Value::Float64(f64::from(value))
            })?;
        }
        ArrowDataType::Float64 => {
            append_primitive::<Float64Type>(array, builder, path, column, Value::Float64)?;
        }
        ArrowDataType::Utf8 => {
            let typed = downcast_array::<StringArray>(array, path, column)?;
            append_strings(typed.iter(), builder)?;
        }
        ArrowDataType::LargeUtf8 => {
            let typed = downcast_array::<LargeStringArray>(array, path, column)?;
            append_strings(typed.iter(), builder)?;
        }
        ArrowDataType::Utf8View => {
            let typed = downcast_array::<StringViewArray>(array, path, column)?;
            append_strings(typed.iter(), builder)?;
        }
        other => {
            return Err(Error::parquet(
                path,
                format!("column '{column}' decoded with unsupported Arrow type '{other}'"),
            ));
        }
    }
    Ok(())
}

fn append_primitive<T>(
    array: &dyn Array,
    builder: &mut ArrayBuilder,
    path: &Path,
    column: &str,
    convert: impl Fn(T::Native) -> Value,
) -> Result<()>
where
    T: ArrowPrimitiveType,
{
    let typed = downcast_array::<PrimitiveArray<T>>(array, path, column)?;
    for value in typed.iter() {
        push_optional(builder, value.map(&convert))?;
    }
    Ok(())
}

fn append_strings<'a>(
    values: impl Iterator<Item = Option<&'a str>>,
    builder: &mut ArrayBuilder,
) -> Result<()> {
    for value in values {
        push_optional(builder, value.map(|text| Value::Utf8(text.to_string())))?;
    }
    Ok(())
}

fn push_optional(builder: &mut ArrayBuilder, value: Option<Value>) -> Result<()> {
    match value {
        Some(value) => builder.push(&value),
        None => {
            builder.push_null();
            Ok(())
        }
    }
}

fn downcast_array<'a, T: Array + 'static>(
    array: &'a dyn Array,
    path: &Path,
    column: &str,
) -> Result<&'a T> {
    array.as_any().downcast_ref::<T>().ok_or_else(|| {
        Error::parquet(
            path,
            format!(
                "column '{column}' decoded as '{}' but a different Arrow array type was expected",
                array.data_type()
            ),
        )
    })
}
