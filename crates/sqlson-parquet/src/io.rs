//! Parquet file import/export helpers for `COPY`.

use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array, RecordBatch,
    StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{
    DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema, TimeUnit,
};
use parquet::arrow::ArrowWriter;
use sqlson_types::{
    Array, Batch, BatchStream, DECIMAL_MAX_PRECISION, DataType, Decimal, Error, Result, Schema,
    Value,
};

use crate::table::Table;

static PARQUET_TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

const MAX_DECIMAL_MANTISSA: u128 = pow10_const(DECIMAL_MAX_PRECISION as u8) - 1;

const fn pow10_const(power: u8) -> u128 {
    let mut value = 1u128;
    let mut index = 0u8;
    while index < power {
        value *= 10;
        index += 1;
    }
    value
}

/// Reads an entire Parquet file into an owned `(schema, rows)` pair.
pub fn read_parquet_file(path: &Path) -> Result<(Schema, Vec<Vec<Value>>)> {
    let table = Table::open(path, "__copy")?;
    let schema = table.schema().as_ref().clone();
    if schema.is_empty() {
        return Err(Error::parquet(
            path,
            "Parquet file has no columns".to_string(),
        ));
    }
    let projection: Vec<usize> = (0..schema.len()).collect();
    let stream = table.scan(&projection)?;
    let mut rows = Vec::new();
    for batch in stream {
        let batch = batch?;
        rows.extend(batch.rows());
    }
    Ok((schema, rows))
}

/// Writes `stream` (matching `schema`) atomically to `path` as a Parquet file.
///
/// The output is written to a sibling temporary file, synced and renamed over
/// `path`. Returns the number of rows written.
pub fn write_parquet_file(
    path: &Path,
    schema: &Schema,
    stream: &mut dyn BatchStream,
) -> Result<usize> {
    if schema.is_empty() {
        return Err(Error::semantic(
            "COPY TO Parquet requires at least one column".to_string(),
        ));
    }
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| Error::semantic("COPY TO requires a file path".to_string()))?;
    fs::create_dir_all(parent).map_err(|error| Error::io(parent, error))?;
    let counter = PARQUET_TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let temp_path = parent.join(format!(".{file_name}.tmp-{}-{counter}", std::process::id()));
    let outcome = write_parquet_to_temp(&temp_path, schema, stream);
    match outcome {
        Ok(rows) => {
            if let Err(error) = fs::rename(&temp_path, path) {
                let _ = fs::remove_file(&temp_path);
                return Err(Error::io(path, error));
            }
            Ok(rows)
        }
        Err(error) => {
            let _ = fs::remove_file(&temp_path);
            Err(error)
        }
    }
}

fn write_parquet_to_temp(
    temp_path: &Path,
    schema: &Schema,
    stream: &mut dyn BatchStream,
) -> Result<usize> {
    let has_decimal = schema
        .fields()
        .iter()
        .any(|field| field.data_type == DataType::Decimal);

    if has_decimal {
        let mut batches = Vec::new();
        let mut scales = vec![0u8; schema.len()];
        for batch in stream {
            let batch = batch?;
            update_max_scales(&batch, &mut scales)?;
            batches.push(batch);
        }
        let arrow_schema = build_arrow_schema(schema, &scales)?;
        write_batches(
            temp_path,
            arrow_schema,
            &scales,
            batches.into_iter().map(Ok),
        )
    } else {
        let scales = vec![0u8; schema.len()];
        let arrow_schema = build_arrow_schema(schema, &scales)?;
        write_batches(temp_path, arrow_schema, &scales, stream)
    }
}

fn update_max_scales(batch: &Batch, scales: &mut [u8]) -> Result<()> {
    for (col_index, slot) in scales.iter_mut().enumerate() {
        let column = batch.column(col_index)?;
        if let Array::Decimal(values) = column {
            for value in values.iter().flatten() {
                *slot = (*slot).max(value.scale());
            }
        }
    }
    Ok(())
}

fn build_arrow_schema(schema: &Schema, decimal_scales: &[u8]) -> Result<Arc<ArrowSchema>> {
    let headers = schema.headers();
    let mut fields = Vec::with_capacity(schema.len());
    for (index, (field, header)) in schema.fields().iter().zip(headers).enumerate() {
        let scale = decimal_scales.get(index).copied().unwrap_or(0);
        let arrow_type = match field.data_type {
            DataType::Boolean => ArrowDataType::Boolean,
            DataType::Int64 => ArrowDataType::Int64,
            DataType::Float64 => ArrowDataType::Float64,
            DataType::Decimal => {
                ArrowDataType::Decimal128(DECIMAL_MAX_PRECISION as u8, scale as i8)
            }
            DataType::Date => ArrowDataType::Date32,
            DataType::Timestamp => ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
            DataType::Utf8 | DataType::Null => ArrowDataType::Utf8,
        };
        let nullable = field.nullable || field.data_type == DataType::Null;
        fields.push(ArrowField::new(header, arrow_type, nullable));
    }
    Ok(Arc::new(ArrowSchema::new(fields)))
}

fn write_batches(
    path: &Path,
    arrow_schema: Arc<ArrowSchema>,
    decimal_scales: &[u8],
    batches: impl Iterator<Item = Result<Batch>>,
) -> Result<usize> {
    let file = File::create(path).map_err(|error| Error::io(path, error))?;
    let sync_handle = file.try_clone().map_err(|error| Error::io(path, error))?;
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&arrow_schema), None)
        .map_err(|error| Error::parquet(path, error.to_string()))?;

    let mut total_rows = 0usize;
    for batch in batches {
        let batch = batch?;
        if batch.is_empty() {
            continue;
        }
        let record = batch_to_record_batch(path, &batch, &arrow_schema, decimal_scales)?;
        writer
            .write(&record)
            .map_err(|error| Error::parquet(path, error.to_string()))?;
        total_rows += batch.num_rows();
    }

    writer
        .close()
        .map_err(|error| Error::parquet(path, error.to_string()))?;
    sync_handle
        .sync_all()
        .map_err(|error| Error::io(path, error))?;
    Ok(total_rows)
}

fn batch_to_record_batch(
    path: &Path,
    batch: &Batch,
    arrow_schema: &Arc<ArrowSchema>,
    decimal_scales: &[u8],
) -> Result<RecordBatch> {
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
    for col_index in 0..batch.num_columns() {
        let array = batch.column(col_index)?;
        let scale = decimal_scales.get(col_index).copied().unwrap_or(0);
        columns.push(array_to_arrow(path, array, scale)?);
    }
    RecordBatch::try_new(Arc::clone(arrow_schema), columns)
        .map_err(|error| Error::parquet(path, error.to_string()))
}

fn rescale_decimal(path: &Path, value: Decimal, target_scale: u8) -> Result<i128> {
    let diff = target_scale.checked_sub(value.scale()).ok_or_else(|| {
        Error::parquet(
            path,
            format!(
                "decimal value with scale {} exceeds target Parquet scale {target_scale}",
                value.scale()
            ),
        )
    })?;
    let factor = i128::try_from(pow10_const(diff))
        .map_err(|_| Error::parquet(path, "decimal rescale factor overflow"))?;
    let scaled = value
        .mantissa()
        .checked_mul(factor)
        .ok_or_else(|| Error::parquet(path, "decimal value overflows Decimal128(38)"))?;
    if scaled.unsigned_abs() > MAX_DECIMAL_MANTISSA {
        return Err(Error::parquet(
            path,
            format!(
                "decimal value '{value}' exceeds Decimal128({DECIMAL_MAX_PRECISION}, {target_scale}) precision"
            ),
        ));
    }
    Ok(scaled)
}

fn array_to_arrow(path: &Path, array: &Array, decimal_scale: u8) -> Result<ArrayRef> {
    Ok(match array {
        Array::Boolean(values) => Arc::new(BooleanArray::from(values.clone())),
        Array::Int64(values) => Arc::new(Int64Array::from(values.clone())),
        Array::Float64(values) => Arc::new(Float64Array::from(values.clone())),
        Array::Decimal(values) => {
            let mut scaled = Vec::with_capacity(values.len());
            for value in values {
                match value {
                    Some(decimal) => {
                        scaled.push(Some(rescale_decimal(path, *decimal, decimal_scale)?))
                    }
                    None => scaled.push(None),
                }
            }
            let array = Decimal128Array::from(scaled)
                .with_precision_and_scale(DECIMAL_MAX_PRECISION as u8, decimal_scale as i8)
                .map_err(|error| Error::parquet(path, error.to_string()))?;
            Arc::new(array)
        }
        Array::Date(values) => {
            let days: Vec<Option<i32>> = values.iter().map(|v| v.map(|d| d.days())).collect();
            Arc::new(Date32Array::from(days))
        }
        Array::Timestamp(values) => {
            let micros: Vec<Option<i64>> = values.iter().map(|v| v.map(|t| t.micros())).collect();
            Arc::new(TimestampMicrosecondArray::from(micros))
        }
        Array::Utf8(values) => Arc::new(StringArray::from(
            values
                .iter()
                .map(|value| value.as_deref())
                .collect::<Vec<_>>(),
        )),
        Array::Null(len) => Arc::new(StringArray::from(vec![None::<&str>; *len])),
    })
}
