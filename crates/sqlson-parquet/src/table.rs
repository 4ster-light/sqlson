//! One Parquet table (single file or multi-file directory) and its batch streams.

use std::cmp::Ordering;
use std::collections::HashSet;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::types::{
    Date32Type, Date64Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type, UInt32Type,
};
use arrow_array::{
    Array, ArrowPrimitiveType, BooleanArray, LargeStringArray, NullArray, PrimitiveArray,
    RecordBatch, StringArray, StringViewArray,
};
use arrow_schema::{DataType as ArrowDataType, Schema as ArrowSchema, TimeUnit};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReader,
    ParquetRecordBatchReaderBuilder,
};
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader, RowGroupMetaData};
use parquet::file::statistics::Statistics;
use sqlson_types::{
    ArrayBuilder, BATCH_SIZE, Batch, ColumnStatistics, DECIMAL_MAX_PRECISION, DECIMAL_MAX_SCALE,
    DataType, Date, Decimal, Error, Field, Result, ScanExpr, ScanMorsel, ScanMorselSource,
    ScanOperand, ScanRequest, Schema, SelectionVector, TableStatistics, Timestamp, Value, ValueRef,
    compare_values,
};

const MILLIS_PER_DAY: i64 = 86_400_000;

/// Per-column statistics for one Parquet row group.
#[derive(Debug, Clone)]
struct ParquetColumnStats {
    null_count: Option<usize>,
    min: Option<Value>,
    max: Option<Value>,
    /// True only when `min`/`max` are exact inclusive bounds, or the column is
    /// proven all-null (`null_count == Some(row_count)`).
    bounds_complete: bool,
}

/// Statistics for one Parquet row group.
#[derive(Debug, Clone)]
struct RowGroupStats {
    row_count: usize,
    columns: Vec<ParquetColumnStats>,
}

/// One physical `.parquet` file backing part of a [`Table`].
#[derive(Debug, Clone)]
struct ParquetPart {
    path: PathBuf,
    metadata: ArrowReaderMetadata,
    row_groups: Vec<RowGroupStats>,
}

/// A Parquet table backed by one or more `.parquet` files.
#[derive(Debug)]
pub(crate) struct Table {
    parts: Vec<ParquetPart>,
    schema: Arc<Schema>,
    table_stats: Option<TableStatistics>,
}

impl Table {
    /// Opens a single `.parquet` file as a table.
    pub(crate) fn open(path: impl Into<PathBuf>, name: impl Into<String>) -> Result<Self> {
        let path = path.into();
        let name = name.into();
        Self::open_files(&name, &[path])
    }

    /// Opens one or more `.parquet` files as a single table.
    ///
    /// All parts must share the same column count, names and mapped sqlson
    /// types; nullability is combined across parts with logical OR.
    pub(crate) fn open_files(name: &str, paths: &[PathBuf]) -> Result<Self> {
        if paths.is_empty() {
            return Err(Error::semantic(format!(
                "Parquet table '{name}' has no data files"
            )));
        }

        let mut parts = Vec::with_capacity(paths.len());
        let mut combined_fields: Option<Vec<Field>> = None;

        for path in paths {
            let file = File::open(path).map_err(|error| Error::io(path, error))?;
            let footer: Arc<ParquetMetaData> = Arc::new(
                ParquetMetaDataReader::new()
                    .parse_and_finish(&file)
                    .map_err(|error| Error::parquet(path, error.to_string()))?,
            );
            let metadata =
                ArrowReaderMetadata::try_new(Arc::clone(&footer), ArrowReaderOptions::default())
                    .map_err(|error| Error::parquet(path, error.to_string()))?;
            let part_schema = map_schema(path, name, metadata.schema())?;
            validate_and_merge_fields(path, name, &mut combined_fields, &part_schema)?;
            let row_groups = extract_row_group_stats(path, footer.as_ref(), metadata.schema())?;
            parts.push(ParquetPart {
                path: path.clone(),
                metadata,
                row_groups,
            });
        }

        let schema = Arc::new(Schema::new(combined_fields.unwrap_or_default()));
        let table_stats = aggregate_table_stats(&parts, schema.len());
        Ok(Self {
            parts,
            schema,
            table_stats,
        })
    }

    /// Full, unprojected schema.
    pub(crate) fn schema(&self) -> &Arc<Schema> {
        &self.schema
    }

    /// Aggregated table statistics when every row group has complete metadata.
    pub(crate) fn statistics(&self) -> Option<&TableStatistics> {
        self.table_stats.as_ref()
    }

    /// Starts a projection-only scan across all parts and row groups.
    pub(crate) fn scan(&self, projection: &[usize]) -> Result<ParquetBatchStream> {
        let request = ScanRequest {
            projection: projection.to_vec(),
            predicate: None,
            limit: None,
            statistics: false,
        };
        self.scan_with(&request)
    }

    /// Starts a scan honoring projection, [`ScanExpr`] predicate, statistics
    /// pruning and limit hints according to the `Catalog::scan_with` contract.
    ///
    /// An opaque non-[`ScanExpr`] predicate payload is ignored together with
    /// `limit`, leaving executor-side filtering and limiting authoritative.
    pub(crate) fn scan_with(&self, request: &ScanRequest) -> Result<ParquetBatchStream> {
        let schema = Arc::new(self.validate_projection(&request.projection)?);
        let (predicate, limit) = resolve_predicate_and_limit(request)?;

        let groups = if limit == Some(0) {
            Vec::new()
        } else {
            self.select_row_groups(&request.projection, predicate.as_ref(), request.statistics)
        };

        let mut part_groups: Vec<(ParquetPart, Vec<usize>)> = Vec::new();
        for (part_index, row_group_index) in groups {
            if let Some((_, existing)) = part_groups
                .last_mut()
                .filter(|(part, _)| self.part_index_matches(part, part_index))
            {
                existing.push(row_group_index);
            } else if let Some(part) = self.parts.get(part_index) {
                part_groups.push((part.clone(), vec![row_group_index]));
            }
        }

        let (selected, column_sources) = build_projection_plan(&request.projection)?;
        Ok(ParquetBatchStream {
            schema,
            selected,
            column_sources,
            parts: part_groups,
            next_part: 0,
            current: None,
            predicate,
            remaining: limit,
        })
    }

    /// Splits the scan into one slice per surviving row group across all parts,
    /// in file and row-group order. `limit` is ignored per `Catalog::scan_morsels`.
    pub(crate) fn scan_morsels(&self, request: &ScanRequest) -> Result<ParquetMorselSource> {
        let schema = Arc::new(self.validate_projection(&request.projection)?);
        let (predicate, _) = resolve_predicate_and_limit(request)?;
        let groups =
            self.select_row_groups(&request.projection, predicate.as_ref(), request.statistics);
        let (selected, column_sources) = build_projection_plan(&request.projection)?;
        Ok(ParquetMorselSource {
            parts: self.parts.clone(),
            schema,
            selected,
            column_sources,
            groups,
            predicate,
            next: 0,
        })
    }

    /// Returns surviving `(part_index, row_group_index)` pairs for unit tests.
    #[cfg(test)]
    pub(crate) fn matching_row_groups(&self, request: &ScanRequest) -> Result<Vec<(usize, usize)>> {
        self.validate_projection(&request.projection)?;
        let (predicate, limit) = resolve_predicate_and_limit(request)?;
        if limit == Some(0) {
            return Ok(Vec::new());
        }
        Ok(self.select_row_groups(&request.projection, predicate.as_ref(), request.statistics))
    }

    fn part_index_matches(&self, candidate: &ParquetPart, part_index: usize) -> bool {
        self.parts
            .get(part_index)
            .is_some_and(|part| part.path == candidate.path)
    }

    fn validate_projection(&self, projection: &[usize]) -> Result<Schema> {
        if projection.is_empty() {
            return Err(Error::Internal(
                "scan projection must contain at least one column".to_string(),
            ));
        }
        self.schema.project(projection)
    }

    fn select_row_groups(
        &self,
        projection: &[usize],
        predicate: Option<&ScanExpr>,
        use_statistics: bool,
    ) -> Vec<(usize, usize)> {
        let mut selected = Vec::new();
        let mut projected_stats = Vec::with_capacity(projection.len());
        for (part_index, part) in self.parts.iter().enumerate() {
            for (rg_index, rg_stats) in part.row_groups.iter().enumerate() {
                if rg_stats.row_count == 0 {
                    continue;
                }
                if use_statistics {
                    if let Some(expr) = predicate {
                        projected_stats.clear();
                        let mut complete = true;
                        for &col_index in projection {
                            if let Some(stats) = rg_stats.columns.get(col_index) {
                                projected_stats.push(stats);
                            } else {
                                complete = false;
                                break;
                            }
                        }
                        if complete
                            && !row_group_can_match(expr, rg_stats.row_count, &projected_stats)
                        {
                            continue;
                        }
                    }
                }
                selected.push((part_index, rg_index));
            }
        }
        selected
    }
}

fn resolve_predicate_and_limit(request: &ScanRequest) -> Result<(Option<ScanExpr>, Option<usize>)> {
    match &request.predicate {
        None => Ok((None, request.limit)),
        Some(predicate) => {
            if let Some(expr) = predicate.as_expr() {
                expr.validate_columns(request.projection.len())?;
                Ok((Some(expr.clone()), request.limit))
            } else {
                // An opaque payload cannot be evaluated here, so ignore both
                // predicate and limit per the Catalog::scan_with contract.
                Ok((None, None))
            }
        }
    }
}

fn build_projection_plan(projection: &[usize]) -> Result<(Vec<usize>, Vec<usize>)> {
    let mut selected = projection.to_vec();
    selected.sort_unstable();
    selected.dedup();
    let mut column_sources = Vec::with_capacity(projection.len());
    for index in projection {
        let position = selected
            .binary_search(index)
            .map_err(|_| Error::Internal(format!("projection column {index} was not selected")))?;
        column_sources.push(position);
    }
    Ok((selected, column_sources))
}

fn validate_and_merge_fields(
    path: &Path,
    table: &str,
    combined: &mut Option<Vec<Field>>,
    part_schema: &Schema,
) -> Result<()> {
    match combined {
        None => {
            *combined = Some(part_schema.fields().to_vec());
            Ok(())
        }
        Some(fields) => {
            if fields.len() != part_schema.len() {
                return Err(Error::parquet(
                    path,
                    format!(
                        "part of table '{table}' has {} column(s), expected {}",
                        part_schema.len(),
                        fields.len()
                    ),
                ));
            }
            for (existing, incoming) in fields.iter_mut().zip(part_schema.fields()) {
                if existing.name != incoming.name || existing.data_type != incoming.data_type {
                    return Err(Error::parquet(
                        path,
                        format!(
                            "part of table '{table}' has column '{}' ({}), expected '{}' ({})",
                            incoming.name, incoming.data_type, existing.name, existing.data_type
                        ),
                    ));
                }
                existing.nullable |= incoming.nullable;
            }
            Ok(())
        }
    }
}

fn open_part_reader(
    part: &ParquetPart,
    selected: &[usize],
    row_groups: Vec<usize>,
) -> Result<ParquetRecordBatchReader> {
    let file = File::open(&part.path).map_err(|error| Error::io(&part.path, error))?;
    let mask = ProjectionMask::roots(part.metadata.parquet_schema(), selected.to_vec());
    ParquetRecordBatchReaderBuilder::new_with_metadata(file, part.metadata.clone())
        .with_batch_size(BATCH_SIZE)
        .with_projection(mask)
        .with_row_groups(row_groups)
        .build()
        .map_err(|error| Error::parquet(&part.path, error.to_string()))
}

struct ActiveReader {
    path: PathBuf,
    reader: ParquetRecordBatchReader,
}

/// Batches decoded from one Parquet table scan across one or more parts.
pub(crate) struct ParquetBatchStream {
    schema: Arc<Schema>,
    selected: Vec<usize>,
    /// For each requested output column, its index in the decoded Arrow batch.
    column_sources: Vec<usize>,
    parts: Vec<(ParquetPart, Vec<usize>)>,
    next_part: usize,
    current: Option<ActiveReader>,
    predicate: Option<ScanExpr>,
    remaining: Option<usize>,
}

impl ParquetBatchStream {
    fn next_batch_raw(&mut self) -> Result<Option<Batch>> {
        loop {
            if let Some(active) = self.current.as_mut() {
                match active.reader.next() {
                    Some(Ok(record)) => {
                        return Ok(Some(convert_record_batch(
                            &active.path,
                            &self.schema,
                            &self.column_sources,
                            record,
                        )?));
                    }
                    Some(Err(error)) => {
                        return Err(Error::parquet(&active.path, error.to_string()));
                    }
                    None => {
                        self.current = None;
                    }
                }
            }
            let Some((part, row_groups)) = self.parts.get(self.next_part) else {
                return Ok(None);
            };
            self.next_part += 1;
            if row_groups.is_empty() {
                continue;
            }
            let reader = open_part_reader(part, &self.selected, row_groups.clone())?;
            self.current = Some(ActiveReader {
                path: part.path.clone(),
                reader,
            });
        }
    }
}

impl Iterator for ParquetBatchStream {
    type Item = Result<Batch>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if self.remaining == Some(0) {
                return None;
            }
            let mut batch = match self.next_batch_raw() {
                Ok(Some(batch)) => batch,
                Ok(None) => return None,
                Err(error) => return Some(Err(error)),
            };
            if let Some(predicate) = &self.predicate {
                match filter_batch(&batch, predicate) {
                    Ok(Some(filtered)) => batch = filtered,
                    Ok(None) => continue,
                    Err(error) => return Some(Err(error)),
                }
            }
            if batch.is_empty() {
                continue;
            }
            if let Some(remaining) = self.remaining.as_mut() {
                if batch.num_rows() > *remaining {
                    let indices: Vec<usize> = (0..*remaining).collect();
                    batch = match batch.gather(&indices) {
                        Ok(sliced) => sliced,
                        Err(error) => return Some(Err(error)),
                    };
                }
                *remaining -= batch.num_rows();
            }
            return Some(Ok(batch));
        }
    }
}

fn filter_batch(batch: &Batch, predicate: &ScanExpr) -> Result<Option<Batch>> {
    let mut selection = SelectionVector::with_capacity(batch.num_rows());
    for (row_index, row) in batch.rows().enumerate() {
        if predicate.matches(&row)? {
            selection.push(row_index);
        }
    }
    if selection.is_empty() {
        Ok(None)
    } else if selection.len() == batch.num_rows() {
        Ok(Some(batch.clone()))
    } else {
        Ok(Some(batch.take_selection(&selection)?))
    }
}

/// Produces one slice per surviving Parquet row group, in file/row-group order.
#[derive(Debug)]
pub(crate) struct ParquetMorselSource {
    parts: Vec<ParquetPart>,
    schema: Arc<Schema>,
    selected: Vec<usize>,
    column_sources: Vec<usize>,
    groups: Vec<(usize, usize)>,
    predicate: Option<ScanExpr>,
    next: usize,
}

impl ScanMorselSource for ParquetMorselSource {
    fn next_morsel(&mut self) -> Result<Option<ScanMorsel>> {
        let Some(&(part_index, row_group_index)) = self.groups.get(self.next) else {
            return Ok(None);
        };
        let ordinal = self.next;
        self.next += 1;
        let part = self.parts.get(part_index).ok_or_else(|| {
            Error::Internal(format!("Parquet part index {part_index} is out of bounds"))
        })?;
        let stream = ParquetBatchStream {
            schema: Arc::clone(&self.schema),
            selected: self.selected.clone(),
            column_sources: self.column_sources.clone(),
            parts: vec![(part.clone(), vec![row_group_index])],
            next_part: 0,
            current: None,
            predicate: self.predicate.clone(),
            remaining: None,
        };
        Ok(Some(ScanMorsel {
            ordinal,
            stream: Box::new(stream),
        }))
    }

    fn morsel_count(&self) -> Option<usize> {
        Some(self.groups.len())
    }
}

fn convert_record_batch(
    path: &Path,
    schema: &Arc<Schema>,
    column_sources: &[usize],
    record: RecordBatch,
) -> Result<Batch> {
    let row_count = record.num_rows();
    let mut builders: Vec<ArrayBuilder> = schema
        .fields()
        .iter()
        .map(|field| ArrayBuilder::with_capacity(field.data_type, row_count))
        .collect();

    for (index, builder) in builders.iter_mut().enumerate() {
        let source = column_sources.get(index).ok_or_else(|| {
            Error::Internal(format!(
                "projected column {index} is missing from the scan mapping"
            ))
        })?;
        let column = record.columns().get(*source).ok_or_else(|| {
            Error::parquet(
                path,
                format!(
                    "decoded batch has {} columns but projection column {source} was expected",
                    record.num_columns()
                ),
            )
        })?;
        let field = schema.field(index).ok_or_else(|| {
            Error::Internal(format!(
                "projected field {index} is missing from the scan schema"
            ))
        })?;
        append_column(column.as_ref(), builder, path, &field.name)?;
    }

    let arrays = builders
        .into_iter()
        .map(ArrayBuilder::finish)
        .collect::<Vec<_>>();
    Batch::try_new(Arc::clone(schema), arrays)
}

fn is_utc_timezone(tz: &str) -> bool {
    tz.eq_ignore_ascii_case("utc")
        || tz == "+00:00"
        || tz == "-00:00"
        || tz.eq_ignore_ascii_case("z")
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
        ArrowDataType::Decimal128(precision, scale) => {
            if u32::from(*precision) > DECIMAL_MAX_PRECISION {
                return Err(Error::parquet(
                    path,
                    format!(
                        "column '{column}' has decimal precision {precision}, exceeding maximum {DECIMAL_MAX_PRECISION}"
                    ),
                ));
            }
            if *scale < 0 || (*scale as u8) > DECIMAL_MAX_SCALE {
                return Err(Error::parquet(
                    path,
                    format!(
                        "column '{column}' has decimal scale {scale}, outside supported range 0..={DECIMAL_MAX_SCALE}"
                    ),
                ));
            }
            Ok(DataType::Decimal)
        }
        ArrowDataType::Date32 | ArrowDataType::Date64 => Ok(DataType::Date),
        ArrowDataType::Timestamp(_, tz) => {
            if let Some(tz) = tz.as_deref() {
                if !is_utc_timezone(tz) {
                    return Err(Error::parquet(
                        path,
                        format!(
                            "column '{column}' has non-UTC timestamp timezone '{tz}'; only naive or UTC timestamps are supported"
                        ),
                    ));
                }
            }
            Ok(DataType::Timestamp)
        }
        ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View => {
            Ok(DataType::Utf8)
        }
        other => Err(Error::parquet(
            path,
            format!(
                "column '{column}' has unsupported Parquet type '{other}'; \
                 supported types are boolean, int8/int16/int32/int64, \
                 uint8/uint16/uint32, float, double, decimal128, date32/date64, \
                 timestamp, utf8 and null"
            ),
        )),
    }
}

fn timestamp_to_micros(unit: TimeUnit, value: i64) -> Option<i64> {
    match unit {
        TimeUnit::Second => value.checked_mul(1_000_000),
        TimeUnit::Millisecond => value.checked_mul(1_000),
        TimeUnit::Microsecond => Some(value),
        TimeUnit::Nanosecond => Some(value.div_euclid(1_000)),
    }
}

fn date64_to_date(millis: i64) -> Result<Date> {
    let days = i32::try_from(millis.div_euclid(MILLIS_PER_DAY))
        .map_err(|_| Error::type_error("date64 value is out of range"))?;
    Date::from_days(days)
}

fn decode_be_signed_i128(bytes: &[u8]) -> Option<i128> {
    if bytes.is_empty() || bytes.len() > 16 {
        return None;
    }
    let fill = if bytes[0] & 0x80 != 0 { 0xFF } else { 0x00 };
    let mut buf = [fill; 16];
    let start = 16 - bytes.len();
    buf[start..].copy_from_slice(bytes);
    Some(i128::from_be_bytes(buf))
}

fn extract_row_group_stats(
    path: &Path,
    footer: &ParquetMetaData,
    arrow_schema: &ArrowSchema,
) -> Result<Vec<RowGroupStats>> {
    let mut result = Vec::with_capacity(footer.num_row_groups());
    for rg in footer.row_groups() {
        let row_count = usize::try_from(rg.num_rows())
            .map_err(|_| Error::parquet(path, "row group has negative row count"))?;
        let mut columns = Vec::with_capacity(arrow_schema.fields().len());
        for (col_index, field) in arrow_schema.fields().iter().enumerate() {
            columns.push(extract_column_stats(
                rg,
                col_index,
                row_count,
                field.data_type(),
            ));
        }
        result.push(RowGroupStats { row_count, columns });
    }
    Ok(result)
}

fn extract_column_stats(
    rg: &RowGroupMetaData,
    col_index: usize,
    row_count: usize,
    arrow_type: &ArrowDataType,
) -> ParquetColumnStats {
    if matches!(arrow_type, ArrowDataType::Null) {
        return ParquetColumnStats {
            null_count: Some(row_count),
            min: None,
            max: None,
            bounds_complete: true,
        };
    }
    if row_count == 0 {
        return ParquetColumnStats {
            null_count: Some(0),
            min: None,
            max: None,
            bounds_complete: true,
        };
    }
    let Some(stats) = rg.column(col_index).statistics() else {
        return ParquetColumnStats {
            null_count: None,
            min: None,
            max: None,
            bounds_complete: false,
        };
    };
    let null_count = stats
        .null_count_opt()
        .and_then(|count| usize::try_from(count).ok());
    if null_count == Some(row_count) {
        return ParquetColumnStats {
            null_count,
            min: None,
            max: None,
            bounds_complete: true,
        };
    }
    if stats.is_min_max_deprecated() || !stats.min_is_exact() || !stats.max_is_exact() {
        return ParquetColumnStats {
            null_count,
            min: None,
            max: None,
            bounds_complete: false,
        };
    }
    match decode_min_max(stats, arrow_type) {
        Some((min, max)) => ParquetColumnStats {
            null_count,
            min: Some(min),
            max: Some(max),
            bounds_complete: true,
        },
        None => ParquetColumnStats {
            null_count,
            min: None,
            max: None,
            bounds_complete: false,
        },
    }
}

fn decode_min_max(stats: &Statistics, arrow_type: &ArrowDataType) -> Option<(Value, Value)> {
    match stats {
        Statistics::Boolean(s) => {
            if matches!(arrow_type, ArrowDataType::Boolean) {
                Some((Value::Boolean(*s.min_opt()?), Value::Boolean(*s.max_opt()?)))
            } else {
                None
            }
        }
        Statistics::Int32(s) => {
            let min = *s.min_opt()?;
            let max = *s.max_opt()?;
            match arrow_type {
                ArrowDataType::Int8 | ArrowDataType::Int16 | ArrowDataType::Int32 => {
                    Some((Value::Int64(i64::from(min)), Value::Int64(i64::from(max))))
                }
                ArrowDataType::UInt8 | ArrowDataType::UInt16 | ArrowDataType::UInt32 => {
                    // Unsigned values stored with unsigned sort order are
                    // non-negative; only trust bounds when both fit in i64
                    // cleanly and preserve ordering.
                    let min_u = min as u32;
                    let max_u = max as u32;
                    if min_u <= max_u {
                        Some((
                            Value::Int64(i64::from(min_u)),
                            Value::Int64(i64::from(max_u)),
                        ))
                    } else {
                        None
                    }
                }
                ArrowDataType::Date32 => Some((
                    Value::Date(Date::from_days(min).ok()?),
                    Value::Date(Date::from_days(max).ok()?),
                )),
                ArrowDataType::Decimal128(_, scale) if *scale >= 0 => Some((
                    Value::Decimal(Decimal::new(i128::from(min), *scale as u8).ok()?),
                    Value::Decimal(Decimal::new(i128::from(max), *scale as u8).ok()?),
                )),
                _ => None,
            }
        }
        Statistics::Int64(s) => {
            let min = *s.min_opt()?;
            let max = *s.max_opt()?;
            match arrow_type {
                ArrowDataType::Int64 => Some((Value::Int64(min), Value::Int64(max))),
                ArrowDataType::Date64 => Some((
                    Value::Date(date64_to_date(min).ok()?),
                    Value::Date(date64_to_date(max).ok()?),
                )),
                ArrowDataType::Timestamp(unit, _) => {
                    let min_m = timestamp_to_micros(*unit, min)?;
                    let max_m = timestamp_to_micros(*unit, max)?;
                    Some((
                        Value::Timestamp(Timestamp::from_micros(min_m).ok()?),
                        Value::Timestamp(Timestamp::from_micros(max_m).ok()?),
                    ))
                }
                ArrowDataType::Decimal128(_, scale) if *scale >= 0 => Some((
                    Value::Decimal(Decimal::new(i128::from(min), *scale as u8).ok()?),
                    Value::Decimal(Decimal::new(i128::from(max), *scale as u8).ok()?),
                )),
                _ => None,
            }
        }
        Statistics::Float(s) => {
            let min = f64::from(*s.min_opt()?);
            let max = f64::from(*s.max_opt()?);
            if min.is_nan() || max.is_nan() {
                None
            } else {
                Some((Value::Float64(min), Value::Float64(max)))
            }
        }
        Statistics::Double(s) => {
            let min = *s.min_opt()?;
            let max = *s.max_opt()?;
            if min.is_nan() || max.is_nan() {
                None
            } else {
                Some((Value::Float64(min), Value::Float64(max)))
            }
        }
        Statistics::ByteArray(s) => {
            let min_bytes = s.min_bytes_opt()?;
            let max_bytes = s.max_bytes_opt()?;
            match arrow_type {
                ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View => {
                    let min_str = std::str::from_utf8(min_bytes).ok()?;
                    let max_str = std::str::from_utf8(max_bytes).ok()?;
                    Some((
                        Value::Utf8(min_str.to_string()),
                        Value::Utf8(max_str.to_string()),
                    ))
                }
                ArrowDataType::Decimal128(_, scale) if *scale >= 0 => {
                    let min_v = decode_be_signed_i128(min_bytes)?;
                    let max_v = decode_be_signed_i128(max_bytes)?;
                    Some((
                        Value::Decimal(Decimal::new(min_v, *scale as u8).ok()?),
                        Value::Decimal(Decimal::new(max_v, *scale as u8).ok()?),
                    ))
                }
                _ => None,
            }
        }
        Statistics::FixedLenByteArray(s) => {
            let min_bytes = s.min_bytes_opt()?;
            let max_bytes = s.max_bytes_opt()?;
            match arrow_type {
                ArrowDataType::Decimal128(_, scale) if *scale >= 0 => {
                    let min_v = decode_be_signed_i128(min_bytes)?;
                    let max_v = decode_be_signed_i128(max_bytes)?;
                    Some((
                        Value::Decimal(Decimal::new(min_v, *scale as u8).ok()?),
                        Value::Decimal(Decimal::new(max_v, *scale as u8).ok()?),
                    ))
                }
                _ => None,
            }
        }
        Statistics::Int96(_) => None,
    }
}

/// Conservatively tests whether a row group can satisfy `expr`.
///
/// Unlike [`ScanExpr::can_match`], this function treats columns with
/// `bounds_complete == false` or `null_count == None` as unknown (returning
/// `true`) instead of confusing missing Parquet metadata with all-null columns.
fn row_group_can_match(
    expr: &ScanExpr,
    row_count: usize,
    projected: &[&ParquetColumnStats],
) -> bool {
    if row_count == 0 {
        return false;
    }
    match expr {
        ScanExpr::Literal(value) => matches!(value, Value::Boolean(true)),
        ScanExpr::Column(index) => {
            let Some(stats) = projected.get(*index) else {
                return true;
            };
            if !stats.bounds_complete {
                return true;
            }
            let col_stats = ColumnStatistics {
                null_count: stats.null_count.unwrap_or(0),
                min: stats.min.clone(),
                max: stats.max.clone(),
            };
            ScanExpr::Column(0).can_match(row_count, &[col_stats])
        }
        ScanExpr::Compare { op, left, right } => {
            let (col_index, literal, op) = match (left, right) {
                (ScanOperand::Column(index), ScanOperand::Literal(value)) => (*index, value, *op),
                (ScanOperand::Literal(value), ScanOperand::Column(index)) => {
                    (*index, value, op.flip())
                }
                _ => return true,
            };
            if literal.is_null() {
                return false;
            }
            let Some(stats) = projected.get(col_index) else {
                return true;
            };
            if !stats.bounds_complete {
                return true;
            }
            let col_stats = ColumnStatistics {
                null_count: stats.null_count.unwrap_or(0),
                min: stats.min.clone(),
                max: stats.max.clone(),
            };
            ScanExpr::Compare {
                op,
                left: ScanOperand::Column(0),
                right: ScanOperand::Literal(literal.clone()),
            }
            .can_match(row_count, &[col_stats])
        }
        ScanExpr::IsNull { operand, negated } => match operand {
            ScanOperand::Literal(value) => value.is_null() != *negated,
            ScanOperand::Column(index) => {
                let Some(stats) = projected.get(*index) else {
                    return true;
                };
                let Some(null_count) = stats.null_count else {
                    return true;
                };
                if *negated {
                    null_count < row_count
                } else {
                    null_count > 0
                }
            }
        },
        ScanExpr::And { left, right } => {
            row_group_can_match(left, row_count, projected)
                && row_group_can_match(right, row_count, projected)
        }
        ScanExpr::Or { left, right } => {
            row_group_can_match(left, row_count, projected)
                || row_group_can_match(right, row_count, projected)
        }
        ScanExpr::Not { .. } => true,
    }
}

fn aggregate_table_stats(parts: &[ParquetPart], column_count: usize) -> Option<TableStatistics> {
    let mut total_rows = 0usize;
    let mut columns: Vec<Option<ColumnStatistics>> = vec![
        Some(ColumnStatistics {
            null_count: 0,
            min: None,
            max: None,
        });
        column_count
    ];

    for part in parts {
        for rg in &part.row_groups {
            total_rows = total_rows.checked_add(rg.row_count)?;
            if rg.row_count == 0 {
                continue;
            }
            for (col_index, slot) in columns.iter_mut().enumerate() {
                let Some(accum) = slot.as_mut() else {
                    continue;
                };
                let Some(rg_col) = rg.columns.get(col_index) else {
                    *slot = None;
                    continue;
                };
                let Some(rg_nulls) = rg_col.null_count else {
                    *slot = None;
                    continue;
                };
                if !rg_col.bounds_complete {
                    *slot = None;
                    continue;
                }
                let Some(sum) = accum.null_count.checked_add(rg_nulls) else {
                    *slot = None;
                    continue;
                };
                accum.null_count = sum;
                if let Some(min_val) = &rg_col.min {
                    match &accum.min {
                        None => accum.min = Some(min_val.clone()),
                        Some(current) => {
                            if let Ok(Some(Ordering::Less)) =
                                compare_values(ValueRef::from(min_val), ValueRef::from(current))
                            {
                                accum.min = Some(min_val.clone());
                            }
                        }
                    }
                }
                if let Some(max_val) = &rg_col.max {
                    match &accum.max {
                        None => accum.max = Some(max_val.clone()),
                        Some(current) => {
                            if let Ok(Some(Ordering::Greater)) =
                                compare_values(ValueRef::from(max_val), ValueRef::from(current))
                            {
                                accum.max = Some(max_val.clone());
                            }
                        }
                    }
                }
            }
        }
    }

    let complete_columns: Option<Vec<ColumnStatistics>> = columns.into_iter().collect();
    complete_columns.map(|columns| TableStatistics {
        row_count: total_rows,
        columns,
    })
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
            })?;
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
        ArrowDataType::Decimal128(_, scale) => {
            let scale = *scale;
            if scale < 0 || (scale as u8) > DECIMAL_MAX_SCALE {
                return Err(Error::parquet(
                    path,
                    format!(
                        "column '{column}' has decimal scale {scale}, outside supported range 0..={DECIMAL_MAX_SCALE}"
                    ),
                ));
            }
            let scale = scale as u8;
            append_primitive_try::<Decimal128Type>(array, builder, path, column, |value| {
                Decimal::new(value, scale)
                    .map(Value::Decimal)
                    .map_err(|error| Error::parquet(path, format!("column '{column}': {error}")))
            })?;
        }
        ArrowDataType::Date32 => {
            append_primitive_try::<Date32Type>(array, builder, path, column, |days| {
                Date::from_days(days)
                    .map(Value::Date)
                    .map_err(|error| Error::parquet(path, format!("column '{column}': {error}")))
            })?;
        }
        ArrowDataType::Date64 => {
            append_primitive_try::<Date64Type>(array, builder, path, column, |millis| {
                date64_to_date(millis)
                    .map(Value::Date)
                    .map_err(|error| Error::parquet(path, format!("column '{column}': {error}")))
            })?;
        }
        ArrowDataType::Timestamp(unit, _) => {
            let unit = *unit;
            let convert = |value: i64| -> Result<Value> {
                let micros = timestamp_to_micros(unit, value).ok_or_else(|| {
                    Error::parquet(path, format!("column '{column}': timestamp overflow"))
                })?;
                Timestamp::from_micros(micros)
                    .map(Value::Timestamp)
                    .map_err(|error| Error::parquet(path, format!("column '{column}': {error}")))
            };
            match unit {
                TimeUnit::Second => {
                    append_primitive_try::<TimestampSecondType>(
                        array, builder, path, column, convert,
                    )?;
                }
                TimeUnit::Millisecond => {
                    append_primitive_try::<TimestampMillisecondType>(
                        array, builder, path, column, convert,
                    )?;
                }
                TimeUnit::Microsecond => {
                    append_primitive_try::<TimestampMicrosecondType>(
                        array, builder, path, column, convert,
                    )?;
                }
                TimeUnit::Nanosecond => {
                    append_primitive_try::<TimestampNanosecondType>(
                        array, builder, path, column, convert,
                    )?;
                }
            }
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

fn append_primitive_try<T>(
    array: &dyn Array,
    builder: &mut ArrayBuilder,
    path: &Path,
    column: &str,
    convert: impl Fn(T::Native) -> Result<Value>,
) -> Result<()>
where
    T: ArrowPrimitiveType,
{
    let typed = downcast_array::<PrimitiveArray<T>>(array, path, column)?;
    for value in typed.iter() {
        match value {
            Some(value) => builder.push(&convert(value)?)?,
            None => builder.push_null(),
        }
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
