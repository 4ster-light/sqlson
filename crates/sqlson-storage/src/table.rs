//! A single CSV table and its batch stream.

use std::cmp::Ordering;
use std::fs::File;
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use flate2::read::MultiGzDecoder;
use memmap2::Mmap;
use sqlson_types::{
    Batch, BatchBuilder, ColumnStatistics, DataType, Error, Field, Result, ScanExpr, ScanMorsel,
    ScanMorselSource, ScanPredicate, ScanRequest, Schema, TableStatistics, Value, ValueRef,
    compare_values, validate_csv_delimiter,
};

use crate::CsvOptions;
use crate::ReadMode;
use crate::csv::{RawField, RecordReader, decode_field, is_null_marker};
use crate::infer::{PartSource, infer_schema_parts};

/// Bytes backing one CSV part, retained for the lifetime of a table and its
/// scan streams.
///
/// Plain `.csv` files are memory-mapped by default; when mapping fails or
/// [`ReadMode::Buffered`] is selected, their bytes are read into memory.
/// Gzip-compressed `.csv.gz` files are always decompressed into memory.
#[derive(Debug)]
pub(crate) enum TableData {
    /// Read-only mapping of a plain `.csv` file.
    Mapped(MappedFile),
    /// In-memory bytes: read fallback, forced buffered mode or decompressed
    /// gzip data.
    Buffered(Vec<u8>),
}

impl TableData {
    fn open(path: &Path, mode: ReadMode, max_decompressed_bytes: u64) -> Result<Self> {
        if is_gzip_path(path) {
            Self::open_gzip(path, max_decompressed_bytes)
        } else {
            Self::open_with(path, mode, MappedFile::open)
        }
    }

    fn open_with(
        path: &Path,
        mode: ReadMode,
        map: impl FnOnce(&Path) -> Result<MappedFile>,
    ) -> Result<Self> {
        match mode {
            ReadMode::Buffered => Self::read(path),
            ReadMode::Auto => match map(path) {
                Ok(mapped) => Ok(Self::Mapped(mapped)),
                Err(_) => Self::read(path),
            },
        }
    }

    fn open_gzip(path: &Path, max_decompressed_bytes: u64) -> Result<Self> {
        let file = File::open(path).map_err(|error| Error::io(path, error))?;
        let decoder = MultiGzDecoder::new(BufReader::new(file));
        let mut limited = decoder.take(max_decompressed_bytes.saturating_add(1));
        let mut bytes = Vec::new();
        limited
            .read_to_end(&mut bytes)
            .map_err(|error| Error::io(path, error))?;
        if (bytes.len() as u64) > max_decompressed_bytes {
            return Err(Error::csv(
                path,
                1,
                format!("decompressed gzip file exceeds limit of {max_decompressed_bytes} bytes"),
            ));
        }
        Ok(Self::Buffered(bytes))
    }

    fn read(path: &Path) -> Result<Self> {
        std::fs::read(path)
            .map(Self::Buffered)
            .map_err(|error| Error::io(path, error))
    }

    fn bytes(&self) -> &[u8] {
        match self {
            Self::Mapped(mapped) => mapped.bytes(),
            Self::Buffered(bytes) => bytes,
        }
    }
}

fn is_gzip_path(path: &Path) -> bool {
    path.extension()
        .and_then(|extension| extension.to_str())
        .is_some_and(|extension| extension.eq_ignore_ascii_case("gz"))
}

#[derive(Debug)]
struct TablePart {
    path: PathBuf,
    display_path: String,
    data: Arc<TableData>,
    start_offset: usize,
    start_line: usize,
}

/// One CSV file, or one group of CSV files, exposed as a table.
#[derive(Debug)]
pub struct Table {
    name: String,
    parts: Vec<TablePart>,
    schema: Arc<Schema>,
    data_columns: usize,
    include_lineage: bool,
    delimiter: u8,
    has_header: bool,
    null_markers: Arc<[String]>,
    statistics: OnceLock<TableStatistics>,
}

impl Table {
    /// Opens `path`, maps or decompresses it and infers its schema.
    ///
    /// Plain `.csv` files are memory-mapped by default; if the mapping cannot
    /// be created (or [`ReadMode::Buffered`] is selected) the file is read into
    /// memory instead and served through the same scan interface. `.gz` files
    /// are decompressed into memory when the table opens. The mapping or
    /// buffer is kept for the lifetime of the table and shared with every scan
    /// stream, so a scan never reads through a mapping that was dropped.
    pub fn open(
        path: impl Into<PathBuf>,
        name: impl Into<String>,
        options: &CsvOptions,
    ) -> Result<Self> {
        Self::open_files(name, &[path.into()], options)
    }

    /// Opens one or more CSV parts as one logical table.
    ///
    /// Parts are scanned in the order given. When headers are enabled every
    /// part must have the same header; when headerless every part must have
    /// the same number of fields as the first record. Schema inference samples
    /// up to [`CsvOptions::sample_rows`] records across the parts in order.
    pub fn open_files(
        name: impl Into<String>,
        paths: &[PathBuf],
        options: &CsvOptions,
    ) -> Result<Self> {
        let name = name.into();
        validate_csv_delimiter(options.delimiter)?;
        if paths.is_empty() {
            return Err(Error::Internal(format!(
                "table '{name}' requires at least one CSV file"
            )));
        }
        let mut opened = Vec::with_capacity(paths.len());
        for path in paths {
            opened.push((
                path.clone(),
                Arc::new(TableData::open(
                    path,
                    options.read_mode,
                    options.max_decompressed_bytes,
                )?),
            ));
        }
        let sources: Vec<PartSource<'_>> = opened
            .iter()
            .map(|(path, data)| PartSource {
                path: path.as_path(),
                data: data.bytes(),
            })
            .collect();
        let inferred = infer_schema_parts(&name, &sources, options)?;
        let data_columns = inferred.schema.len();
        let schema = if options.include_lineage {
            for reserved in ["_file", "_line"] {
                if inferred
                    .schema
                    .fields()
                    .iter()
                    .any(|field| field.name == reserved)
                {
                    return Err(Error::semantic(format!(
                        "table '{name}' already has a column named '{reserved}', which conflicts with lineage columns"
                    )));
                }
            }
            let mut fields = inferred.schema.fields().to_vec();
            fields.push(Field::qualified(&name, "_file", DataType::Utf8, false));
            fields.push(Field::qualified(&name, "_line", DataType::Int64, false));
            Schema::new(fields)
        } else {
            inferred.schema
        };
        let parts = opened
            .into_iter()
            .zip(inferred.starts)
            .map(|((path, data), start)| {
                let display_path = path.to_string_lossy().into_owned();
                TablePart {
                    path,
                    display_path,
                    data,
                    start_offset: start.offset,
                    start_line: start.line,
                }
            })
            .collect();
        Ok(Self {
            name,
            parts,
            schema: Arc::new(schema),
            data_columns,
            include_lineage: options.include_lineage,
            delimiter: options.delimiter,
            has_header: options.has_header,
            null_markers: Arc::from(options.null_markers.as_slice()),
            statistics: OnceLock::new(),
        })
    }

    /// Table name, derived from the file stem or multi-file directory name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Path of the first backing file.
    #[must_use]
    pub fn path(&self) -> &Path {
        self.parts
            .first()
            .map_or_else(|| Path::new(""), |part| part.path.as_path())
    }

    /// Paths of all backing files in scan order.
    pub fn paths(&self) -> impl Iterator<Item = &Path> {
        self.parts.iter().map(|part| part.path.as_path())
    }

    /// Full, unprojected schema.
    #[must_use]
    pub fn schema(&self) -> &Arc<Schema> {
        &self.schema
    }

    /// Computes and caches row and column statistics for the whole table,
    /// including every part of a multi-file table.
    pub fn statistics(&self) -> Result<TableStatistics> {
        if let Some(statistics) = self.statistics.get() {
            return Ok(statistics.clone());
        }
        let statistics = self.compute_statistics()?;
        let _ = self.statistics.set(statistics.clone());
        Ok(statistics)
    }

    fn compute_statistics(&self) -> Result<TableStatistics> {
        let mut columns = vec![
            ColumnStatistics {
                null_count: 0,
                min: None,
                max: None,
            };
            self.schema.len()
        ];
        let mut row_count = 0;
        let mut fields = Vec::new();
        for part in &self.parts {
            let data = part.data.bytes();
            let mut reader = RecordReader::at(
                data,
                part.start_offset,
                self.delimiter,
                &part.path,
                part.start_line,
            );
            while reader.next_record(&mut fields)? {
                let line = reader.record_line();
                if fields.len() != self.data_columns {
                    let expected_from = if self.has_header {
                        "header"
                    } else {
                        "first record"
                    };
                    let column = if fields.len() < self.data_columns {
                        fields.len() + 1
                    } else {
                        self.data_columns + 1
                    };
                    return Err(Error::csv_at(
                        &part.path,
                        line,
                        column,
                        format!(
                            "expected {} fields from {expected_from}, found {}",
                            self.data_columns,
                            fields.len()
                        ),
                    ));
                }
                for (index, field) in fields.iter().enumerate() {
                    let table_field = self.schema.field(index).ok_or_else(|| {
                        Error::Internal(format!(
                            "column index {index} is missing from the table schema"
                        ))
                    })?;
                    let value = decode_value(
                        data,
                        *field,
                        table_field,
                        &part.path,
                        index + 1,
                        &self.null_markers,
                    )?;
                    let statistics = &mut columns[index];
                    if value.is_null() {
                        statistics.null_count += 1;
                    } else {
                        update_min_max(statistics, &value)?;
                    }
                }
                if self.include_lineage {
                    if let Some(statistics) = columns.get_mut(self.data_columns) {
                        update_min_max(statistics, &Value::Utf8(part.display_path.clone()))?;
                    }
                    if let Some(statistics) = columns.get_mut(self.data_columns + 1) {
                        let line_value = Value::Int64(i64::try_from(line).unwrap_or(i64::MAX));
                        update_min_max(statistics, &line_value)?;
                    }
                }
                row_count += 1;
            }
        }
        Ok(TableStatistics { row_count, columns })
    }

    /// Starts a scan that decodes only `projection`.
    ///
    /// `projection` holds indices into the full schema and must not be empty:
    /// every batch needs at least one column to carry its row count.
    pub fn scan(&self, projection: &[usize]) -> Result<CsvBatchStream> {
        self.scan_with(&ScanRequest {
            projection: projection.to_vec(),
            ..ScanRequest::default()
        })
    }

    /// Starts a scan honoring the projection, predicate, limit and statistics
    /// hints in `request`.
    pub fn scan_with(&self, request: &ScanRequest) -> Result<CsvBatchStream> {
        let prepared = self.prepared_scan(request)?;
        let remaining = if self.pruned(request)? {
            Some(0)
        } else {
            request.limit
        };
        Ok(CsvBatchStream {
            parts: self.full_parts(),
            part_index: 0,
            exhausted: false,
            prepared,
            remaining,
        })
    }

    /// Splits the table into independently scannable slices of roughly
    /// `CSV_MORSEL_RECORDS` records each.
    ///
    /// Slice boundaries are found by walking the records with the same
    /// `RecordReader` the scan uses, so a slice resumed at a boundary parses
    /// exactly the records a serial scan would read next, with identical line
    /// numbers. The walk stops at the first malformed record: the remaining
    /// bytes, and every later part, stay in the last slice so the error is
    /// reported at the same logical position as in a serial scan.
    pub fn scan_morsels(&self, request: &ScanRequest) -> Result<CsvMorselSource> {
        let prepared = self.prepared_scan(request)?;
        let pruned = self.pruned(request)?;
        let parts = self.full_parts();
        let boundaries = if pruned {
            Vec::new()
        } else {
            discover_boundaries(&parts, self.delimiter)?
        };
        Ok(CsvMorselSource {
            parts,
            prepared,
            boundaries,
            next_boundary: 0,
        })
    }

    fn full_parts(&self) -> Vec<ScanPart> {
        self.parts
            .iter()
            .map(|part| ScanPart {
                path: part.path.clone(),
                display_path: part.display_path.clone(),
                data: Arc::clone(&part.data),
                offset: part.start_offset,
                line: part.start_line,
                end: part.data.bytes().len(),
            })
            .collect()
    }

    /// True when statistics prove the pushed predicate cannot match.
    fn pruned(&self, request: &ScanRequest) -> Result<bool> {
        if !request.statistics {
            return Ok(false);
        }
        Ok(
            match request.predicate.as_ref().and_then(ScanPredicate::as_expr) {
                Some(predicate) => self.can_prune_by_statistics(predicate, &request.projection),
                None => false,
            },
        )
    }

    /// Validates the request and resolves its projection and predicate.
    fn prepared_scan(&self, request: &ScanRequest) -> Result<PreparedScan> {
        if request.projection.is_empty() {
            return Err(Error::Internal(
                "scan projection must contain at least one column".to_string(),
            ));
        }
        let schema = Arc::new(self.schema.project(&request.projection)?);
        let predicate = request
            .predicate
            .as_ref()
            .and_then(ScanPredicate::as_expr)
            .cloned();
        if let Some(predicate) = &predicate {
            predicate.validate_columns(request.projection.len())?;
        }
        Ok(PreparedScan {
            projection: request.projection.clone(),
            schema,
            table_schema: Arc::clone(&self.schema),
            data_columns: self.data_columns,
            include_lineage: self.include_lineage,
            delimiter: self.delimiter,
            has_header: self.has_header,
            null_markers: Arc::clone(&self.null_markers),
            predicate,
        })
    }

    fn can_prune_by_statistics(&self, predicate: &ScanExpr, projection: &[usize]) -> bool {
        // Statistics are an optional hint: if they cannot be computed (for
        // example because an unprojected column has malformed data), fall back
        // to a normal scan so error behavior matches a non-statistics scan.
        let Ok(statistics) = self.statistics() else {
            return false;
        };
        let mut projected = Vec::with_capacity(projection.len());
        for index in projection {
            let Some(column) = statistics.columns.get(*index) else {
                return false;
            };
            projected.push(column.clone());
        }
        !predicate.can_match(statistics.row_count, &projected)
    }
}

#[derive(Debug, Clone)]
struct ScanPart {
    path: PathBuf,
    display_path: String,
    data: Arc<TableData>,
    offset: usize,
    line: usize,
    /// Exclusive byte offset at which this part stops for the owning stream.
    end: usize,
}

/// Everything a CSV stream needs besides its parts.
#[derive(Debug, Clone)]
struct PreparedScan {
    projection: Vec<usize>,
    schema: Arc<Schema>,
    table_schema: Arc<Schema>,
    data_columns: usize,
    include_lineage: bool,
    delimiter: u8,
    has_header: bool,
    null_markers: Arc<[String]>,
    predicate: Option<ScanExpr>,
}

/// Data records per scan morsel.
const CSV_MORSEL_RECORDS: usize = 8_192;

/// Batches decoded from one CSV table scan.
#[derive(Debug)]
pub struct CsvBatchStream {
    parts: Vec<ScanPart>,
    part_index: usize,
    exhausted: bool,
    prepared: PreparedScan,
    remaining: Option<usize>,
}

impl Iterator for CsvBatchStream {
    type Item = Result<Batch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.exhausted || self.remaining == Some(0) {
            return None;
        }
        let prepared = &self.prepared;
        let mut builder = BatchBuilder::new(Arc::clone(&prepared.schema));
        let mut fields = Vec::new();
        let mut values = Vec::with_capacity(prepared.projection.len());

        while !builder.is_full() && self.remaining != Some(0) {
            let Some(part) = self.parts.get_mut(self.part_index) else {
                break;
            };
            let data = part.data.bytes();
            if part.offset >= part.end {
                self.part_index += 1;
                continue;
            }
            let mut reader =
                RecordReader::at(data, part.offset, prepared.delimiter, &part.path, part.line);
            let part_end = part.end;
            let mut part_done = false;
            while !builder.is_full() && self.remaining != Some(0) && reader.position() < part_end {
                match reader.next_record(&mut fields) {
                    Ok(false) => {
                        part_done = true;
                        break;
                    }
                    Ok(true) => {
                        let line = reader.record_line();
                        if fields.len() != prepared.data_columns {
                            self.exhausted = true;
                            let expected_from = if prepared.has_header {
                                "header"
                            } else {
                                "first record"
                            };
                            let column = if fields.len() < prepared.data_columns {
                                fields.len() + 1
                            } else {
                                prepared.data_columns + 1
                            };
                            return Some(Err(Error::csv_at(
                                &part.path,
                                line,
                                column,
                                format!(
                                    "expected {} fields from {expected_from}, found {}",
                                    prepared.data_columns,
                                    fields.len()
                                ),
                            )));
                        }
                        values.clear();
                        for column_index in &prepared.projection {
                            if *column_index < prepared.data_columns {
                                let Some(field) = fields.get(*column_index) else {
                                    self.exhausted = true;
                                    return Some(Err(Error::Internal(format!(
                                        "column index {column_index} is missing from the scan schema"
                                    ))));
                                };
                                let Some(table_field) = prepared.table_schema.field(*column_index)
                                else {
                                    self.exhausted = true;
                                    return Some(Err(Error::Internal(format!(
                                        "column index {column_index} is missing from the table schema"
                                    ))));
                                };
                                match decode_value(
                                    data,
                                    *field,
                                    table_field,
                                    &part.path,
                                    *column_index + 1,
                                    &prepared.null_markers,
                                ) {
                                    Ok(value) => values.push(value),
                                    Err(error) => {
                                        self.exhausted = true;
                                        return Some(Err(error));
                                    }
                                }
                            } else if prepared.include_lineage
                                && *column_index == prepared.data_columns
                            {
                                values.push(Value::Utf8(part.display_path.clone()));
                            } else if prepared.include_lineage
                                && *column_index == prepared.data_columns + 1
                            {
                                values.push(Value::Int64(i64::try_from(line).unwrap_or(i64::MAX)));
                            } else {
                                self.exhausted = true;
                                return Some(Err(Error::Internal(format!(
                                    "column index {column_index} is missing from the table schema"
                                ))));
                            }
                        }
                        if let Some(predicate) = &prepared.predicate {
                            match predicate.matches(&values) {
                                Ok(true) => {}
                                Ok(false) => continue,
                                Err(error) => {
                                    self.exhausted = true;
                                    return Some(Err(error));
                                }
                            }
                        }
                        if let Err(error) = builder.push_row(&values) {
                            self.exhausted = true;
                            return Some(Err(Error::csv(&part.path, line, error.to_string())));
                        }
                        if let Some(remaining) = &mut self.remaining {
                            *remaining -= 1;
                        }
                    }
                    Err(error) => {
                        self.exhausted = true;
                        return Some(Err(error));
                    }
                }
            }
            part.offset = reader.position();
            part.line = reader.line();
            if part_done {
                self.part_index += 1;
            }
        }

        if builder.is_empty() {
            return None;
        }
        Some(builder.finish())
    }
}

/// Where one scan slice starts: the part, byte offset and line to resume from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Boundary {
    part: usize,
    offset: usize,
    line: usize,
}

/// Walks every part with the scan's own record reader and records a
/// [`Boundary`] every [`CSV_MORSEL_RECORDS`] records.
fn discover_boundaries(parts: &[ScanPart], delimiter: u8) -> Result<Vec<Boundary>> {
    let first = parts
        .first()
        .ok_or_else(|| Error::Internal("table has no CSV parts to scan".to_string()))?;
    let mut boundaries = vec![Boundary {
        part: 0,
        offset: first.offset,
        line: first.line,
    }];
    let mut records = 0usize;
    let mut fields = Vec::new();
    for (part_index, part) in parts.iter().enumerate() {
        let data = part.data.bytes();
        let mut reader = RecordReader::at(data, part.offset, delimiter, &part.path, part.line);
        while reader.position() < part.end {
            // A malformed record ends the walk; the slice that contains
            // it reports the error when it is scanned.
            match reader.next_record(&mut fields) {
                Ok(true) => {}
                Ok(false) | Err(_) => break,
            }
            records += 1;
            if records % CSV_MORSEL_RECORDS == 0 {
                boundaries.push(Boundary {
                    part: part_index,
                    offset: reader.position(),
                    line: reader.line(),
                });
            }
        }
    }
    // A boundary that lands exactly at the end of the input would only
    // produce an empty trailing slice.
    if let Some(last) = boundaries.last()
        && last.part == parts.len() - 1
        && last.offset >= parts[last.part].end
    {
        boundaries.pop();
    }
    Ok(boundaries)
}

/// Produces the independently scannable slices of one CSV table.
#[derive(Debug)]
pub struct CsvMorselSource {
    parts: Vec<ScanPart>,
    prepared: PreparedScan,
    boundaries: Vec<Boundary>,
    next_boundary: usize,
}

impl CsvMorselSource {
    /// Builds the stream for the slice starting at `start` and ending at
    /// `end` (or the end of the table).
    fn slice(&self, start: Boundary, end: Option<Boundary>) -> CsvBatchStream {
        let last_part = end.map_or(self.parts.len() - 1, |end| end.part);
        let mut parts: Vec<ScanPart> = self.parts[start.part..=last_part].to_vec();
        parts[0].offset = start.offset;
        parts[0].line = start.line;
        if let Some(end) = end {
            let tail = parts.len() - 1;
            parts[tail].end = end.offset;
        }
        CsvBatchStream {
            parts,
            part_index: 0,
            exhausted: false,
            prepared: self.prepared.clone(),
            remaining: None,
        }
    }
}

impl ScanMorselSource for CsvMorselSource {
    fn next_morsel(&mut self) -> Result<Option<ScanMorsel>> {
        let Some(&start) = self.boundaries.get(self.next_boundary) else {
            return Ok(None);
        };
        let ordinal = self.next_boundary;
        self.next_boundary += 1;
        let end = self.boundaries.get(self.next_boundary).copied();
        Ok(Some(ScanMorsel {
            ordinal,
            stream: Box::new(self.slice(start, end)),
        }))
    }

    fn morsel_count(&self) -> Option<usize> {
        Some(self.boundaries.len())
    }
}

fn decode_value(
    data: &[u8],
    field: RawField,
    table_field: &Field,
    path: &Path,
    column: usize,
    null_markers: &[String],
) -> Result<Value> {
    let text = decode_field(data, field)
        .map_err(|message| Error::csv_at(path, field.line, column, message))?;
    if is_null_marker(null_markers, text.as_ref()) {
        Ok(Value::Null)
    } else if table_field.data_type == DataType::Utf8 {
        Ok(Value::Utf8(text.into_owned()))
    } else {
        Value::parse_scalar(&text, table_field.data_type).map_err(|error| {
            Error::csv_at(
                path,
                field.line,
                column,
                format!("column '{}': {error}", table_field.name),
            )
        })
    }
}

fn update_min_max(statistics: &mut ColumnStatistics, value: &Value) -> Result<()> {
    match &statistics.min {
        None => statistics.min = Some(value.clone()),
        Some(current) => {
            if matches!(
                compare_values(ValueRef::from(value), ValueRef::from(current))?,
                Some(Ordering::Less)
            ) {
                statistics.min = Some(value.clone());
            }
        }
    }
    match &statistics.max {
        None => statistics.max = Some(value.clone()),
        Some(current) => {
            if matches!(
                compare_values(ValueRef::from(value), ValueRef::from(current))?,
                Some(Ordering::Greater)
            ) {
                statistics.max = Some(value.clone());
            }
        }
    }
    Ok(())
}

/// A read-only memory mapping retained for as long as it can be read.
///
/// This is the only type that owns an `unsafe` mmap call. Keeping the mapping
/// behind an `Arc` in `Table` ensures every `CsvBatchStream` shares a mapping
/// whose lifetime covers all reads from it.
#[derive(Debug)]
pub(crate) struct MappedFile {
    mmap: Mmap,
}

impl MappedFile {
    // The crate's only unsafe block wraps `memmap2::Mmap::map` here; the
    // allow is scoped to this function so the rest of storage stays safe.
    #[allow(unsafe_code)]
    fn open(path: &Path) -> Result<Self> {
        let file = File::open(path).map_err(|error| Error::io(path, error))?;
        // SAFETY: the file is opened read-only and sqlson never writes to the
        // data directory. The resulting `Mmap` is owned by this struct, which
        // is retained in an `Arc` by `Table` and cloned into every scan stream,
        // so the mapping outlives all slice borrows taken from it. Modifying or
        // truncating the backing file while an engine is open can still fault
        // on the mapped pages; that is outside the documented v1 contract.
        let mmap = unsafe { Mmap::map(&file) }.map_err(|error| Error::io(path, error))?;
        Ok(Self { mmap })
    }

    fn bytes(&self) -> &[u8] {
        &self.mmap
    }
}

#[cfg(test)]
mod tests {

    use std::cell::Cell;
    use std::io;
    use std::io::Write;

    use flate2::Compression;
    use flate2::write::GzEncoder;

    use super::*;

    fn fixture(contents: &[u8]) -> (tempfile::TempDir, PathBuf) {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("table.csv");
        std::fs::write(&path, contents).unwrap();
        (directory, path)
    }

    fn gzip_fixture(contents: &[u8]) -> (tempfile::TempDir, PathBuf) {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("table.csv.gz");
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(contents).unwrap();
        std::fs::write(&path, encoder.finish().unwrap()).unwrap();
        (directory, path)
    }

    #[test]
    fn auto_mode_falls_back_to_buffered_bytes_when_mapping_fails() {
        let contents = b"a,b\n1,hello\n";
        let (_directory, path) = fixture(contents);
        let data = TableData::open_with(&path, ReadMode::Auto, |path| {
            Err(Error::io(path, io::Error::other("mapping unavailable")))
        })
        .unwrap();
        assert!(matches!(data, TableData::Buffered(_)));
        assert_eq!(data.bytes(), contents);
    }

    #[test]
    fn buffered_mode_does_not_attempt_mapping() {
        let contents = b"a,b\r\n1,2\r\n";
        let (_directory, path) = fixture(contents);
        let mapping_attempted = Cell::new(false);
        let data = TableData::open_with(&path, ReadMode::Buffered, |path| {
            mapping_attempted.set(true);
            Err(Error::io(
                path,
                io::Error::other("unexpected mapping attempt"),
            ))
        })
        .unwrap();
        assert!(!mapping_attempted.get());
        assert!(matches!(data, TableData::Buffered(_)));
        assert_eq!(data.bytes(), contents);
    }

    #[test]
    fn auto_mode_uses_the_mapping_when_it_succeeds() {
        let contents = b"a,b\n1,2\n";
        let (_directory, path) = fixture(contents);
        let data = TableData::open(&path, ReadMode::Auto, 1024).unwrap();
        assert!(matches!(data, TableData::Mapped(_)));
        assert_eq!(data.bytes(), contents);
    }

    #[test]
    fn gzip_files_are_always_decompressed_into_buffered_bytes() {
        let contents = b"a,b\n1,2\n";
        let (_directory, path) = gzip_fixture(contents);
        for mode in [ReadMode::Auto, ReadMode::Buffered] {
            let data = TableData::open(&path, mode, 1024).unwrap();
            assert!(matches!(data, TableData::Buffered(_)));
            assert_eq!(data.bytes(), contents);
        }
    }

    #[test]
    fn rejects_gzip_exceeding_decompressed_limit() {
        let contents = "a\n".to_string() + &"x\n".repeat(500);
        let (_directory, path) = gzip_fixture(contents.as_bytes());
        let error = TableData::open(&path, ReadMode::Auto, 128).unwrap_err();
        assert!(error.to_string().contains("exceeds limit"), "{error}");
    }
    fn drain_rows(stream: impl Iterator<Item = Result<Batch>>) -> Vec<Vec<Value>> {
        let mut rows = Vec::new();
        for batch in stream {
            for row in batch.unwrap().rows() {
                rows.push(row);
            }
        }
        rows
    }

    fn drain_rows_until_error(
        stream: impl Iterator<Item = Result<Batch>>,
    ) -> (Vec<Vec<Value>>, Option<String>) {
        let mut rows = Vec::new();
        for batch in stream {
            match batch {
                Ok(batch) => rows.extend(batch.rows()),
                Err(error) => return (rows, Some(error.to_string())),
            }
        }
        (rows, None)
    }

    fn collect_morsels(table: &Table, request: &ScanRequest) -> Vec<Vec<Value>> {
        let mut source = table.scan_morsels(request).unwrap();
        assert!(source.morsel_count().unwrap() >= 2);
        let mut rows = Vec::new();
        while let Some(morsel) = source.next_morsel().unwrap() {
            rows.extend(drain_rows(morsel.stream));
        }
        rows
    }

    #[test]
    fn csv_morsels_concatenate_to_the_serial_scan() {
        let mut contents = String::from("id,note\r\n");
        for id in 1..=8_300i64 {
            match id % 5 {
                0 => contents.push_str(&format!("{id},\"a,b\"\r\n")),
                1 => contents.push_str(&format!("{id},\"line one\nline two\"\r\n")),
                2 => contents.push_str(&format!("{id},\"say \"\"hi\"\"\"\r\n")),
                _ => contents.push_str(&format!("{id},plain\r\n")),
            }
        }
        let (_directory, path) = fixture(contents.as_bytes());
        let table = Table::open(&path, "table", &CsvOptions::default()).unwrap();
        let request = ScanRequest {
            projection: vec![1, 0],
            ..ScanRequest::default()
        };
        let serial = drain_rows(table.scan_with(&request).unwrap());
        assert_eq!(serial.len(), 8_300);
        assert_eq!(collect_morsels(&table, &request), serial);
    }

    #[test]
    fn csv_morsels_keep_a_malformed_tail_in_the_last_slice() {
        let mut contents = String::from("id,note\n");
        for id in 1..=8_200i64 {
            contents.push_str(&format!("{id},ok\n"));
        }
        contents.push_str("8201,\"unterminated\n");
        let (_directory, path) = fixture(contents.as_bytes());
        let table = Table::open(&path, "table", &CsvOptions::default()).unwrap();
        let request = ScanRequest {
            projection: vec![0, 1],
            ..ScanRequest::default()
        };
        let (serial_rows, serial_error) =
            drain_rows_until_error(table.scan_with(&request).unwrap());
        assert!(serial_error.is_some());
        let mut source = table.scan_morsels(&request).unwrap();
        let mut morsel_rows = Vec::new();
        let mut morsel_error = None;
        while morsel_error.is_none() {
            let morsel = source.next_morsel().unwrap().unwrap();
            let (rows, error) = drain_rows_until_error(morsel.stream);
            morsel_rows.extend(rows);
            morsel_error = error;
        }
        assert_eq!(morsel_rows, serial_rows);
        assert_eq!(morsel_error, serial_error);
    }
}
