//! A single CSV table and its batch stream.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use memmap2::Mmap;
use sqlson_types::{Batch, BatchBuilder, DataType, Error, Result, Schema, Value};

use crate::csv::{RecordReader, decode_field};
use crate::infer::infer_schema;
use crate::{CsvOptions, ReadMode};

/// One CSV file exposed as a table.
#[derive(Debug)]
pub struct Table {
    name: String,
    path: PathBuf,
    schema: Arc<Schema>,
    data: Arc<TableData>,
    delimiter: u8,
}

impl Table {
    /// Opens `path`, maps it read-only and infers its schema.
    ///
    /// If the mapping cannot be created, the file is read into memory instead
    /// and served through the same scan interface. The mapping or buffer is
    /// kept for the lifetime of the table and shared with every scan stream,
    /// so a scan never reads through a mapping that was dropped.
    pub fn open(
        path: impl Into<PathBuf>,
        name: impl Into<String>,
        options: &CsvOptions,
    ) -> Result<Self> {
        let path = path.into();
        let name = name.into();
        let data = Arc::new(TableData::open(&path, options.read_mode)?);
        let schema = Arc::new(infer_schema(&path, &name, data.bytes(), options)?);
        Ok(Self {
            name,
            path,
            schema,
            data,
            delimiter: options.delimiter,
        })
    }

    /// Table name, derived from the file stem.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Path of the backing file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Full, unprojected schema.
    #[must_use]
    pub fn schema(&self) -> &Arc<Schema> {
        &self.schema
    }

    /// Starts a scan that decodes only `projection`.
    ///
    /// `projection` holds indices into the full schema and must not be empty:
    /// every batch needs at least one column to carry its row count.
    pub fn scan(&self, projection: &[usize]) -> Result<CsvBatchStream> {
        if projection.is_empty() {
            return Err(Error::Internal(
                "scan projection must contain at least one column".to_string(),
            ));
        }
        let schema = Arc::new(self.schema.project(projection)?);
        let data = Arc::clone(&self.data);
        let (offset, line) = {
            let mut reader = RecordReader::new(data.bytes(), self.delimiter, &self.path);
            let mut header = Vec::new();
            if !reader.next_record(&mut header)? {
                return Err(Error::csv(
                    &self.path,
                    1,
                    "file is empty; a header row is required",
                ));
            }
            (reader.position(), reader.line())
        };
        Ok(CsvBatchStream {
            path: self.path.clone(),
            data,
            offset,
            line,
            projection: projection.to_vec(),
            schema,
            table_schema: Arc::clone(&self.schema),
            delimiter: self.delimiter,
        })
    }
}

/// Batches decoded from one CSV table scan.
#[derive(Debug)]
pub struct CsvBatchStream {
    path: PathBuf,
    data: Arc<TableData>,
    offset: usize,
    line: usize,
    projection: Vec<usize>,
    schema: Arc<Schema>,
    table_schema: Arc<Schema>,
    delimiter: u8,
}

impl Iterator for CsvBatchStream {
    type Item = Result<Batch>;

    fn next(&mut self) -> Option<Self::Item> {
        let data = self.data.bytes();
        if self.offset >= data.len() {
            return None;
        }
        let mut reader = RecordReader::at(data, self.offset, self.delimiter, &self.path, self.line);
        let mut builder = BatchBuilder::new(Arc::clone(&self.schema));
        let mut fields = Vec::new();
        let mut values = Vec::with_capacity(self.projection.len());

        while !builder.is_full() {
            match reader.next_record(&mut fields) {
                Ok(false) => break,
                Ok(true) => {
                    let line = reader.record_line();
                    if fields.len() != self.table_schema.len() {
                        self.offset = data.len();
                        return Some(Err(Error::csv(
                            &self.path,
                            line,
                            format!(
                                "expected {} fields from header, found {}",
                                self.table_schema.len(),
                                fields.len()
                            ),
                        )));
                    }
                    values.clear();
                    for column_index in &self.projection {
                        let Some(field) = fields.get(*column_index) else {
                            self.offset = data.len();
                            return Some(Err(Error::Internal(format!(
                                "column index {column_index} is missing from the scan schema"
                            ))));
                        };
                        let Some(table_field) = self.table_schema.field(*column_index) else {
                            self.offset = data.len();
                            return Some(Err(Error::Internal(format!(
                                "column index {column_index} is missing from the table schema"
                            ))));
                        };
                        let text = match decode_field(data, *field) {
                            Ok(text) => text,
                            Err(message) => {
                                self.offset = data.len();
                                return Some(Err(Error::csv(&self.path, line, message)));
                            }
                        };
                        let value = if text.is_empty() {
                            Value::Null
                        } else if table_field.data_type == DataType::Utf8 {
                            Value::Utf8(text.into_owned())
                        } else {
                            match Value::parse_scalar(&text, table_field.data_type) {
                                Ok(value) => value,
                                Err(error) => {
                                    self.offset = data.len();
                                    return Some(Err(Error::csv(
                                        &self.path,
                                        line,
                                        format!("column '{}': {error}", table_field.name),
                                    )));
                                }
                            }
                        };
                        values.push(value);
                    }
                    if let Err(error) = builder.push_row(&values) {
                        self.offset = data.len();
                        return Some(Err(Error::csv(
                            &self.path,
                            reader.record_line(),
                            error.to_string(),
                        )));
                    }
                }
                Err(error) => {
                    self.offset = data.len();
                    return Some(Err(error));
                }
            }
        }

        self.offset = reader.position();
        self.line = reader.line();
        if builder.is_empty() {
            return None;
        }
        Some(builder.finish())
    }
}

/// File contents retained for the lifetime of a table and its scan streams.
///
/// Memory mapping is attempted by default; when it fails the file is read into
/// memory. [`ReadMode::Buffered`] bypasses mapping entirely.
#[derive(Debug)]
pub(crate) enum TableData {
    Mapped(MappedFile),
    Buffered(Vec<u8>),
}

impl TableData {
    fn open(path: &Path, mode: ReadMode) -> Result<Self> {
        Self::open_with(path, mode, MappedFile::open)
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
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use std::cell::Cell;
    use std::io;

    use super::*;

    fn fixture(contents: &[u8]) -> (tempfile::TempDir, PathBuf) {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("table.csv");
        std::fs::write(&path, contents).unwrap();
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
        let data = TableData::open(&path, ReadMode::Auto).unwrap();
        assert!(matches!(data, TableData::Mapped(_)));
        assert_eq!(data.bytes(), contents);
    }
}
