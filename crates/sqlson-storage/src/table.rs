//! A single CSV table and its batch stream.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use memmap2::Mmap;
use sqlson_types::{Batch, BatchBuilder, DataType, Error, Result, Schema, Value};

use crate::CsvOptions;
use crate::csv::{RecordReader, decode_field};
use crate::infer::infer_schema;

/// One CSV file exposed as a table.
#[derive(Debug)]
pub struct Table {
    name: String,
    path: PathBuf,
    schema: Arc<Schema>,
    delimiter: u8,
}

impl Table {
    /// Opens `path` and infers its schema.
    pub fn open(
        path: impl Into<PathBuf>,
        name: impl Into<String>,
        options: &CsvOptions,
    ) -> Result<Self> {
        let path = path.into();
        let name = name.into();
        let data = map_file(&path)?;
        let schema = Arc::new(infer_schema(&path, &name, &data, options)?);
        Ok(Self {
            name,
            path,
            schema,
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
        let data = map_file(&self.path)?;
        let (offset, line) = {
            let mut reader = RecordReader::new(&data, self.delimiter, &self.path);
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
            data: Arc::new(data),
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
    data: Arc<Mmap>,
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
        if self.offset >= self.data.len() {
            return None;
        }
        let mut reader = RecordReader::at(
            &self.data,
            self.offset,
            self.delimiter,
            &self.path,
            self.line,
        );
        let mut builder = BatchBuilder::new(Arc::clone(&self.schema));
        let mut fields = Vec::new();
        let mut values = Vec::with_capacity(self.projection.len());

        while !builder.is_full() {
            match reader.next_record(&mut fields) {
                Ok(false) => break,
                Ok(true) => {
                    let line = reader.record_line();
                    if fields.len() != self.table_schema.len() {
                        self.offset = self.data.len();
                        return Some(Err(Error::csv(
                            &self.path,
                            line,
                            format!(
                                "expected {} fields, found {}",
                                self.table_schema.len(),
                                fields.len()
                            ),
                        )));
                    }
                    values.clear();
                    for column_index in &self.projection {
                        let Some(field) = fields.get(*column_index) else {
                            self.offset = self.data.len();
                            return Some(Err(Error::Internal(format!(
                                "column index {column_index} is missing from the scan schema"
                            ))));
                        };
                        let Some(table_field) = self.table_schema.field(*column_index) else {
                            self.offset = self.data.len();
                            return Some(Err(Error::Internal(format!(
                                "column index {column_index} is missing from the table schema"
                            ))));
                        };
                        let text = match decode_field(&self.data, *field) {
                            Ok(text) => text,
                            Err(message) => {
                                self.offset = self.data.len();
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
                                    self.offset = self.data.len();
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
                        self.offset = self.data.len();
                        return Some(Err(Error::csv(
                            &self.path,
                            reader.record_line(),
                            error.to_string(),
                        )));
                    }
                }
                Err(error) => {
                    self.offset = self.data.len();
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

fn map_file(path: &Path) -> Result<Mmap> {
    let file = File::open(path).map_err(|error| Error::io(path, error))?;
    // SAFETY: the file is opened read-only and sqlson never writes to the data
    // directory. Concurrent truncation of a file being queried is outside the
    // v1 contract (documented in the README).
    unsafe { Mmap::map(&file) }.map_err(|error| Error::io(path, error))
}
