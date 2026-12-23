//! Parquet storage backend for sqlson.
//!
//! A directory of `.parquet` files is exposed as a read-only [`Catalog`]: the
//! file stem is the table name and the schema is read from the Parquet
//! metadata. Scans push the requested column projection down into the Parquet
//! reader, so unneeded columns are not decoded, and return columnar
//! [`Batch`](sqlson_types::Batch)es.
//!
//! # Type mapping
//!
//! Parquet files are decoded through the Apache Arrow Rust implementation and
//! then mapped onto sqlson's type system:
//!
//! | Parquet / Arrow type                       | sqlson type |
//! |--------------------------------------------|-------------|
//! | `BOOLEAN`                                  | `boolean`   |
//! | `INT8`/`INT16`/`INT32`/`INT64`             | `int64`     |
//! | `UINT8`/`UINT16`/`UINT32`                  | `int64`     |
//! | `FLOAT`/`DOUBLE`                           | `float64`   |
//! | `BYTE_ARRAY` with UTF-8 (`Utf8`/`LargeUtf8`) | `utf8`    |
//! | Arrow `Null`                               | `null`      |
//!
//! Required fields map to non-nullable sqlson fields and optional fields map
//! to nullable fields; null values are preserved in batches. Nested types and
//! unsupported scalar types (for example timestamps, dates, Parquet decimal
//! columns, binary, lists, structs or `uint64`) are rejected when the catalog
//! opens.
//!
//! Only projection is pushed into Parquet scans. Predicate, limit and
//! statistics hints on [`ScanRequest`](sqlson_types::ScanRequest) are left to
//! the executor's filter stream through the default `Catalog::scan_with`
//! implementation. Scans can be split into one morsel per row group for
//! parallel execution; a single-row-group file is scanned serially.

#![deny(missing_docs)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

mod table;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use sqlson_types::{BatchStream, Catalog, Error, Result, ScanMorselSource, ScanRequest, Schema};

use crate::table::Table;

/// A directory of Parquet files exposed as read-only tables.
#[derive(Debug, Clone)]
pub struct ParquetCatalog {
    root: PathBuf,
    tables: BTreeMap<String, Arc<Table>>,
}

impl ParquetCatalog {
    /// Opens every `.parquet` file directly inside `root`.
    ///
    /// The file stem is used as the table name. Subdirectories are ignored and
    /// duplicate stems are rejected.
    pub fn open(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        let metadata = std::fs::metadata(&root).map_err(|error| Error::io(&root, error))?;
        if !metadata.is_dir() {
            return Err(Error::semantic(format!(
                "'{}' is not a directory",
                root.display()
            )));
        }

        let mut tables = BTreeMap::new();
        let entries = std::fs::read_dir(&root).map_err(|error| Error::io(&root, error))?;
        for entry in entries {
            let entry = entry.map_err(|error| Error::io(&root, error))?;
            let path = entry.path();
            let is_parquet = path
                .extension()
                .and_then(|extension| extension.to_str())
                .is_some_and(|extension| extension.eq_ignore_ascii_case("parquet"));
            if !is_parquet {
                continue;
            }
            let file_type = entry.file_type().map_err(|error| Error::io(&path, error))?;
            if !file_type.is_file() {
                continue;
            }
            let stem = path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .ok_or_else(|| {
                    Error::semantic(format!(
                        "table file '{}' does not have a UTF-8 name",
                        path.display()
                    ))
                })?;
            let table = Table::open(&path, stem)?;
            if tables.insert(stem.to_string(), Arc::new(table)).is_some() {
                return Err(Error::semantic(format!(
                    "duplicate table name '{stem}' in '{}'",
                    root.display()
                )));
            }
        }

        Ok(Self { root, tables })
    }

    /// Directory this catalog was opened from.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    fn unknown_table(&self, table: &str) -> Error {
        let known = if self.tables.is_empty() {
            "none".to_string()
        } else {
            self.tables.keys().cloned().collect::<Vec<_>>().join(", ")
        };
        Error::semantic(format!("unknown table '{table}'; known tables: {known}"))
    }
}

impl Catalog for ParquetCatalog {
    fn table_schema(&self, table: &str) -> Result<Arc<Schema>> {
        self.tables
            .get(table)
            .map(|table| Arc::clone(table.schema()))
            .ok_or_else(|| self.unknown_table(table))
    }

    fn table_names(&self) -> Result<Vec<String>> {
        Ok(self.tables.keys().cloned().collect())
    }

    fn scan(&self, table: &str, projection: &[usize]) -> Result<Box<dyn BatchStream>> {
        let table = self
            .tables
            .get(table)
            .ok_or_else(|| self.unknown_table(table))?;
        Ok(Box::new(table.scan(projection)?))
    }

    /// One slice per row group. A file with a single row group therefore
    /// cannot scan in parallel; predicate and limit hints stay executor-side.
    fn scan_morsels(
        &self,
        table: &str,
        request: &ScanRequest,
    ) -> Result<Option<Box<dyn ScanMorselSource>>> {
        let table = self
            .tables
            .get(table)
            .ok_or_else(|| self.unknown_table(table))?;
        Ok(Some(Box::new(table.scan_morsels(request))))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use std::fs::File;
    use std::path::Path;
    use std::sync::Arc;

    use arrow_array::{
        ArrayRef, BinaryArray, BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch,
        StringArray,
    };
    use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
    use parquet::arrow::ArrowWriter;
    use sqlson_types::{BATCH_SIZE, Catalog, DataType, ScanPredicate, ScanRequest, Value};

    use super::*;

    fn write_parquet(path: &Path, schema: Arc<ArrowSchema>, columns: Vec<ArrayRef>) {
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
        let file = File::create(path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    fn write_sales(path: &Path) {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("sale_id", ArrowDataType::Int64, false),
            ArrowField::new("region", ArrowDataType::Utf8, true),
            ArrowField::new("amount", ArrowDataType::Float64, true),
            ArrowField::new("units", ArrowDataType::Int32, true),
            ArrowField::new("closed", ArrowDataType::Boolean, true),
        ]));
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![1_i64, 2, 3])),
            Arc::new(StringArray::from(vec![Some("north"), None, Some("east")])),
            Arc::new(Float64Array::from(vec![Some(10.5), None, Some(3.25)])),
            Arc::new(Int32Array::from(vec![Some(2), Some(1), None])),
            Arc::new(BooleanArray::from(vec![Some(false), Some(true), None])),
        ];
        write_parquet(path, schema, columns);
    }

    #[test]
    fn discovers_tables_and_maps_schema_with_nullability() {
        let directory = tempfile::tempdir().unwrap();
        write_sales(&directory.path().join("sales.parquet"));
        std::fs::write(directory.path().join("notes.txt"), "ignored").unwrap();

        let catalog = ParquetCatalog::open(directory.path()).unwrap();
        assert_eq!(catalog.table_names().unwrap(), vec!["sales".to_string()]);
        assert_eq!(catalog.root(), directory.path());

        let schema = catalog.table_schema("sales").unwrap();
        let summaries: Vec<(Option<&str>, &str, DataType, bool)> = schema
            .fields()
            .iter()
            .map(|field| {
                (
                    field.relation.as_deref(),
                    field.name.as_str(),
                    field.data_type,
                    field.nullable,
                )
            })
            .collect();
        assert_eq!(
            summaries,
            vec![
                (Some("sales"), "sale_id", DataType::Int64, false),
                (Some("sales"), "region", DataType::Utf8, true),
                (Some("sales"), "amount", DataType::Float64, true),
                (Some("sales"), "units", DataType::Int64, true),
                (Some("sales"), "closed", DataType::Boolean, true),
            ]
        );

        let error = catalog.table_schema("missing").unwrap_err();
        assert!(
            error.to_string().contains("unknown table 'missing'"),
            "{error}"
        );
    }

    #[test]
    fn scans_projected_columns_in_requested_order_and_preserves_nulls() {
        let directory = tempfile::tempdir().unwrap();
        write_sales(&directory.path().join("sales.parquet"));
        let catalog = ParquetCatalog::open(directory.path()).unwrap();

        let mut stream = catalog.scan("sales", &[2, 0, 1]).unwrap();
        let batch = stream.next().unwrap().unwrap();
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(batch.num_columns(), 3);
        let names: Vec<&str> = batch
            .schema()
            .fields()
            .iter()
            .map(|field| field.name.as_str())
            .collect();
        assert_eq!(names, vec!["amount", "sale_id", "region"]);
        let rows: Vec<Vec<Value>> = batch.rows().collect();
        assert_eq!(
            rows,
            vec![
                vec![
                    Value::Float64(10.5),
                    Value::Int64(1),
                    Value::Utf8("north".to_string()),
                ],
                vec![Value::Null, Value::Int64(2), Value::Null],
                vec![
                    Value::Float64(3.25),
                    Value::Int64(3),
                    Value::Utf8("east".to_string()),
                ],
            ]
        );
        assert!(stream.next().is_none());

        let mut duplicate = catalog.scan("sales", &[0, 0]).unwrap();
        let batch = duplicate.next().unwrap().unwrap();
        assert_eq!(batch.num_columns(), 2);
        assert_eq!(
            batch.row(0).unwrap(),
            vec![Value::Int64(1), Value::Int64(1)]
        );
        assert!(duplicate.next().is_none());
    }

    #[test]
    fn scan_with_delegates_to_projection_scan() {
        let directory = tempfile::tempdir().unwrap();
        write_sales(&directory.path().join("sales.parquet"));
        let catalog = ParquetCatalog::open(directory.path()).unwrap();
        let request = ScanRequest {
            projection: vec![3, 1],
            predicate: Some(ScanPredicate::new(7_u8)),
            limit: Some(1),
            statistics: true,
        };
        let mut stream = catalog.scan_with("sales", &request).unwrap();
        let batch = stream.next().unwrap().unwrap();
        assert_eq!(batch.num_columns(), 2);
        assert_eq!(batch.row(1).unwrap(), vec![Value::Int64(1), Value::Null]);
        assert_eq!(
            batch.schema().field(0).map(|f| f.name.as_str()),
            Some("units")
        );
        assert_eq!(
            batch.schema().field(1).map(|f| f.name.as_str()),
            Some("region")
        );
    }

    #[test]
    fn scan_rejects_empty_and_out_of_bounds_projections() {
        let directory = tempfile::tempdir().unwrap();
        write_sales(&directory.path().join("sales.parquet"));
        let catalog = ParquetCatalog::open(directory.path()).unwrap();
        assert!(catalog.scan("sales", &[]).is_err());
        assert!(catalog.scan("sales", &[9]).is_err());
    }

    #[test]
    fn streams_large_tables_in_bounded_batches() {
        let directory = tempfile::tempdir().unwrap();
        let row_count = BATCH_SIZE * 2 + 7;
        let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "id",
            ArrowDataType::Int64,
            false,
        )]));
        let values: Vec<i64> = (0..row_count as i64).collect();
        write_parquet(
            &directory.path().join("numbers.parquet"),
            schema,
            vec![Arc::new(Int64Array::from(values))],
        );

        let catalog = ParquetCatalog::open(directory.path()).unwrap();
        let stream = catalog.scan("numbers", &[0]).unwrap();
        let mut batches = 0;
        let mut total = 0;
        for batch in stream {
            let batch = batch.unwrap();
            assert!(batch.num_rows() <= BATCH_SIZE);
            batches += 1;
            total += batch.num_rows();
        }
        assert_eq!(total, row_count);
        assert!(batches > 1, "expected multiple batches, got {batches}");
    }

    #[test]
    fn rejects_unsupported_column_types() {
        let directory = tempfile::tempdir().unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "payload",
            ArrowDataType::Binary,
            false,
        )]));
        let values: Vec<Option<&[u8]>> = vec![Some(b"abc")];
        write_parquet(
            &directory.path().join("unsupported.parquet"),
            schema,
            vec![Arc::new(BinaryArray::from_opt_vec(values))],
        );

        let error = ParquetCatalog::open(directory.path()).unwrap_err();
        let message = error.to_string();
        assert!(message.contains("unsupported Parquet type"), "{message}");
        assert!(message.contains("payload"), "{message}");
    }

    #[test]
    fn maps_unsigned_and_wide_arrow_integer_types() {
        use arrow_array::{LargeStringArray, UInt8Array, UInt16Array, UInt32Array};

        let directory = tempfile::tempdir().unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("u8", ArrowDataType::UInt8, false),
            ArrowField::new("u16", ArrowDataType::UInt16, false),
            ArrowField::new("u32", ArrowDataType::UInt32, true),
            ArrowField::new("wide", ArrowDataType::LargeUtf8, true),
        ]));
        let columns: Vec<ArrayRef> = vec![
            Arc::new(UInt8Array::from(vec![1_u8, 255])),
            Arc::new(UInt16Array::from(vec![2_u16, 60000])),
            Arc::new(UInt32Array::from(vec![Some(3_u32), None])),
            Arc::new(LargeStringArray::from(vec![Some("a"), None])),
        ];
        write_parquet(&directory.path().join("numbers.parquet"), schema, columns);

        let catalog = ParquetCatalog::open(directory.path()).unwrap();
        let schema = catalog.table_schema("numbers").unwrap();
        let types: Vec<DataType> = schema
            .fields()
            .iter()
            .map(|field| field.data_type)
            .collect();
        assert_eq!(
            types,
            vec![
                DataType::Int64,
                DataType::Int64,
                DataType::Int64,
                DataType::Utf8,
            ]
        );
        let mut stream = catalog.scan("numbers", &[0, 1, 2, 3]).unwrap();
        let batch = stream.next().unwrap().unwrap();
        assert_eq!(
            batch.row(0).unwrap(),
            vec![
                Value::Int64(1),
                Value::Int64(2),
                Value::Int64(3),
                Value::Utf8("a".to_string()),
            ]
        );
        assert_eq!(
            batch.row(1).unwrap(),
            vec![
                Value::Int64(255),
                Value::Int64(60000),
                Value::Null,
                Value::Null,
            ]
        );
    }
}
