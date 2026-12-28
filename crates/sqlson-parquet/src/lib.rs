//! Parquet storage backend for sqlson.
//!
//! A directory of `.parquet` files (and subdirectories of `.parquet` parts) is
//! exposed as a read-only [`Catalog`]: the file stem or directory name is the
//! table name and the schema is read from the Parquet metadata. Scans push the
//! requested column projection, [`ScanExpr`](sqlson_types::ScanExpr) predicates
//! (including row-group pruning from Parquet column statistics) and limits into
//! the Parquet reader, and return columnar [`Batch`](sqlson_types::Batch)es.
//!
//! # Type mapping
//!
//! Parquet files are decoded through the Apache Arrow Rust implementation and
//! then mapped onto sqlson's type system:
//!
//! | Parquet / Arrow type                          | sqlson type |
//! |-----------------------------------------------|-------------|
//! | `BOOLEAN`                                     | `boolean`   |
//! | `INT8`/`INT16`/`INT32`/`INT64`                | `int64`     |
//! | `UINT8`/`UINT16`/`UINT32`                     | `int64`     |
//! | `FLOAT`/`DOUBLE`                              | `float64`   |
//! | `DECIMAL128(p <= 38, 0 <= s <= 18)`           | `decimal`   |
//! | `DATE32`/`DATE64`                             | `date`      |
//! | `TIMESTAMP` (naive or UTC)                    | `timestamp` |
//! | `BYTE_ARRAY` with UTF-8 (`Utf8`/`LargeUtf8`/`Utf8View`) | `utf8` |
//! | Arrow `Null`                                  | `null`      |
//!
//! Required fields map to non-nullable sqlson fields and optional fields map
//! to nullable fields; null values are preserved in batches. Nested types and
//! unsupported scalar types (for example non-UTC timestamps, out-of-range
//! decimals, binary, lists, structs or `uint64`) are rejected when the catalog
//! opens.
//!
//! Scans can be split into one morsel per surviving row group across all parts
//! for parallel execution; a single-row-group file is scanned serially.

#![deny(missing_docs)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

mod io;
mod table;

pub use io::{read_parquet_file, write_parquet_file};

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use sqlson_types::{
    BatchStream, Catalog, Error, Result, ScanMorselSource, ScanRequest, Schema, TableStatistics,
};

use crate::table::Table;

/// Returns the table name (file stem) for a `.parquet` file path.
#[must_use]
pub fn parquet_table_name(path: &Path) -> Option<String> {
    let is_parquet = path
        .extension()
        .and_then(|extension| extension.to_str())
        .is_some_and(|extension| extension.eq_ignore_ascii_case("parquet"));
    if !is_parquet {
        return None;
    }
    let stem = path.file_stem()?.to_str()?;
    if stem.is_empty() {
        None
    } else {
        Some(stem.to_string())
    }
}

fn parquet_parts_in_directory(directory: &Path) -> Result<Vec<PathBuf>> {
    let mut parts = Vec::new();
    let entries = std::fs::read_dir(directory).map_err(|error| Error::io(directory, error))?;
    for entry in entries {
        let entry = entry.map_err(|error| Error::io(directory, error))?;
        let path = entry.path();
        let file_type = entry.file_type().map_err(|error| Error::io(&path, error))?;
        if file_type.is_file() && parquet_table_name(&path).is_some() {
            parts.push(path);
        }
    }
    parts.sort();
    Ok(parts)
}

/// A directory (or single file) of Parquet data exposed as read-only tables.
#[derive(Debug, Clone)]
pub struct ParquetCatalog {
    root: PathBuf,
    tables: BTreeMap<String, Arc<Table>>,
}

impl ParquetCatalog {
    /// Opens every `.parquet` file and multi-file Parquet directory directly
    /// inside `root`.
    ///
    /// A direct `.parquet` file is a single-file table named after its stem. A
    /// direct subdirectory containing one or more `.parquet` files is a
    /// multi-file table named after the directory; its parts are sorted
    /// lexicographically by path. Nested subdirectories and non-Parquet files
    /// are ignored. Duplicate table names are rejected.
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
            let file_type = entry.file_type().map_err(|error| Error::io(&path, error))?;
            if file_type.is_file() {
                let Some(stem) = parquet_table_name(&path) else {
                    continue;
                };
                if tables.contains_key(&stem) {
                    return Err(Error::semantic(format!(
                        "duplicate table name '{stem}' in '{}'",
                        root.display()
                    )));
                }
                let table = Table::open(&path, &stem)?;
                tables.insert(stem, Arc::new(table));
            } else if file_type.is_dir() {
                let parts = parquet_parts_in_directory(&path)?;
                if parts.is_empty() {
                    continue;
                }
                let name = path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .filter(|name| !name.is_empty())
                    .ok_or_else(|| {
                        Error::semantic(format!(
                            "table directory '{}' does not have a UTF-8 name",
                            path.display()
                        ))
                    })?
                    .to_string();
                if tables.contains_key(&name) {
                    return Err(Error::semantic(format!(
                        "duplicate table name '{name}' in '{}'",
                        root.display()
                    )));
                }
                let table = Table::open_files(&name, &parts)?;
                tables.insert(name, Arc::new(table));
            }
        }

        Ok(Self { root, tables })
    }

    /// Opens a single `.parquet` file as a one-table read-only catalog.
    ///
    /// The file stem becomes the table name.
    pub fn open_file(path: impl Into<PathBuf>) -> Result<Self> {
        let path = path.into();
        let metadata = std::fs::metadata(&path).map_err(|error| Error::io(&path, error))?;
        if !metadata.is_file() {
            return Err(Error::semantic(format!(
                "'{}' is not a file",
                path.display()
            )));
        }
        let stem = parquet_table_name(&path).ok_or_else(|| {
            Error::semantic(format!(
                "'{}' is not a valid .parquet file with a UTF-8 stem",
                path.display()
            ))
        })?;
        let table = Table::open(&path, &stem)?;
        let root = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."))
            .to_path_buf();
        let mut tables = BTreeMap::new();
        tables.insert(stem, Arc::new(table));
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

    fn scan_with(&self, table: &str, request: &ScanRequest) -> Result<Box<dyn BatchStream>> {
        let table = self
            .tables
            .get(table)
            .ok_or_else(|| self.unknown_table(table))?;
        Ok(Box::new(table.scan_with(request)?))
    }

    /// One slice per surviving row group across all parts, in file and
    /// row-group order. `limit` is ignored per `Catalog::scan_morsels`.
    fn scan_morsels(
        &self,
        table: &str,
        request: &ScanRequest,
    ) -> Result<Option<Box<dyn ScanMorselSource>>> {
        let table = self
            .tables
            .get(table)
            .ok_or_else(|| self.unknown_table(table))?;
        Ok(Some(Box::new(table.scan_morsels(request)?)))
    }

    fn supports_scan_pushdown(&self) -> bool {
        true
    }

    fn table_statistics(&self, table: &str) -> Result<Option<TableStatistics>> {
        let table = self
            .tables
            .get(table)
            .ok_or_else(|| self.unknown_table(table))?;
        Ok(table.statistics().cloned())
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

    #[test]
    fn maps_decimal_date_and_timestamp_types() {
        use arrow_array::{
            Date32Array, Date64Array, Decimal128Array, TimestampMicrosecondArray,
            TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
        };
        use arrow_schema::TimeUnit;
        use sqlson_types::{Date, Decimal, Timestamp};

        let directory = tempfile::tempdir().unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("price", ArrowDataType::Decimal128(18, 2), true),
            ArrowField::new("d32", ArrowDataType::Date32, true),
            ArrowField::new("d64", ArrowDataType::Date64, true),
            ArrowField::new(
                "ts_s",
                ArrowDataType::Timestamp(TimeUnit::Second, None),
                true,
            ),
            ArrowField::new(
                "ts_ms",
                ArrowDataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                true,
            ),
            ArrowField::new(
                "ts_us",
                ArrowDataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
                true,
            ),
            ArrowField::new(
                "ts_ns",
                ArrowDataType::Timestamp(TimeUnit::Nanosecond, None),
                true,
            ),
        ]));
        let pre_epoch = Date::from_ymd(1969, 12, 31).unwrap();
        let d2 = Date::from_ymd(2025, 3, 15).unwrap();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(
                Decimal128Array::from(vec![Some(-12345_i128), None, Some(9900_i128)])
                    .with_precision_and_scale(18, 2)
                    .unwrap(),
            ),
            Arc::new(Date32Array::from(vec![
                Some(pre_epoch.days()),
                None,
                Some(d2.days()),
            ])),
            Arc::new(Date64Array::from(vec![
                Some(i64::from(pre_epoch.days()) * 86_400_000),
                None,
                Some(i64::from(d2.days()) * 86_400_000),
            ])),
            Arc::new(TimestampSecondArray::from(vec![
                Some(0_i64),
                None,
                Some(65),
            ])),
            Arc::new(
                TimestampMillisecondArray::from(vec![Some(-1_500_i64), None, Some(1_250)])
                    .with_timezone("UTC"),
            ),
            Arc::new(
                TimestampMicrosecondArray::from(vec![Some(1_000_001_i64), None, Some(-1)])
                    .with_timezone("+00:00"),
            ),
            Arc::new(TimestampNanosecondArray::from(vec![
                Some(1_000_000_500_i64),
                None,
                Some(-500),
            ])),
        ];
        write_parquet(&directory.path().join("rich.parquet"), schema, columns);

        let catalog = ParquetCatalog::open(directory.path()).unwrap();
        let sql_schema = catalog.table_schema("rich").unwrap();
        let types: Vec<DataType> = sql_schema.fields().iter().map(|f| f.data_type).collect();
        assert_eq!(
            types,
            vec![
                DataType::Decimal,
                DataType::Date,
                DataType::Date,
                DataType::Timestamp,
                DataType::Timestamp,
                DataType::Timestamp,
                DataType::Timestamp,
            ]
        );
        let mut stream = catalog.scan("rich", &[0, 1, 2, 3, 4, 5, 6]).unwrap();
        let batch = stream.next().unwrap().unwrap();
        assert_eq!(
            batch.row(0).unwrap(),
            vec![
                Value::Decimal(Decimal::parse("-123.45").unwrap()),
                Value::Date(pre_epoch),
                Value::Date(pre_epoch),
                Value::Timestamp(Timestamp::from_micros(0).unwrap()),
                Value::Timestamp(Timestamp::from_micros(-1_500_000).unwrap()),
                Value::Timestamp(Timestamp::from_micros(1_000_001).unwrap()),
                Value::Timestamp(Timestamp::from_micros(1_000_000).unwrap()),
            ]
        );
        assert_eq!(batch.row(1).unwrap(), vec![Value::Null; 7]);
        assert_eq!(
            batch.row(2).unwrap(),
            vec![
                Value::Decimal(Decimal::parse("99.00").unwrap()),
                Value::Date(d2),
                Value::Date(d2),
                Value::Timestamp(Timestamp::from_micros(65_000_000).unwrap()),
                Value::Timestamp(Timestamp::from_micros(1_250_000).unwrap()),
                Value::Timestamp(Timestamp::from_micros(-1).unwrap()),
                Value::Timestamp(Timestamp::from_micros(-1).unwrap()),
            ]
        );

        let bad_dir = tempfile::tempdir().unwrap();
        let bad_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "ts",
            ArrowDataType::Timestamp(TimeUnit::Microsecond, Some("America/New_York".into())),
            false,
        )]));
        write_parquet(
            &bad_dir.path().join("bad_tz.parquet"),
            bad_schema,
            vec![Arc::new(
                TimestampMicrosecondArray::from(vec![0_i64]).with_timezone("America/New_York"),
            )],
        );
        let error = ParquetCatalog::open(bad_dir.path()).unwrap_err();
        assert!(error.to_string().contains("non-UTC"), "{error}");

        let bad_scale_dir = tempfile::tempdir().unwrap();
        let bad_scale_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "d",
            ArrowDataType::Decimal128(30, 20),
            false,
        )]));
        write_parquet(
            &bad_scale_dir.path().join("bad_scale.parquet"),
            bad_scale_schema,
            vec![Arc::new(
                Decimal128Array::from(vec![1_i128])
                    .with_precision_and_scale(30, 20)
                    .unwrap(),
            )],
        );
        let error = ParquetCatalog::open(bad_scale_dir.path()).unwrap_err();
        assert!(error.to_string().contains("decimal scale"), "{error}");
    }

    #[test]
    fn supports_multi_file_directories_and_single_file_open() {
        let directory = tempfile::tempdir().unwrap();
        let events = directory.path().join("events");
        std::fs::create_dir(&events).unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int64, false),
            ArrowField::new("label", ArrowDataType::Utf8, true),
        ]));
        write_parquet(
            &events.join("part-1.parquet"),
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1_i64, 2])),
                Arc::new(StringArray::from(vec![Some("a"), Some("b")])),
            ],
        );
        write_parquet(
            &events.join("part-2.parquet"),
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![3_i64, 4])),
                Arc::new(StringArray::from(vec![None, Some("d")])),
            ],
        );
        let catalog = ParquetCatalog::open(directory.path()).unwrap();
        assert_eq!(catalog.table_names().unwrap(), vec!["events".to_string()]);
        let rows: Vec<Vec<Value>> = catalog
            .scan("events", &[0, 1])
            .unwrap()
            .flat_map(|batch| batch.unwrap().rows().collect::<Vec<_>>())
            .collect();
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[0][0], Value::Int64(1));
        assert_eq!(rows[3][0], Value::Int64(4));

        // Single-file open uses file stem.
        let single = ParquetCatalog::open_file(events.join("part-1.parquet")).unwrap();
        assert_eq!(single.table_names().unwrap(), vec!["part-1".to_string()]);

        // Duplicate stem between file and directory is rejected.
        write_parquet(
            &directory.path().join("events.parquet"),
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![99_i64])),
                Arc::new(StringArray::from(vec![Some("dup")])),
            ],
        );
        let error = ParquetCatalog::open(directory.path()).unwrap_err();
        assert!(
            error.to_string().contains("duplicate table name"),
            "{error}"
        );
    }

    #[test]
    fn prunes_row_groups_and_reports_table_statistics() {
        use parquet::file::properties::WriterProperties;
        use sqlson_types::{ScanComparison, ScanExpr, ScanOperand};

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("metrics.parquet");
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int64, false),
            ArrowField::new("tag", ArrowDataType::Utf8, true),
        ]));
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .build();
        let file = File::create(&path).unwrap();
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(props)).unwrap();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1_i64, 2, 10, 11, 20, 21])),
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    Some("b"),
                    None,
                    Some("m"),
                    Some("y"),
                    Some("z"),
                ])),
            ],
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let catalog = ParquetCatalog::open(directory.path()).unwrap();
        assert!(catalog.supports_scan_pushdown());
        let stats = catalog.table_statistics("metrics").unwrap().unwrap();
        assert_eq!(stats.row_count, 6);
        assert_eq!(stats.columns[0].min, Some(Value::Int64(1)));
        assert_eq!(stats.columns[0].max, Some(Value::Int64(21)));
        assert_eq!(stats.columns[1].null_count, 1);

        let predicate = ScanExpr::Compare {
            op: ScanComparison::GtEq,
            left: ScanOperand::Column(0),
            right: ScanOperand::Literal(Value::Int64(15)),
        };
        let request = ScanRequest {
            projection: vec![0, 1],
            predicate: Some(ScanPredicate::from_expr(predicate)),
            limit: Some(1),
            statistics: true,
        };
        let table = catalog.tables.get("metrics").unwrap();
        assert_eq!(table.matching_row_groups(&request).unwrap(), vec![(0, 2)]);

        let rows: Vec<Vec<Value>> = catalog
            .scan_with("metrics", &request)
            .unwrap()
            .flat_map(|batch| batch.unwrap().rows().collect::<Vec<_>>())
            .collect();
        assert_eq!(
            rows,
            vec![vec![Value::Int64(20), Value::Utf8("y".to_string())]]
        );

        let mut morsels = catalog.scan_morsels("metrics", &request).unwrap().unwrap();
        assert_eq!(morsels.morsel_count(), Some(1));
        let morsel = morsels.next_morsel().unwrap().unwrap();
        let morsel_rows: Vec<Vec<Value>> = morsel
            .stream
            .flat_map(|batch| batch.unwrap().rows().collect::<Vec<_>>())
            .collect();
        // scan_morsels ignores limit and returns all matching rows in the surviving row group.
        assert_eq!(morsel_rows.len(), 2);
        assert!(morsels.next_morsel().unwrap().is_none());
    }

    #[test]
    fn write_and_read_parquet_file_round_trips_all_types() {
        use sqlson_types::{Array, Batch, Date, Decimal, Field, Schema, Timestamp};

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("nested").join("all.parquet");
        let schema = Arc::new(Schema::new(vec![
            Field::new("b", DataType::Boolean, true),
            Field::new("i", DataType::Int64, true),
            Field::new("f", DataType::Float64, true),
            Field::new("d", DataType::Decimal, true),
            Field::new("dt", DataType::Date, true),
            Field::new("ts", DataType::Timestamp, true),
            Field::new("s", DataType::Utf8, true),
        ]));
        let batch = Batch::try_new(
            Arc::clone(&schema),
            vec![
                Array::Boolean(vec![Some(true), None]),
                Array::Int64(vec![Some(-42), None]),
                Array::Float64(vec![Some(3.5), None]),
                Array::Decimal(vec![Some(Decimal::parse("12.50").unwrap()), None]),
                Array::Date(vec![Some(Date::from_ymd(2024, 2, 29).unwrap()), None]),
                Array::Timestamp(vec![
                    Some(Timestamp::from_ymdhms_micros(2024, 2, 29, 12, 30, 45, 123456).unwrap()),
                    None,
                ]),
                Array::Utf8(vec![Some("hello".to_string()), None]),
            ],
        )
        .unwrap();
        let mut iter = std::iter::once(Ok(batch));
        let written = write_parquet_file(&path, &schema, &mut iter).unwrap();
        assert_eq!(written, 2);

        let (read_schema, rows) = read_parquet_file(&path).unwrap();
        assert_eq!(read_schema.len(), 7);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0], Value::Boolean(true));
        assert_eq!(rows[0][1], Value::Int64(-42));
        assert_eq!(rows[0][2], Value::Float64(3.5));
        assert_eq!(rows[0][3], Value::Decimal(Decimal::parse("12.50").unwrap()));
        assert_eq!(
            rows[0][4],
            Value::Date(Date::from_ymd(2024, 2, 29).unwrap())
        );
        assert_eq!(
            rows[0][5],
            Value::Timestamp(
                Timestamp::from_ymdhms_micros(2024, 2, 29, 12, 30, 45, 123456).unwrap()
            )
        );
        assert_eq!(rows[0][6], Value::Utf8("hello".to_string()));
        assert_eq!(rows[1], vec![Value::Null; 7]);
    }
}
