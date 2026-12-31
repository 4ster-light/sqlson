use super::*;
use sqlson_types::{
    Catalog, DataType, Decimal, ScanComparison, ScanExpr, ScanOperand, ScanPredicate, ScanRequest,
    Value,
};

fn write_fixture() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("sales.csv"),
        "region,amount,closed\nnorth,10.5,false\nsouth,7,true\nnorth,3.5,\n",
    )
    .unwrap();
    std::fs::write(dir.path().join("notes.txt"), "ignored").unwrap();
    dir
}

fn gzip_bytes(text: &str) -> Vec<u8> {
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write;

    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(text.as_bytes()).unwrap();
    encoder.finish().unwrap()
}

#[test]
fn discovers_tables_and_infers_types() {
    let dir = write_fixture();
    let catalog = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();
    assert_eq!(catalog.table_names().unwrap(), vec!["sales".to_string()]);

    let schema = catalog.table_schema("sales").unwrap();
    let types: Vec<DataType> = schema
        .fields()
        .iter()
        .map(|field| field.data_type)
        .collect();
    assert_eq!(
        types,
        vec![DataType::Utf8, DataType::Decimal, DataType::Boolean]
    );
}

#[test]
fn reports_exact_row_counts_as_table_statistics() {
    let dir = write_fixture();
    let catalog = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();
    let statistics = catalog.table_statistics("sales").unwrap().unwrap();
    assert_eq!(statistics.row_count, 3);
    assert_eq!(statistics.columns.len(), 3);
    assert!(catalog.table_statistics("missing").is_err());
}

#[test]
fn row_counts_ignore_blank_lines_and_quoted_newlines() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("notes.csv"),
        "name,note\n\"line\none\",x\n\n2,y\n",
    )
    .unwrap();
    let catalog = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();
    let statistics = catalog.table_statistics("notes").unwrap().unwrap();
    assert_eq!(statistics.row_count, 2);
}

#[test]
fn scans_only_projected_columns() {
    let dir = write_fixture();
    let catalog = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();
    let mut stream = catalog.scan("sales", &[0, 1]).unwrap();
    let batch = stream.next().unwrap().unwrap();
    assert_eq!(batch.num_rows(), 3);
    assert_eq!(batch.num_columns(), 2);
    assert_eq!(
        batch.column(0).unwrap().value(0),
        Some(Value::Utf8("north".to_string()))
    );
    assert_eq!(
        batch.column(1).unwrap().value(1),
        Some(Value::Decimal(Decimal::parse("7").unwrap()))
    );
    assert!(stream.next().is_none());
}

#[test]
fn overrides_types() {
    let dir = write_fixture();
    let mut options = CsvOptions::default();
    options.overrides.insert("sales", "closed", DataType::Utf8);
    let catalog = CsvCatalog::open(dir.path(), options).unwrap();
    let schema = catalog.table_schema("sales").unwrap();
    assert_eq!(
        schema.field(2).map(|field| field.data_type),
        Some(DataType::Utf8)
    );
}

#[test]
fn sample_limit_errors_when_later_rows_do_not_fit() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("t.csv"), "a\n1\nnot-an-int\n").unwrap();
    let options = CsvOptions::default().with_sample_rows(1);
    let catalog = CsvCatalog::open(dir.path(), options).unwrap();
    let mut stream = catalog.scan("t", &[0]).unwrap();
    let error = stream.next().unwrap().unwrap_err();
    let message = error.to_string();
    assert!(message.contains("column 'a'"), "{message}");
    assert!(message.contains("not an int64 value"), "{message}");
}

#[test]
fn statistics_count_rows_nulls_and_extremes() {
    let dir = write_fixture();
    let catalog = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();
    let stats = catalog.table_statistics("sales").unwrap().unwrap();
    assert_eq!(stats.row_count, 3);
    assert_eq!(stats.columns.len(), 3);
    assert_eq!(stats.columns[0].null_count, 0);
    assert_eq!(stats.columns[0].min, Some(Value::Utf8("north".to_string())));
    assert_eq!(stats.columns[0].max, Some(Value::Utf8("south".to_string())));
    assert_eq!(
        stats.columns[1].min,
        Some(Value::Decimal(Decimal::parse("3.5").unwrap()))
    );
    assert_eq!(
        stats.columns[1].max,
        Some(Value::Decimal(Decimal::parse("10.5").unwrap()))
    );
    assert_eq!(stats.columns[2].null_count, 1);
    assert_eq!(stats.columns[2].min, Some(Value::Boolean(false)));
    assert_eq!(stats.columns[2].max, Some(Value::Boolean(true)));

    // The cache returns an equivalent summary on later calls.
    let again = catalog.table_statistics("sales").unwrap().unwrap();
    assert_eq!(again, stats);
    assert!(catalog.table_statistics("nope").is_err());
}

#[test]
fn rejects_unknown_override_targets() {
    let dir = write_fixture();
    let mut options = CsvOptions::default();
    options.overrides.insert("nope", "x", DataType::Utf8);
    let error = CsvCatalog::open(dir.path(), options).unwrap_err();
    assert!(error.to_string().contains("unknown table"), "{error}");

    let mut options = CsvOptions::default();
    options.overrides.insert("sales", "nope", DataType::Utf8);
    let error = CsvCatalog::open(dir.path(), options).unwrap_err();
    assert!(error.to_string().contains("unknown column"), "{error}");
}

#[test]
fn reads_gzip_compressed_csv_files() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("sales.csv.gz"),
        gzip_bytes("region,amount\nnorth,10.5\nsouth,7\n"),
    )
    .unwrap();
    let catalog = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();
    assert_eq!(catalog.table_names().unwrap(), vec!["sales".to_string()]);
    let schema = catalog.table_schema("sales").unwrap();
    let types: Vec<DataType> = schema
        .fields()
        .iter()
        .map(|field| field.data_type)
        .collect();
    assert_eq!(types, vec![DataType::Utf8, DataType::Decimal]);

    let mut stream = catalog.scan("sales", &[1]).unwrap();
    let batch = stream.next().unwrap().unwrap();
    assert_eq!(batch.num_rows(), 2);
    assert_eq!(
        batch.column(0).unwrap().value(0),
        Some(Value::Decimal(Decimal::parse("10.5").unwrap()))
    );
    assert_eq!(
        batch.column(0).unwrap().value(1),
        Some(Value::Decimal(Decimal::parse("7").unwrap()))
    );
    assert!(stream.next().is_none());
}

#[test]
fn rejects_malformed_gzip_files() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("broken.csv.gz"), b"not a gzip stream").unwrap();
    let error = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap_err();
    let message = error.to_string();
    assert!(message.contains("broken.csv.gz"), "{message}");
}

#[test]
fn multi_file_directory_is_one_table_in_lexicographic_order() {
    let dir = tempfile::tempdir().unwrap();
    let events = dir.path().join("events");
    std::fs::create_dir(&events).unwrap();
    std::fs::write(events.join("part-b.csv"), "id,value\n2,2.5\n").unwrap();
    std::fs::write(events.join("part-a.csv.gz"), gzip_bytes("id,value\n1,10\n")).unwrap();
    std::fs::write(events.join("readme.txt"), "ignored").unwrap();
    let ignored = dir.path().join("docs");
    std::fs::create_dir(&ignored).unwrap();
    std::fs::write(ignored.join("readme.md"), "ignored").unwrap();

    let catalog = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();
    assert_eq!(catalog.table_names().unwrap(), vec!["events".to_string()]);
    let schema = catalog.table_schema("events").unwrap();
    assert_eq!(
        schema.field(1).map(|field| field.data_type),
        Some(DataType::Decimal)
    );

    let mut stream = catalog.scan("events", &[0, 1]).unwrap();
    let batch = stream.next().unwrap().unwrap();
    assert_eq!(batch.num_rows(), 2);
    assert_eq!(batch.column(0).unwrap().value(0), Some(Value::Int64(1)));
    assert_eq!(batch.column(0).unwrap().value(1), Some(Value::Int64(2)));
    assert_eq!(
        batch.column(1).unwrap().value(0),
        Some(Value::Decimal(Decimal::parse("10").unwrap()))
    );
    assert_eq!(
        batch.column(1).unwrap().value(1),
        Some(Value::Decimal(Decimal::parse("2.5").unwrap()))
    );
    assert!(stream.next().is_none());
}

#[test]
fn rejects_mismatched_multi_file_headers() {
    let dir = tempfile::tempdir().unwrap();
    let events = dir.path().join("events");
    std::fs::create_dir(&events).unwrap();
    std::fs::write(events.join("part-a.csv"), "id,value\n1,2\n").unwrap();
    std::fs::write(events.join("part-b.csv"), "id,other\n3,4\n").unwrap();
    let error = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap_err();
    let message = error.to_string();
    assert!(message.contains("header does not match"), "{message}");
    assert!(message.contains("part-b.csv"), "{message}");
}

#[test]
fn rejects_duplicate_table_names_across_files_and_directories() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("sales.csv"), "id\n1\n").unwrap();
    std::fs::write(dir.path().join("sales.csv.gz"), gzip_bytes("id\n2\n")).unwrap();
    let error = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap_err();
    assert!(
        error.to_string().contains("duplicate table name 'sales'"),
        "{error}"
    );

    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("events.csv"), "id\n1\n").unwrap();
    let events = dir.path().join("events");
    std::fs::create_dir(&events).unwrap();
    std::fs::write(events.join("part-a.csv"), "id\n2\n").unwrap();
    let error = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap_err();
    assert!(
        error.to_string().contains("duplicate table name 'events'"),
        "{error}"
    );
}

#[test]
fn custom_null_markers_are_skipped_in_inference_and_scanned_as_null() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("t.csv"),
        "id,value,label\n1,NULL,\"NULL\"\n2,7,ok\n",
    )
    .unwrap();
    let options = CsvOptions::default().with_null_marker("NULL");
    let catalog = CsvCatalog::open(dir.path(), options).unwrap();
    let schema = catalog.table_schema("t").unwrap();
    assert_eq!(
        schema.field(1).map(|field| field.data_type),
        Some(DataType::Int64)
    );
    assert_eq!(
        schema.field(2).map(|field| field.data_type),
        Some(DataType::Utf8)
    );

    let mut stream = catalog.scan("t", &[1, 2]).unwrap();
    let batch = stream.next().unwrap().unwrap();
    assert_eq!(batch.column(0).unwrap().value(0), Some(Value::Null));
    assert_eq!(batch.column(0).unwrap().value(1), Some(Value::Int64(7)));
    assert_eq!(batch.column(1).unwrap().value(0), Some(Value::Null));
    assert_eq!(
        batch.column(1).unwrap().value(1),
        Some(Value::Utf8("ok".to_string()))
    );
}

#[test]
fn replacing_null_markers_can_keep_empty_strings() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("t.csv"), "id,label\n1,\n2,NA\n").unwrap();
    let options = CsvOptions::default().with_null_markers(["NA"]);
    let catalog = CsvCatalog::open(dir.path(), options).unwrap();
    let mut stream = catalog.scan("t", &[1]).unwrap();
    let batch = stream.next().unwrap().unwrap();
    assert_eq!(
        batch.column(0).unwrap().value(0),
        Some(Value::Utf8(String::new()))
    );
    assert_eq!(batch.column(0).unwrap().value(1), Some(Value::Null));
}

#[test]
fn headerless_files_use_positional_column_names() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("t.csv"), "1,north\n2,south\n").unwrap();
    let options = CsvOptions::default().with_header(false);
    let catalog = CsvCatalog::open(dir.path(), options).unwrap();
    let schema = catalog.table_schema("t").unwrap();
    let names: Vec<&str> = schema
        .fields()
        .iter()
        .map(|field| field.name.as_str())
        .collect();
    assert_eq!(names, vec!["column1", "column2"]);
    assert_eq!(
        schema.field(0).map(|field| field.data_type),
        Some(DataType::Int64)
    );
    assert_eq!(
        schema.field(1).map(|field| field.data_type),
        Some(DataType::Utf8)
    );

    let mut stream = catalog.scan("t", &[0, 1]).unwrap();
    let batch = stream.next().unwrap().unwrap();
    assert_eq!(batch.num_rows(), 2);
    assert_eq!(batch.column(0).unwrap().value(0), Some(Value::Int64(1)));
    assert_eq!(
        batch.column(1).unwrap().value(1),
        Some(Value::Utf8("south".to_string()))
    );
}

#[test]
fn headerless_errors_report_empty_files_and_width_mismatches() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("t.csv"), "").unwrap();
    let options = CsvOptions::default().with_header(false);
    let error = CsvCatalog::open(dir.path(), options.clone()).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("headerless CSV requires at least one record"),
        "{error}"
    );

    std::fs::write(dir.path().join("t.csv"), "1,2\n3\n").unwrap();
    let error = CsvCatalog::open(dir.path(), options.clone()).unwrap_err();
    let message = error.to_string();
    assert!(
        message.contains("expected 2 fields from first record, found 1"),
        "{message}"
    );

    std::fs::write(dir.path().join("t.csv"), "1,2\n3,4\n5\n").unwrap();
    let options = options.with_sample_rows(1);
    let catalog = CsvCatalog::open(dir.path(), options).unwrap();
    let mut stream = catalog.scan("t", &[0]).unwrap();
    let error = stream.next().unwrap().unwrap_err();
    let message = error.to_string();
    assert!(message.contains("t.csv:3:2:"), "{message}");
    assert!(
        message.contains("expected 2 fields from first record, found 1"),
        "{message}"
    );
}

#[test]
fn headerless_multi_file_tables_concatenate_parts() {
    let dir = tempfile::tempdir().unwrap();
    let events = dir.path().join("events");
    std::fs::create_dir(&events).unwrap();
    std::fs::write(events.join("part-a.csv"), "1,north\n").unwrap();
    std::fs::write(events.join("part-b.csv"), "2,south\n").unwrap();
    let options = CsvOptions::default().with_header(false);
    let catalog = CsvCatalog::open(dir.path(), options).unwrap();
    let mut stream = catalog.scan("events", &[0, 1]).unwrap();
    let batch = stream.next().unwrap().unwrap();
    assert_eq!(batch.num_rows(), 2);
    assert_eq!(batch.column(0).unwrap().value(0), Some(Value::Int64(1)));
    assert_eq!(batch.column(0).unwrap().value(1), Some(Value::Int64(2)));
}

#[test]
fn headerless_columns_support_type_overrides() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("t.csv"), "1,north\n2,south\n").unwrap();
    let mut options = CsvOptions::default().with_header(false);
    options.overrides.insert("t", "column1", DataType::Float64);
    let catalog = CsvCatalog::open(dir.path(), options).unwrap();
    let mut stream = catalog.scan("t", &[0]).unwrap();
    let batch = stream.next().unwrap().unwrap();
    assert_eq!(batch.column(0).unwrap().value(0), Some(Value::Float64(1.0)));
}

fn collect_values(stream: &mut dyn BatchStream) -> Vec<Vec<Value>> {
    let mut values = Vec::new();
    for batch in &mut *stream {
        let batch = batch.unwrap();
        values.extend(batch.rows());
    }
    values
}

#[test]
fn scan_with_applies_projection_aware_predicates_and_limit() {
    let dir = write_fixture();
    let catalog = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();
    assert!(catalog.supports_scan_pushdown());

    let predicate = ScanExpr::Compare {
        op: ScanComparison::Gt,
        left: ScanOperand::Column(0),
        right: ScanOperand::Literal(Value::Float64(5.0)),
    };
    let request = ScanRequest {
        projection: vec![1],
        predicate: Some(ScanPredicate::from_expr(predicate)),
        limit: None,
        statistics: false,
    };
    let mut stream = catalog.scan_with("sales", &request).unwrap();
    assert_eq!(
        collect_values(stream.as_mut()),
        vec![
            vec![Value::Decimal(Decimal::parse("10.5").unwrap())],
            vec![Value::Decimal(Decimal::parse("7").unwrap())],
        ]
    );

    let predicate = ScanExpr::Compare {
        op: ScanComparison::Gt,
        left: ScanOperand::Column(1),
        right: ScanOperand::Literal(Value::Float64(5.0)),
    };
    let request = ScanRequest {
        projection: vec![0, 1],
        predicate: Some(ScanPredicate::from_expr(predicate)),
        limit: Some(1),
        statistics: false,
    };
    let mut stream = catalog.scan_with("sales", &request).unwrap();
    assert_eq!(
        collect_values(stream.as_mut()),
        vec![vec![
            Value::Utf8("north".to_string()),
            Value::Decimal(Decimal::parse("10.5").unwrap()),
        ]]
    );
}

#[test]
fn scan_with_handles_is_null_and_ignores_opaque_predicates() {
    let dir = write_fixture();
    let catalog = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();

    let predicate = ScanExpr::IsNull {
        operand: ScanOperand::Column(1),
        negated: false,
    };
    let request = ScanRequest {
        projection: vec![0, 2],
        predicate: Some(ScanPredicate::from_expr(predicate)),
        ..ScanRequest::default()
    };
    let mut stream = catalog.scan_with("sales", &request).unwrap();
    assert_eq!(
        collect_values(stream.as_mut()),
        vec![vec![Value::Utf8("north".to_string()), Value::Null]]
    );

    let request = ScanRequest {
        projection: vec![0],
        predicate: Some(ScanPredicate::new(7u8)),
        ..ScanRequest::default()
    };
    let mut stream = catalog.scan_with("sales", &request).unwrap();
    assert_eq!(collect_values(stream.as_mut()).len(), 3);
}

#[test]
fn statistics_describe_columns_and_prune_impossible_scans() {
    let dir = write_fixture();
    let catalog = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();
    let statistics = catalog.table_statistics("sales").unwrap().unwrap();
    assert_eq!(statistics.row_count, 3);
    assert_eq!(statistics.columns.len(), 3);
    assert_eq!(statistics.columns[0].null_count, 0);
    assert_eq!(
        statistics.columns[1].min,
        Some(Value::Decimal(Decimal::parse("3.5").unwrap()))
    );
    assert_eq!(
        statistics.columns[1].max,
        Some(Value::Decimal(Decimal::parse("10.5").unwrap()))
    );
    assert_eq!(statistics.columns[2].null_count, 1);
    assert_eq!(statistics.columns[2].min, Some(Value::Boolean(false)));
    assert_eq!(statistics.columns[2].max, Some(Value::Boolean(true)));

    let predicate = ScanExpr::Compare {
        op: ScanComparison::Gt,
        left: ScanOperand::Column(0),
        right: ScanOperand::Literal(Value::Float64(100.0)),
    };
    let request = ScanRequest {
        projection: vec![1],
        predicate: Some(ScanPredicate::from_expr(predicate)),
        limit: None,
        statistics: true,
    };
    let mut stream = catalog.scan_with("sales", &request).unwrap();
    assert!(collect_values(stream.as_mut()).is_empty());
}

#[test]
fn pushdown_and_statistics_span_multi_part_gzip_and_null_markers() {
    let dir = tempfile::tempdir().unwrap();
    let events = dir.path().join("events");
    std::fs::create_dir(&events).unwrap();
    std::fs::write(
        events.join("part-a.csv.gz"),
        gzip_bytes("id,amount,label\n1,10.5,NULL\n2,3.0,ok\n"),
    )
    .unwrap();
    std::fs::write(
        events.join("part-b.csv"),
        "id,amount,label\n3,7.5,NA\n4,,ok\n",
    )
    .unwrap();
    let options = CsvOptions::default()
        .with_null_marker("NULL")
        .with_null_marker("NA");
    let catalog = CsvCatalog::open(dir.path(), options).unwrap();

    let statistics = catalog.table_statistics("events").unwrap().unwrap();
    assert_eq!(statistics.row_count, 4);
    assert_eq!(statistics.columns.len(), 3);
    assert_eq!(statistics.columns[0].min, Some(Value::Int64(1)));
    assert_eq!(statistics.columns[0].max, Some(Value::Int64(4)));
    assert_eq!(statistics.columns[1].null_count, 1);
    assert_eq!(
        statistics.columns[1].min,
        Some(Value::Decimal(Decimal::parse("3.0").unwrap()))
    );
    assert_eq!(
        statistics.columns[1].max,
        Some(Value::Decimal(Decimal::parse("10.5").unwrap()))
    );
    assert_eq!(statistics.columns[2].null_count, 2);
    assert_eq!(
        statistics.columns[2].min,
        Some(Value::Utf8("ok".to_string()))
    );
    assert_eq!(
        statistics.columns[2].max,
        Some(Value::Utf8("ok".to_string()))
    );

    let predicate = ScanExpr::Compare {
        op: ScanComparison::GtEq,
        left: ScanOperand::Column(1),
        right: ScanOperand::Literal(Value::Decimal(Decimal::parse("7.5").unwrap())),
    };
    let request = ScanRequest {
        projection: vec![0, 1],
        predicate: Some(ScanPredicate::from_expr(predicate)),
        ..ScanRequest::default()
    };
    let mut stream = catalog.scan_with("events", &request).unwrap();
    assert_eq!(
        collect_values(stream.as_mut()),
        vec![
            vec![
                Value::Int64(1),
                Value::Decimal(Decimal::parse("10.5").unwrap())
            ],
            vec![
                Value::Int64(3),
                Value::Decimal(Decimal::parse("7.5").unwrap())
            ],
        ]
    );

    let predicate = ScanExpr::Compare {
        op: ScanComparison::GtEq,
        left: ScanOperand::Column(0),
        right: ScanOperand::Literal(Value::Int64(1)),
    };
    let request = ScanRequest {
        projection: vec![0],
        predicate: Some(ScanPredicate::from_expr(predicate)),
        limit: Some(3),
        statistics: false,
    };
    let mut stream = catalog.scan_with("events", &request).unwrap();
    assert_eq!(
        collect_values(stream.as_mut()),
        vec![
            vec![Value::Int64(1)],
            vec![Value::Int64(2)],
            vec![Value::Int64(3)],
        ]
    );

    let predicate = ScanExpr::Compare {
        op: ScanComparison::Gt,
        left: ScanOperand::Column(0),
        right: ScanOperand::Literal(Value::Decimal(Decimal::parse("100").unwrap())),
    };
    let request = ScanRequest {
        projection: vec![1],
        predicate: Some(ScanPredicate::from_expr(predicate)),
        limit: None,
        statistics: true,
    };
    let mut stream = catalog.scan_with("events", &request).unwrap();
    assert!(collect_values(stream.as_mut()).is_empty());
}

#[test]
fn pushdown_and_statistics_work_for_headerless_buffered_parts() {
    let dir = tempfile::tempdir().unwrap();
    let events = dir.path().join("events");
    std::fs::create_dir(&events).unwrap();
    std::fs::write(events.join("part-a.csv"), "1,NA\n2,10.5\n").unwrap();
    std::fs::write(events.join("part-b.csv.gz"), gzip_bytes("3,5\n4,NA\n")).unwrap();
    let options = CsvOptions::default()
        .with_header(false)
        .with_null_marker("NA")
        .with_read_mode(ReadMode::Buffered);
    let catalog = CsvCatalog::open(dir.path(), options).unwrap();

    let statistics = catalog.table_statistics("events").unwrap().unwrap();
    assert_eq!(statistics.row_count, 4);
    assert_eq!(statistics.columns.len(), 2);
    assert_eq!(statistics.columns[0].min, Some(Value::Int64(1)));
    assert_eq!(statistics.columns[0].max, Some(Value::Int64(4)));
    assert_eq!(statistics.columns[1].null_count, 2);
    assert_eq!(
        statistics.columns[1].min,
        Some(Value::Decimal(Decimal::parse("5").unwrap()))
    );
    assert_eq!(
        statistics.columns[1].max,
        Some(Value::Decimal(Decimal::parse("10.5").unwrap()))
    );

    let predicate = ScanExpr::Compare {
        op: ScanComparison::GtEq,
        left: ScanOperand::Column(1),
        right: ScanOperand::Literal(Value::Decimal(Decimal::parse("5").unwrap())),
    };
    let request = ScanRequest {
        projection: vec![0, 1],
        predicate: Some(ScanPredicate::from_expr(predicate)),
        limit: Some(1),
        statistics: false,
    };
    let mut stream = catalog.scan_with("events", &request).unwrap();
    assert_eq!(
        collect_values(stream.as_mut()),
        vec![vec![
            Value::Int64(2),
            Value::Decimal(Decimal::parse("10.5").unwrap()),
        ]]
    );

    let predicate = ScanExpr::Compare {
        op: ScanComparison::Gt,
        left: ScanOperand::Column(0),
        right: ScanOperand::Literal(Value::Int64(10)),
    };
    let request = ScanRequest {
        projection: vec![0],
        predicate: Some(ScanPredicate::from_expr(predicate)),
        limit: None,
        statistics: true,
    };
    let mut stream = catalog.scan_with("events", &request).unwrap();
    assert!(collect_values(stream.as_mut()).is_empty());
}

#[test]
fn open_file_supports_csv_and_gzip_and_rejects_writes() {
    let dir = tempfile::tempdir().unwrap();
    let csv_path = dir.path().join("items.csv");
    std::fs::write(&csv_path, "id,name\n1,a\n2,b\n").unwrap();
    let catalog = CsvCatalog::open_file(&csv_path, CsvOptions::default()).unwrap();
    assert_eq!(catalog.table_names().unwrap(), vec!["items".to_string()]);
    let err = catalog.drop_table("items", false).unwrap_err();
    assert!(err.to_string().contains("read-only"), "{err}");

    let gz_path = dir.path().join("archive.csv.gz");
    std::fs::write(&gz_path, gzip_bytes("k,v\nx,10\n")).unwrap();
    let gz_catalog = CsvCatalog::open_file(&gz_path, CsvOptions::default()).unwrap();
    assert_eq!(
        gz_catalog.table_names().unwrap(),
        vec!["archive".to_string()]
    );

    let txt_path = dir.path().join("notes.txt");
    std::fs::write(&txt_path, "not csv").unwrap();
    assert!(CsvCatalog::open_file(&txt_path, CsvOptions::default()).is_err());
}

#[test]
fn external_drop_tombstone_and_copy_onto_persist() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();
    assert!(catalog.base_table_names().is_empty());
    catalog.drop_external_table("ext").unwrap();
    assert!(catalog.is_dropped("ext").unwrap());

    let reopened = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();
    assert!(reopened.is_dropped("ext").unwrap());

    let extra_csv = dir.path().join("extra.csv");
    std::fs::write(&extra_csv, "id,name\n3,c\n").unwrap();
    let schema = Schema::new(vec![
        Field::qualified("ext", "id", DataType::Int64, true),
        Field::qualified("ext", "name", DataType::Utf8, true),
    ]);
    let base_rows = vec![vec![Value::Int64(1), Value::Utf8("a".to_string())]];
    let loaded = reopened
        .copy_from_csv_onto("ext", &schema, base_rows, None, &extra_csv, b',', true)
        .unwrap();
    assert_eq!(loaded, 1);
    assert!(!reopened.is_dropped("ext").unwrap());
    assert!(reopened.has_table("ext").unwrap());
}

#[test]
fn read_only_catalog_rejects_writes_and_preserves_wal_tail() {
    let dir = tempfile::tempdir().unwrap();
    let writer = CsvCatalog::open(dir.path(), CsvOptions::default()).unwrap();
    let schema = Schema::new(vec![Field::qualified("t", "id", DataType::Int64, true)]);
    writer
        .create_table("t", &schema, vec![vec![Value::Int64(1)]], false)
        .unwrap();
    drop(writer);

    let wal_path = dir.path().join(".sqlson").join("wal.log");
    let mut wal_bytes = std::fs::read(&wal_path).unwrap();
    wal_bytes.extend_from_slice(b"partial-tail");
    std::fs::write(&wal_path, &wal_bytes).unwrap();
    let expected_len = wal_bytes.len();

    let ro = CsvCatalog::open_read_only(dir.path(), CsvOptions::default()).unwrap();
    assert!(ro.is_read_only());
    assert_eq!(std::fs::read(&wal_path).unwrap().len(), expected_len);
    assert_eq!(ro.table_names().unwrap(), vec!["t".to_string()]);
    assert!(ro.insert_rows("t", vec![vec![Value::Int64(2)]]).is_err());
    assert!(ro.drop_table("t", false).is_err());
}

#[test]
fn lineage_columns_track_file_and_record_line_across_parts_and_gzip() {
    let dir = tempfile::tempdir().unwrap();
    let events = dir.path().join("events");
    std::fs::create_dir(&events).unwrap();
    let part_a = events.join("01.csv");
    let part_b = events.join("02.csv.gz");
    std::fs::write(&part_a, "id,note\n1,\"line one\nline two\"\n\n2,ok\n").unwrap();
    {
        use flate2::Compression;
        use flate2::write::GzEncoder;
        use std::io::Write;
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(b"id,note\n3,gz\n").unwrap();
        std::fs::write(&part_b, encoder.finish().unwrap()).unwrap();
    }

    let options = CsvOptions::default().with_lineage_columns(true);
    let catalog = CsvCatalog::open(dir.path(), options).unwrap();
    let schema = catalog.table_schema("events").unwrap();
    assert_eq!(
        schema
            .fields()
            .iter()
            .map(|f| f.name.as_str())
            .collect::<Vec<_>>(),
        vec!["id", "note", "_file", "_line"]
    );

    let mut stream = catalog.scan("events", &[0, 2, 3]).unwrap();
    let batch = stream.next().unwrap().unwrap();
    let rows: Vec<Vec<Value>> = batch.rows().collect();
    assert_eq!(
        rows,
        vec![
            vec![
                Value::Int64(1),
                Value::Utf8(part_a.to_string_lossy().into_owned()),
                Value::Int64(2),
            ],
            vec![
                Value::Int64(2),
                Value::Utf8(part_a.to_string_lossy().into_owned()),
                Value::Int64(5),
            ],
            vec![
                Value::Int64(3),
                Value::Utf8(part_b.to_string_lossy().into_owned()),
                Value::Int64(2),
            ],
        ]
    );

    let stats = catalog.table_statistics("events").unwrap().unwrap();
    assert_eq!(stats.row_count, 3);
    assert_eq!(stats.columns[3].min, Some(Value::Int64(2)));
    assert_eq!(stats.columns[3].max, Some(Value::Int64(5)));
}

#[test]
fn lineage_rejects_conflicting_user_column_names() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("bad.csv"), "_file,val\na,1\n").unwrap();
    let error =
        CsvCatalog::open(dir.path(), CsvOptions::default().with_lineage_columns(true)).unwrap_err();
    assert!(error.to_string().contains("_file"), "{error}");
}

#[test]
fn csv_diagnostics_include_file_line_and_column() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bad.csv");
    std::fs::write(&path, "id,amount,note\n1,10,ok\n2,oops,bad\n").unwrap();
    let options = CsvOptions::default().with_sample_rows(1);
    let catalog = CsvCatalog::open(dir.path(), options).unwrap();
    let mut stream = catalog.scan("bad", &[0, 1, 2]).unwrap();
    let error = stream.next().unwrap().unwrap_err();
    let message = error.to_string();
    assert!(message.contains("bad.csv:3:2:"), "{message}");
    assert!(message.contains("column 'amount'"), "{message}");

    let dup_dir = tempfile::tempdir().unwrap();
    let dup_path = dup_dir.path().join("dup.csv");
    std::fs::write(&dup_path, "a,b,a\n1,2,3\n").unwrap();
    let error = CsvCatalog::open(dup_dir.path(), CsvOptions::default()).unwrap_err();
    assert!(error.to_string().contains("dup.csv:1:3:"), "{error}");
}
