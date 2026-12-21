//! End-to-end coverage for gzip CSV, multi-file tables, null markers and
//! headerless mode through the public facade.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::Path;

use sqlson::{CsvOptions, Decimal, Engine, ReadMode, Value};

fn gzip_bytes(text: &str) -> Vec<u8> {
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write;

    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(text.as_bytes()).unwrap();
    encoder.finish().unwrap()
}

fn write_csv_gz(path: &Path, text: &str) {
    std::fs::write(path, gzip_bytes(text)).unwrap();
}

#[test]
fn gzip_and_multi_file_tables_join_end_to_end() {
    let directory = tempfile::tempdir().unwrap();
    write_csv_gz(
        &directory.path().join("sales.csv.gz"),
        "sale_id,region,amount\n1,north,10.5\n2,south,7\n3,north,3.5\n",
    );
    let regions = directory.path().join("regions");
    std::fs::create_dir(&regions).unwrap();
    std::fs::write(regions.join("part-1.csv"), "code,name\nnorth,North\n").unwrap();
    write_csv_gz(&regions.join("part-2.csv.gz"), "code,name\nsouth,South\n");

    let engine = Engine::open(directory.path()).unwrap();
    assert_eq!(
        engine.table_names().unwrap(),
        vec!["regions".to_string(), "sales".to_string()]
    );

    let result = engine
        .query(
            "SELECT r.name, count(*) AS n, sum(s.amount) AS total \
             FROM sales s JOIN regions r ON s.region = r.code \
             GROUP BY r.name ORDER BY r.name",
        )
        .unwrap();
    let rows: Vec<Vec<Value>> = result.rows().collect();
    assert_eq!(
        rows,
        vec![
            vec![
                Value::Utf8("North".to_string()),
                Value::Int64(2),
                Value::Decimal(Decimal::parse("14").unwrap()),
            ],
            vec![
                Value::Utf8("South".to_string()),
                Value::Int64(1),
                Value::Decimal(Decimal::parse("7").unwrap()),
            ],
        ]
    );
}

#[test]
fn buffered_read_mode_combines_with_multi_file_gzip_and_decimals() {
    let directory = tempfile::tempdir().unwrap();
    let events = directory.path().join("events");
    std::fs::create_dir(&events).unwrap();
    std::fs::write(events.join("part-a.csv"), "id,amount\n1,1.5\n").unwrap();
    write_csv_gz(&events.join("part-b.csv.gz"), "id,amount\n2,2\n");

    let mapped = Engine::open(directory.path()).unwrap();
    let buffered = Engine::open_with(
        directory.path(),
        CsvOptions::default().with_read_mode(ReadMode::Buffered),
    )
    .unwrap();

    let schema = buffered.table_schema("events").unwrap();
    assert_eq!(
        schema.field(1).map(|field| field.data_type),
        Some(sqlson::DataType::Decimal)
    );

    let sql = "SELECT id, amount FROM events ORDER BY id";
    let mapped_rows: Vec<Vec<Value>> = mapped.query(sql).unwrap().rows().collect();
    let buffered_rows: Vec<Vec<Value>> = buffered.query(sql).unwrap().rows().collect();
    assert_eq!(buffered_rows, mapped_rows);
    assert_eq!(
        buffered_rows,
        vec![
            vec![
                Value::Int64(1),
                Value::Decimal(Decimal::parse("1.5").unwrap()),
            ],
            vec![
                Value::Int64(2),
                Value::Decimal(Decimal::parse("2").unwrap()),
            ],
        ]
    );

    let total: Vec<Vec<Value>> = buffered
        .query("SELECT sum(amount) AS total FROM events")
        .unwrap()
        .rows()
        .collect();
    assert_eq!(
        total,
        vec![vec![Value::Decimal(Decimal::parse("3.5").unwrap())]]
    );
}

#[test]
fn headerless_and_null_markers_work_through_open_with() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(
        directory.path().join("events.csv"),
        "1,north,10\n2,NULL,\n3,south,4\n",
    )
    .unwrap();
    let options = CsvOptions::default()
        .with_header(false)
        .with_null_marker("NULL");
    let engine = Engine::open_with(directory.path(), options).unwrap();

    let schema = engine.table_schema("events").unwrap();
    let names: Vec<&str> = schema
        .fields()
        .iter()
        .map(|field| field.name.as_str())
        .collect();
    assert_eq!(names, vec!["column1", "column2", "column3"]);

    let result = engine
        .query("SELECT count(column2) AS regions, sum(column3) AS total FROM events")
        .unwrap();
    let rows: Vec<Vec<Value>> = result.rows().collect();
    assert_eq!(rows, vec![vec![Value::Int64(2), Value::Int64(14)]]);
}

#[test]
fn malformed_gzip_and_header_mismatch_fail_at_open() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("broken.csv.gz"), b"not gzip").unwrap();
    let error = Engine::open(directory.path()).unwrap_err();
    assert!(error.to_string().contains("broken.csv.gz"), "{error}");

    let directory = tempfile::tempdir().unwrap();
    let events = directory.path().join("events");
    std::fs::create_dir(&events).unwrap();
    std::fs::write(events.join("part-1.csv"), "id,value\n1,2\n").unwrap();
    std::fs::write(events.join("part-2.csv"), "id,amount\n3,4\n").unwrap();
    let error = Engine::open(directory.path()).unwrap_err();
    assert!(
        error.to_string().contains("header does not match"),
        "{error}"
    );
}
