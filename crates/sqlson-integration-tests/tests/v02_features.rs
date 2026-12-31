//! Cross-crate integration tests for Milestone 0.11 (`v0.2.0`) features:
//! read-only mode, execution budgets, CSV lineage columns, and `file:line:column`
//! diagnostics with parallel-vs-serial parity.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::fs;
use std::io::Write;
use std::time::Duration;

use flate2::Compression;
use flate2::write::GzEncoder;
use sqlson::{CopyPolicy, CsvOptions, Engine, Error, Value};

#[test]
fn lineage_matches_between_serial_and_parallel_scans_across_parts_and_gzip() {
    let dir = tempfile::tempdir().unwrap();
    let events = dir.path().join("events");
    fs::create_dir(&events).unwrap();

    let mut plain = String::from("id,note\n");
    for i in 1..=9_000i64 {
        if i % 1000 == 0 {
            plain.push_str(&format!("{i},\"multi\nline\"\n"));
        } else {
            plain.push_str(&format!("{i},row-{i}\n"));
        }
    }
    let part_a = events.join("01.csv");
    let part_b = events.join("02.csv.gz");
    fs::write(&part_a, plain).unwrap();

    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder
        .write_all(b"id,note\n9001,gz-one\n9002,gz-two\n")
        .unwrap();
    fs::write(&part_b, encoder.finish().unwrap()).unwrap();

    let options = CsvOptions::default().with_lineage_columns(true);
    let serial_engine = Engine::open_read_only_with(dir.path(), options.clone())
        .unwrap()
        .with_workers(1);
    let parallel_engine = Engine::open_read_only_with(dir.path(), options)
        .unwrap()
        .with_workers(4);

    let sql = "SELECT id, _file, _line FROM events WHERE _line >= 2 ORDER BY id";
    let serial_rows: Vec<Vec<Value>> = serial_engine.query(sql).unwrap().rows().collect();
    let parallel_rows: Vec<Vec<Value>> = parallel_engine.query(sql).unwrap().rows().collect();
    assert_eq!(serial_rows.len(), 9_002);
    assert_eq!(serial_rows, parallel_rows);

    assert_eq!(
        serial_rows[0],
        vec![
            Value::Int64(1),
            Value::Utf8(part_a.to_string_lossy().into_owned()),
            Value::Int64(2),
        ]
    );
    // id=1000 is a multi-line record starting on line 1001, so id=1001 starts on line 1003.
    assert_eq!(serial_rows[1000][2], Value::Int64(1003));
    assert_eq!(
        serial_rows[9000],
        vec![
            Value::Int64(9001),
            Value::Utf8(part_b.to_string_lossy().into_owned()),
            Value::Int64(2),
        ]
    );
}

#[test]
fn read_only_and_copy_policy_prevent_mutations() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("items.csv"), "id,name\n1,a\n2,b\n").unwrap();
    let export = dir.path().join("export.csv");

    let engine = Engine::open_read_only(dir.path())
        .unwrap()
        .with_copy_policy(CopyPolicy::Disabled);
    assert!(engine.is_read_only());

    for sql in [
        "CREATE TABLE t (id int64)",
        "CREATE TABLE t AS SELECT * FROM items",
        "INSERT INTO items VALUES (3, 'c')",
        "DROP TABLE items",
    ] {
        let error = engine.execute(sql).unwrap_err();
        assert!(matches!(error, Error::Unsupported(_)), "{sql}: {error:?}");
    }

    let copy_err = engine
        .execute(&format!("COPY items TO '{}'", export.display()))
        .unwrap_err();
    assert!(matches!(copy_err, Error::Unsupported(_)));
    assert!(!export.exists());
    assert!(!dir.path().join(".sqlson").exists());
}

#[test]
fn execution_budgets_match_across_serial_and_parallel_workers() {
    let dir = tempfile::tempdir().unwrap();
    let mut csv = String::from("id,label\n");
    for i in 1..=200i64 {
        csv.push_str(&format!("{i},label-{i:04}-payload\n"));
    }
    fs::write(dir.path().join("items.csv"), csv).unwrap();

    for workers in [1usize, 4] {
        let row_engine = Engine::open_read_only(dir.path())
            .unwrap()
            .with_max_output_rows(10)
            .with_workers(workers);
        assert!(matches!(
            row_engine.query("SELECT * FROM items").unwrap_err(),
            Error::ResourceLimit(_)
        ));
        // SQL LIMIT within cap succeeds.
        assert_eq!(
            row_engine
                .query("SELECT * FROM items LIMIT 10")
                .unwrap()
                .num_rows(),
            10
        );

        let mem_engine = Engine::open_read_only(dir.path())
            .unwrap()
            .with_max_memory_bytes(512)
            .with_timeout(Duration::from_secs(5))
            .with_workers(workers);
        assert!(matches!(
            mem_engine
                .query("SELECT * FROM items ORDER BY label DESC")
                .unwrap_err(),
            Error::ResourceLimit(_)
        ));
    }
}

#[test]
fn csv_error_coordinates_report_file_line_and_column() {
    let dir = tempfile::tempdir().unwrap();
    let bad = dir.path().join("bad.csv");
    fs::write(&bad, "id,price,label\n1,10.0,ok\n2,not-a-decimal,bad\n").unwrap();

    let engine = Engine::open_with(dir.path(), CsvOptions::default().with_sample_rows(1)).unwrap();
    let error = engine.query("SELECT id, price FROM bad").unwrap_err();
    match &error {
        Error::Csv {
            path,
            line,
            column,
            message,
        } => {
            assert_eq!(path, &bad);
            assert_eq!(*line, 3);
            assert_eq!(*column, Some(2));
            assert!(message.contains("column 'price'"), "{message}");
        }
        other => panic!("expected Csv error, got {other:?}"),
    }
    assert!(error.to_string().contains("bad.csv:3:2:"), "{error}");
}
