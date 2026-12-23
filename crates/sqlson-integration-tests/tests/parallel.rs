//! Differential and concurrency coverage for parallel execution.
//!
//! Every query runs with one worker and with several workers, and the two
//! must agree exactly: same rows in the same order, same errors, same
//! behaviour under `LIMIT`. The fixtures are large enough to engage real
//! parallelism (several scan morsels, and past the aggregate and sort
//! thresholds).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use sqlson::{Engine, ExecutionResult, QueryResult, Value};

/// Enough rows for several CSV morsels and past the aggregate/sort
/// thresholds.
const ROWS: i64 = 40_000;
const WORKERS: usize = 4;

fn csv_text(rows: i64) -> String {
    let mut text = String::from("id,region,amount,note\n");
    for id in 1..=rows {
        let region = format!("r{:02}", id % 64);
        let amount = (id % 500) as f64 / 2.0;
        // Exercise quoted commas, escaped quotes and an embedded newline.
        let note = match id % 7 {
            0 => "\"a,b\"",
            1 => "\"say \"\"hi\"\"\"",
            2 => "\"line one\nline two\"",
            _ => "plain",
        };
        text.push_str(&format!("{id},{region},{amount},{note}\n"));
    }
    text
}

fn write_fixture(directory: &Path) {
    std::fs::write(directory.join("sales.csv"), csv_text(ROWS)).unwrap();
    let mut regions = String::from("code,name\n");
    for index in 0..64 {
        regions.push_str(&format!("r{index:02},Region {index}\n"));
    }
    // A duplicate build key and a key absent from sales exercise build
    // order for duplicates and the unmatched tail of outer joins.
    regions.push_str("r00,Region zero again\n");
    regions.push_str("r99,Region ninety nine\n");
    std::fs::write(directory.join("regions.csv"), regions).unwrap();
}

fn write_malformed_fixture(directory: &Path) {
    // Well-formed rows first, then a bad integer, then more good rows.
    let mut text = csv_text(ROWS / 2);
    text.push_str("999,north,1.0,not an integer\n");
    text.push_str(&csv_text(5));
    std::fs::write(directory.join("broken.csv"), text).unwrap();
}

fn write_parquet_fixture(directory: &Path) {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Int64, false),
        ArrowField::new("region", ArrowDataType::Utf8, false),
        ArrowField::new("amount", ArrowDataType::Float64, true),
    ]));
    let file = File::create(directory.join("sales.parquet")).unwrap();
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(1000))
        .build();
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(properties)).unwrap();
    let mut id = 1i64;
    while id <= ROWS {
        let end = (id + 1000).min(ROWS + 1);
        let ids: Vec<i64> = (id..end).collect();
        let regions: Vec<String> = ids.iter().map(|i| format!("r{:02}", i % 64)).collect();
        let amounts: Vec<f64> = ids.iter().map(|i| (i % 500) as f64 / 2.0).collect();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(regions)),
            Arc::new(Float64Array::from(amounts)),
        ];
        writer
            .write(&RecordBatch::try_new(Arc::clone(&schema), columns).unwrap())
            .unwrap();
        id = end;
    }
    writer.close().unwrap();
}

fn engines(directory: &Path) -> (Engine, Engine) {
    let serial = Engine::open(directory).unwrap().with_workers(1);
    let parallel = Engine::open(directory).unwrap().with_workers(WORKERS);
    (serial, parallel)
}

fn rows(result: &QueryResult) -> Vec<Vec<Value>> {
    result.rows().collect()
}

/// Runs `sql` on both engines and requires identical outcomes.
fn assert_same(serial: &Engine, parallel: &Engine, sql: &str) {
    let expected = serial.query(sql);
    let actual = parallel.query(sql);
    assert_eq!(
        expected.is_ok(),
        actual.is_ok(),
        "one engine failed where the other succeeded for {sql}: {expected:?} vs {actual:?}"
    );
    match (expected, actual) {
        (Ok(expected), Ok(actual)) => assert_eq!(
            rows(&expected),
            rows(&actual),
            "rows differ between 1 and {WORKERS} workers for: {sql}"
        ),
        (Err(expected), Err(actual)) => assert_eq!(
            expected.to_string(),
            actual.to_string(),
            "errors differ between 1 and {WORKERS} workers for: {sql}"
        ),
        // Ruled out by the `is_ok` comparison above.
        _ => unreachable!(),
    }
}

#[test]
fn scan_filter_and_projection_match_serial_execution() {
    let directory = tempfile::tempdir().unwrap();
    write_fixture(directory.path());
    let (serial, parallel) = engines(directory.path());
    assert_same(
        &serial,
        &parallel,
        "SELECT id, note FROM sales WHERE amount > 200 AND id % 3 = 0 ORDER BY id",
    );
    // A residual predicate with an uncorrelated subquery runs per batch.
    assert_same(
        &serial,
        &parallel,
        "SELECT id FROM sales WHERE amount > (SELECT min(amount) FROM sales) AND id < 5000 ORDER BY id",
    );
    // Statistics prune the scan entirely on both paths.
    assert_same(&serial, &parallel, "SELECT id FROM sales WHERE id > 999999");
}

#[test]
fn grouped_aggregates_keep_float_sums_and_group_order() {
    let directory = tempfile::tempdir().unwrap();
    write_fixture(directory.path());
    let (serial, parallel) = engines(directory.path());
    // Float sums depend on addition order; unordered output depends on
    // first-seen group order. Both must be preserved exactly.
    assert_same(
        &serial,
        &parallel,
        "SELECT region, sum(amount), avg(amount), count(*), min(note), max(id) FROM sales GROUP BY region",
    );
    assert_same(
        &serial,
        &parallel,
        "SELECT region, note, sum(id) FROM sales GROUP BY region, note ORDER BY region, note",
    );
    // An ungrouped aggregate has a single group and stays serial.
    assert_same(
        &serial,
        &parallel,
        "SELECT sum(amount), count(*) FROM sales WHERE id > 20000",
    );
}

#[test]
fn integer_overflow_in_sum_is_reported_identically() {
    let directory = tempfile::tempdir().unwrap();
    // Alternate huge and small values so the grouped sum overflows.
    let mut text = String::from("id,v\n");
    for id in 1..=20_000i64 {
        text.push_str(&format!(
            "{id},{}\n",
            if id % 2 == 0 { i64::MAX / 2 } else { 2 }
        ));
    }
    std::fs::write(directory.path().join("big.csv"), text).unwrap();
    let (serial, parallel) = engines(directory.path());
    assert_same(
        &serial,
        &parallel,
        "SELECT id % 2, sum(v) FROM big GROUP BY id % 2",
    );
}

#[test]
fn stable_sort_keeps_ties_in_input_order() {
    let directory = tempfile::tempdir().unwrap();
    write_fixture(directory.path());
    let (serial, parallel) = engines(directory.path());
    // `region` has thousands of ties per key; the tie order is the input
    // order only if the parallel sort is stable.
    assert_same(
        &serial,
        &parallel,
        "SELECT id FROM sales ORDER BY region, amount",
    );
    assert_same(
        &serial,
        &parallel,
        "SELECT id, region FROM sales ORDER BY region DESC, amount ASC LIMIT 5000",
    );
}

#[test]
fn joins_of_every_type_match_serial_execution() {
    let directory = tempfile::tempdir().unwrap();
    write_fixture(directory.path());
    let (serial, parallel) = engines(directory.path());
    for join in ["INNER", "LEFT", "RIGHT", "FULL"] {
        assert_same(
            &serial,
            &parallel,
            &format!(
                "SELECT s.id, r.name FROM sales s {join} JOIN regions r ON s.region = r.code ORDER BY s.id, r.name"
            ),
        );
    }
    // Residual predicate over the candidate pairs.
    assert_same(
        &serial,
        &parallel,
        "SELECT s.id, r.name FROM sales s JOIN regions r ON s.region = r.code AND s.amount > 100 ORDER BY s.id",
    );
    // Correlated subquery evaluated inside probe or filter tasks.
    assert_same(
        &serial,
        &parallel,
        "SELECT id FROM sales s WHERE EXISTS (SELECT 1 FROM regions r WHERE r.code = s.region AND s.amount > 490) ORDER BY id",
    );
}

#[test]
fn distinct_is_a_serial_control() {
    let directory = tempfile::tempdir().unwrap();
    write_fixture(directory.path());
    let (serial, parallel) = engines(directory.path());
    assert_same(
        &serial,
        &parallel,
        "SELECT DISTINCT region, note FROM sales ORDER BY region, note",
    );
}

#[test]
fn limits_never_surface_errors_from_skipped_rows() {
    let directory = tempfile::tempdir().unwrap();
    write_malformed_fixture(directory.path());
    let (serial, parallel) = engines(directory.path());
    // The bad row is well past the limit: both must succeed with the same rows.
    assert_same(&serial, &parallel, "SELECT id FROM broken LIMIT 10");
    assert_same(
        &serial,
        &parallel,
        "SELECT id FROM broken WHERE amount > 100 LIMIT 5",
    );
    // Reading past the bad row reports the same error.
    assert_same(&serial, &parallel, "SELECT id FROM broken");
    assert_same(&serial, &parallel, "SELECT sum(id) FROM broken");
}

#[test]
fn written_tables_scan_morsels_like_a_serial_scan() {
    let directory = tempfile::tempdir().unwrap();
    write_fixture(directory.path());
    let engine = Engine::open(directory.path())
        .unwrap()
        .with_workers(WORKERS);
    match engine
        .execute("CREATE TABLE copied AS SELECT id, region, amount FROM sales")
        .unwrap()
    {
        ExecutionResult::Write { rows_affected } => assert_eq!(rows_affected, ROWS as usize),
        ExecutionResult::Query(_) => unreachable!("expected a write"),
    }
    let serial = Engine::open(directory.path()).unwrap().with_workers(1);
    let parallel = Engine::open(directory.path())
        .unwrap()
        .with_workers(WORKERS);
    assert_same(
        &serial,
        &parallel,
        "SELECT id FROM copied WHERE amount > 100 ORDER BY id",
    );
    assert_same(
        &serial,
        &parallel,
        "SELECT region, sum(amount) FROM copied GROUP BY region ORDER BY region",
    );
}

#[test]
fn parquet_row_group_morsels_match_a_serial_scan() {
    let directory = tempfile::tempdir().unwrap();
    write_parquet_fixture(directory.path());
    let serial = Engine::open_parquet(directory.path())
        .unwrap()
        .with_workers(1);
    let parallel = Engine::open_parquet(directory.path())
        .unwrap()
        .with_workers(WORKERS);
    assert_same(&serial, &parallel, "SELECT id FROM sales ORDER BY id");
    assert_same(
        &serial,
        &parallel,
        "SELECT region, sum(amount) FROM sales GROUP BY region ORDER BY region",
    );
}

#[test]
fn dropping_a_stream_early_cancels_work_and_leaves_the_engine_usable() {
    let directory = tempfile::tempdir().unwrap();
    write_fixture(directory.path());
    let engine = Engine::open(directory.path())
        .unwrap()
        .with_workers(WORKERS);
    for _ in 0..20 {
        let (schema, mut stream) = engine
            .query_stream("SELECT id, note FROM sales WHERE amount > 1")
            .unwrap();
        let first = stream.next().unwrap().unwrap();
        assert!(first.num_rows() > 0);
        assert_eq!(schema.len(), 2);
        // Drop mid-stream: outstanding morsels and filtered batches are cancelled.
        drop(stream);
    }
    let count = engine.query("SELECT count(*) FROM sales").unwrap();
    assert_eq!(rows(&count), vec![vec![Value::Int64(ROWS)]]);
}

#[test]
fn concurrent_queries_on_one_snapshot_do_not_deadlock() {
    let directory = tempfile::tempdir().unwrap();
    write_fixture(directory.path());
    let engine = Engine::open(directory.path()).unwrap().with_workers(2);
    let snapshot = engine.snapshot().unwrap();
    let threads: Vec<_> = (0..4)
        .map(|_| {
            let snapshot = snapshot.clone();
            std::thread::spawn(move || {
                snapshot
                    .query("SELECT region, sum(amount) FROM sales GROUP BY region ORDER BY region")
                    .unwrap()
                    .num_rows()
            })
        })
        .collect();
    for thread in threads {
        assert_eq!(thread.join().unwrap(), 64);
    }
}
