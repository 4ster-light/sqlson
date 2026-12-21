//! End-to-end queries against generated CSV fixtures.
//!
//! These tests exercise the whole path: parser, planner, storage, executor and
//! the public facade. Only the CLI formatting lives outside their reach; the
//! CLI crate tests that separately.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::Path;

use sqlson::{CsvOptions, Decimal, Engine, QueryResult, ReadMode, Value};
use sqlson_types::DataType;

fn write_fixture(directory: &Path) {
    std::fs::write(
        directory.join("sales.csv"),
        "\
sale_id,region,product,amount,units,closed
1,north,widget,10.5,2,false
2,south,gizmo,7.0,1,true
3,north,widget,3.5,1,false
4,east,gizmo,22.0,4,true
5,south,widget,15.25,3,false
6,north,gizmo,8.0,2,true
7,west,widget,4.75,1,false
8,east,widget,31.0,5,true
9,nowhere,gizmo,2.0,1,false
10,north,thing,,1,false
",
    )
    .unwrap();
    std::fs::write(
        directory.join("regions.csv"),
        "\
code,name
north,North
south,South
east,East
west,West
",
    )
    .unwrap();
}

fn engine() -> (tempfile::TempDir, Engine) {
    let directory = tempfile::tempdir().unwrap();
    write_fixture(directory.path());
    let engine = Engine::open(directory.path()).unwrap();
    (directory, engine)
}

fn rows(result: &QueryResult) -> Vec<Vec<Value>> {
    result.rows().collect()
}

fn int(value: i64) -> Value {
    Value::Int64(value)
}

fn float(value: f64) -> Value {
    Value::Float64(value)
}

fn decimal(value: &str) -> Value {
    Value::Decimal(Decimal::parse(value).unwrap())
}

fn text(value: &str) -> Value {
    Value::Utf8(value.to_string())
}

#[test]
fn discovers_tables_and_infers_types() {
    let (_directory, engine) = engine();
    assert_eq!(
        engine.table_names().unwrap(),
        vec!["regions".to_string(), "sales".to_string()]
    );
    let schema = engine.table_schema("sales").unwrap();
    let types: Vec<DataType> = schema
        .fields()
        .iter()
        .map(|field| field.data_type)
        .collect();
    assert_eq!(
        types,
        vec![
            DataType::Int64,
            DataType::Utf8,
            DataType::Utf8,
            DataType::Decimal,
            DataType::Int64,
            DataType::Boolean,
        ]
    );
}

#[test]
fn filters_projects_sorts_and_limits() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT sale_id, amount FROM sales WHERE amount > 8 \
             ORDER BY amount DESC LIMIT 3",
        )
        .unwrap();
    assert_eq!(result.headers(), vec!["sale_id", "amount"]);
    assert_eq!(
        rows(&result),
        vec![
            vec![int(8), decimal("31.0")],
            vec![int(4), decimal("22.0")],
            vec![int(5), decimal("15.25")],
        ]
    );
}

#[test]
fn groups_and_aggregates() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT region, count(*) AS n, sum(amount) AS total, avg(amount) AS mean \
             FROM sales GROUP BY region ORDER BY region",
        )
        .unwrap();
    assert_eq!(result.headers(), vec!["region", "n", "total", "mean"]);
    let rows = rows(&result);
    assert_eq!(rows.len(), 5);

    assert_eq!(rows[0][0], text("east"));
    assert_eq!(rows[0][1], int(2));
    assert_eq!(rows[0][2], decimal("53.0"));
    assert_eq!(rows[0][3], decimal("26.5"));

    assert_eq!(rows[1][0], text("north"));
    assert_eq!(rows[1][1], int(4));
    assert_eq!(rows[1][2], decimal("22.0"));
    assert_eq!(rows[1][3], decimal("7.333333333333333333"));

    assert_eq!(rows[2][0], text("nowhere"));
    assert_eq!(rows[2][1], int(1));
    assert_eq!(rows[2][2], decimal("2.0"));

    assert_eq!(rows[3][0], text("south"));
    assert_eq!(rows[3][2], decimal("22.25"));

    assert_eq!(rows[4][0], text("west"));
    assert_eq!(rows[4][2], decimal("4.75"));
}

#[test]
fn count_ignores_nulls_while_count_star_does_not() {
    let (_directory, engine) = engine();
    let result = engine
        .query("SELECT count(*) AS all_rows, count(amount) AS with_amount FROM sales")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(10), int(9)]]);
}

#[test]
fn empty_filtered_input_still_produces_a_count() {
    let (_directory, engine) = engine();
    let result = engine
        .query("SELECT count(*) AS n, sum(amount) AS total FROM sales WHERE amount > 1000")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(0), Value::Null]]);
}

#[test]
fn joins_and_groups_across_tables() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT s.region, r.name, count(*) AS n, sum(s.amount) AS total \
             FROM sales s JOIN regions r ON s.region = r.code \
             GROUP BY s.region, r.name ORDER BY s.region",
        )
        .unwrap();
    assert_eq!(result.headers(), vec!["region", "name", "n", "total"]);
    let rows = rows(&result);
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0][0], text("east"));
    assert_eq!(rows[0][1], text("East"));
    assert_eq!(rows[0][2], int(2));
    assert_eq!(rows[0][3], decimal("53.0"));
    assert_eq!(rows[1][0], text("north"));
    assert_eq!(rows[1][3], decimal("22.0"));
}

#[test]
fn left_join_keeps_unmatched_rows_with_nulls() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT s.region, r.name FROM sales s LEFT JOIN regions r ON s.region = r.code \
             WHERE s.region = 'nowhere'",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![text("nowhere"), Value::Null]]);
}

#[test]
fn order_by_ordinal_uses_the_select_list() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT region, sum(amount) AS total FROM sales GROUP BY region \
             ORDER BY 2 DESC LIMIT 2",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![text("east"), decimal("53.0")],
            vec![text("south"), decimal("22.25")],
        ]
    );
}

#[test]
fn projection_pruning_reaches_the_scan() {
    let (_directory, engine) = engine();
    let plan = engine.explain("SELECT region FROM sales").unwrap();
    assert!(plan.contains("Scan sales projection=[1]"), "{plan}");
}

#[test]
fn type_overrides_change_inferred_columns() {
    let directory = tempfile::tempdir().unwrap();
    write_fixture(directory.path());
    let mut options = CsvOptions::default();
    options
        .overrides
        .insert("sales", "units", DataType::Float64);
    let engine = Engine::open_with(directory.path(), options).unwrap();

    let schema = engine.table_schema("sales").unwrap();
    assert_eq!(
        schema.field(4).map(|field| field.data_type),
        Some(DataType::Float64)
    );
    let result = engine
        .query("SELECT sum(units) AS units FROM sales")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![float(21.0)]]);
}

#[test]
fn unknown_columns_are_reported_clearly() {
    let (_directory, engine) = engine();
    let error = engine.query("SELECT nope FROM sales").unwrap_err();
    let message = error.to_string();
    assert!(message.contains("unknown column 'nope'"), "{message}");
    assert!(message.contains("sale_id"), "{message}");
}

#[test]
fn streams_results_in_batches_of_at_most_one_thousand_rows() {
    let directory = tempfile::tempdir().unwrap();
    let mut csv = String::from("id,value\n");
    for id in 1..=2500 {
        csv.push_str(&format!("{id},{}\n", id * 2));
    }
    std::fs::write(directory.path().join("big.csv"), csv).unwrap();
    let engine = Engine::open(directory.path()).unwrap();

    let (schema, stream) = engine.query_stream("SELECT id, value FROM big").unwrap();
    assert_eq!(schema.headers(), vec!["id", "value"]);
    let mut batch_count = 0;
    let mut total = 0;
    for batch in stream {
        let batch = batch.unwrap();
        assert!(batch.num_rows() <= sqlson::BATCH_SIZE);
        total += batch.num_rows();
        batch_count += 1;
    }
    assert_eq!(total, 2500);
    assert!(
        batch_count >= 3,
        "expected several batches, got {batch_count}"
    );

    let result = engine.query("SELECT sum(value) AS total FROM big").unwrap();
    assert_eq!(rows(&result), vec![vec![int(6_252_500)]]);
}

#[test]
fn buffered_reads_match_mapped_queries_and_streams() {
    let directory = tempfile::tempdir().unwrap();
    write_fixture(directory.path());
    let mut csv = String::from("id,value\n");
    for id in 1..=1300 {
        csv.push_str(&format!("{id},{}\n", id * 2));
    }
    std::fs::write(directory.path().join("big.csv"), csv).unwrap();

    let mapped = Engine::open(directory.path()).unwrap();
    let buffered = Engine::open_with(
        directory.path(),
        CsvOptions::default().with_read_mode(ReadMode::Buffered),
    )
    .unwrap();

    for sql in [
        "SELECT region, count(*) AS n, sum(amount) AS total \
         FROM sales GROUP BY region ORDER BY region",
        "SELECT s.region, r.name FROM sales s LEFT JOIN regions r \
         ON s.region = r.code ORDER BY s.sale_id",
        "SELECT sum(value) AS total FROM big",
    ] {
        let expected = mapped.query(sql).unwrap();
        let actual = buffered.query(sql).unwrap();
        assert_eq!(actual.headers(), expected.headers());
        assert_eq!(rows(&actual), rows(&expected));
    }

    let (_, mapped_stream) = mapped.query_stream("SELECT id, value FROM big").unwrap();
    let (_, buffered_stream) = buffered.query_stream("SELECT id, value FROM big").unwrap();
    let mapped_batches: Vec<usize> = mapped_stream
        .map(|batch| batch.unwrap().num_rows())
        .collect();
    let buffered_batches: Vec<usize> = buffered_stream
        .map(|batch| batch.unwrap().num_rows())
        .collect();
    assert!(buffered_batches.len() >= 2, "{buffered_batches:?}");
    assert_eq!(buffered_batches, mapped_batches);
}
