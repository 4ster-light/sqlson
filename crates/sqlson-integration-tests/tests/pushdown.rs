//! End-to-end coverage for CSV scan pushdown: supported filters, residual
//! filters, limits and exact comparison semantics must match logical filtering.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use sqlson::{Engine, QueryResult, Value};

fn write_fixture(directory: &std::path::Path) {
    std::fs::write(
        directory.join("sales.csv"),
        "\
sale_id,region,amount
1,north,10.5
2,south,7.0
3,north,3.5
4,east,22.0
5,south,15.25
6,north,8.0
7,west,4.75
8,east,31.0
9,nowhere,2.0
10,north,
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

fn text(value: &str) -> Value {
    Value::Utf8(value.to_string())
}

#[test]
fn pushed_filters_and_limits_match_expected_rows() {
    let (_directory, engine) = engine();

    let result = engine
        .query("SELECT sale_id FROM sales WHERE amount > 8 LIMIT 3")
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![vec![int(1)], vec![int(4)], vec![int(5)]]
    );

    let result = engine
        .query("SELECT region FROM sales WHERE amount IS NULL")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![text("north")]]);

    let result = engine
        .query("SELECT sale_id FROM sales WHERE NOT (amount > 8)")
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![int(2)],
            vec![int(3)],
            vec![int(6)],
            vec![int(7)],
            vec![int(9)],
        ]
    );

    let result = engine
        .query("SELECT sale_id FROM sales WHERE amount > 8 AND lower(region) = 'east' LIMIT 1")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(4)]]);
}

#[test]
fn pushed_mixed_numeric_comparisons_stay_exact_beyond_two_pow_53() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(
        directory.path().join("big.csv"),
        "id\n9007199254740992\n9007199254740993\n",
    )
    .unwrap();
    let engine = Engine::open(directory.path()).unwrap();

    let result = engine
        .query("SELECT id FROM big WHERE id > 9007199254740992.0")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(9_007_199_254_740_993)]]);

    let result = engine
        .query("SELECT id FROM big WHERE id = 9007199254740992.0")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(9_007_199_254_740_992)]]);
}

#[test]
fn pushed_limits_do_not_change_order_by_or_residual_results() {
    let (_directory, engine) = engine();

    let result = engine
        .query("SELECT sale_id FROM sales ORDER BY amount DESC LIMIT 2")
        .unwrap();
    // Descending sorts place NULL first in this engine, then 31.0 and 22.0.
    assert_eq!(rows(&result), vec![vec![int(10)], vec![int(8)]]);

    let result = engine
        .query("SELECT count(*) AS n FROM sales WHERE amount > 8")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(4)]]);

    let result = engine
        .query("SELECT sale_id FROM sales WHERE amount > 100")
        .unwrap();
    assert!(rows(&result).is_empty());
}

#[test]
fn pushed_filters_cover_multi_part_gzip_headerless_and_null_markers() {
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write;

    let directory = tempfile::tempdir().unwrap();
    let events = directory.path().join("events");
    std::fs::create_dir(&events).unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(b"1,NA\n2,10.5\n").unwrap();
    std::fs::write(events.join("part-a.csv.gz"), encoder.finish().unwrap()).unwrap();
    std::fs::write(events.join("part-b.csv"), "3,5\n4,NA\n").unwrap();
    let options = sqlson::CsvOptions::default()
        .with_header(false)
        .with_null_marker("NA")
        .with_read_mode(sqlson::ReadMode::Buffered);
    let engine = Engine::open_with(directory.path(), options).unwrap();

    let result = engine
        .query("SELECT column1 FROM events WHERE column2 >= 5")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(2)], vec![int(3)]]);

    let result = engine
        .query("SELECT column1 FROM events WHERE column2 >= 5 LIMIT 1")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(2)]]);

    let result = engine
        .query("SELECT column1 FROM events WHERE column2 IS NULL")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(1)], vec![int(4)]]);

    let result = engine
        .query("SELECT column1 FROM events WHERE column2 > 100")
        .unwrap();
    assert!(rows(&result).is_empty());
}

#[test]
fn pushed_decimal_comparisons_and_statistics_stay_exact() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(
        directory.path().join("prices.csv"),
        "id,price\n1,9007199254740991.75\n2,9007199254740992.25\n3,9007199254740992.5\n4,-1.50\n5,0.10\n",
    )
    .unwrap();
    std::fs::write(
        directory.path().join("mixed.csv"),
        "id\n9007199254740992\n9007199254740993\n",
    )
    .unwrap();
    let engine = Engine::open(directory.path()).unwrap();

    let result = engine
        .query("SELECT id FROM prices WHERE price > 9007199254740992.0")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(2)], vec![int(3)]]);

    let result = engine
        .query("SELECT id FROM prices WHERE price = 9007199254740992.25")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(2)]]);

    let result = engine
        .query("SELECT id FROM prices WHERE price < -1.0")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(4)]]);

    let result = engine
        .query("SELECT id FROM prices WHERE price > 9007199254740992.75")
        .unwrap();
    assert!(rows(&result).is_empty());

    let result = engine
        .query("SELECT id FROM mixed WHERE id > 9007199254740992.5")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(9_007_199_254_740_993)]]);
}
