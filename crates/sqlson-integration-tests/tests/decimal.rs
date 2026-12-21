//! End-to-end tests for the decimal type: CSV inference, parsing, casts,
//! arithmetic, aggregates, ordering, comparisons and numeric coercion.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::Path;

use sqlson::{Decimal, Engine, QueryResult, Value};
use sqlson_types::DataType;

fn write_fixture(directory: &Path) {
    std::fs::write(
        directory.join("prices.csv"),
        "\
id,price,qty
1,10.50,2
2,3.25,1
3,,4
4,-1.25,3
5,2.00,1
",
    )
    .unwrap();
    std::fs::write(
        directory.join("scales.csv"),
        "\
v
1.50
1.5
2.00
",
    )
    .unwrap();
    std::fs::write(
        directory.join("price_keys.csv"),
        "\
key,label
1.00,one
2.0,two
3.00,three
4.0,four
",
    )
    .unwrap();
    std::fs::write(
        directory.join("inference.csv"),
        "\
dec,int_col,float_col,text_col,mixed
1.50,1,1e3,a,1
2,2,2.5e-1,b,2.5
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

fn decimal(value: &str) -> Value {
    Value::Decimal(Decimal::parse(value).unwrap())
}

fn text(value: &str) -> Value {
    Value::Utf8(value.to_string())
}

#[test]
fn infers_decimal_columns_and_promotion_rules() {
    let (_directory, engine) = engine();
    let schema = engine.table_schema("inference").unwrap();
    let types: Vec<DataType> = schema
        .fields()
        .iter()
        .map(|field| field.data_type)
        .collect();
    assert_eq!(
        types,
        vec![
            DataType::Decimal,
            DataType::Int64,
            DataType::Float64,
            DataType::Utf8,
            DataType::Decimal,
        ]
    );

    let result = engine
        .query("SELECT dec, mixed FROM inference ORDER BY int_col")
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![decimal("1.50"), decimal("1")],
            vec![decimal("2"), decimal("2.5")],
        ]
    );
}

#[test]
fn orders_decimals_with_nulls_last_ascending_and_first_descending() {
    let (_directory, engine) = engine();
    let ascending = engine
        .query("SELECT id, price FROM prices ORDER BY price ASC")
        .unwrap();
    assert_eq!(
        rows(&ascending),
        vec![
            vec![int(4), decimal("-1.25")],
            vec![int(5), decimal("2.00")],
            vec![int(2), decimal("3.25")],
            vec![int(1), decimal("10.50")],
            vec![int(3), Value::Null],
        ]
    );

    let descending = engine
        .query("SELECT id, price FROM prices ORDER BY price DESC")
        .unwrap();
    let ids: Vec<Value> = rows(&descending)
        .into_iter()
        .map(|row| row[0].clone())
        .collect();
    assert_eq!(ids, vec![int(3), int(1), int(2), int(5), int(4)]);
}

#[test]
fn arithmetic_aggregates_and_grouping_use_decimal_semantics() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT price + 1 AS plus, price * qty AS total, price / 4 AS quarter \
             FROM prices WHERE id = 1",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![vec![decimal("11.50"), decimal("21.00"), decimal("2.625")]]
    );

    let result = engine
        .query(
            "SELECT sum(price) AS total, avg(price) AS mean, \
             min(price) AS low, max(price) AS high FROM prices",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![vec![
            decimal("14.50"),
            decimal("3.625"),
            decimal("-1.25"),
            decimal("10.50"),
        ]]
    );

    let null_arithmetic = engine
        .query("SELECT price + 1 AS plus, price * qty AS total FROM prices WHERE id = 3")
        .unwrap();
    assert_eq!(rows(&null_arithmetic), vec![vec![Value::Null, Value::Null]]);

    let grouped = engine
        .query("SELECT v, count(*) AS n FROM scales GROUP BY v ORDER BY v")
        .unwrap();
    assert_eq!(
        rows(&grouped),
        vec![vec![decimal("1.50"), int(2)], vec![decimal("2.00"), int(1)],]
    );
}

#[test]
fn casts_cover_decimals_and_boundaries() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT CAST(price AS int64) AS whole, \
             CAST(price AS float64) AS approx, \
             CAST(price AS utf8) AS text \
             FROM prices WHERE id = 1",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![vec![int(10), Value::Float64(10.5), text("10.50")]]
    );

    let result = engine
        .query(
            "SELECT CAST(-1.25 AS int64) AS negative, \
             CAST('12.340' AS decimal) AS parsed, \
             CAST(42 AS decimal) AS from_int \
             FROM prices LIMIT 1",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![vec![int(-1), decimal("12.340"), decimal("42")]]
    );

    let error = engine
        .query("SELECT CAST(CAST('9223372036854775808' AS decimal) AS int64) FROM prices LIMIT 1")
        .unwrap_err();
    assert!(error.to_string().contains("out of range"), "{error}");

    let error = engine
        .query("SELECT CAST('not-a-number' AS decimal) FROM prices LIMIT 1")
        .unwrap_err();
    assert!(error.to_string().contains("not a decimal value"), "{error}");

    let error = engine
        .query("SELECT CAST(CAST('NaN' AS float64) AS decimal) FROM prices LIMIT 1")
        .unwrap_err();
    assert!(error.to_string().contains("decimal"), "{error}");

    let error = engine
        .query("SELECT CAST('0.0000000000000000001' AS decimal) FROM prices LIMIT 1")
        .unwrap_err();
    assert!(error.to_string().contains("not a decimal value"), "{error}");
}

#[test]
fn compares_decimals_exactly_with_int_and_float() {
    let (_directory, engine) = engine();

    let result = engine
        .query("SELECT id FROM prices WHERE price > 2.0 ORDER BY id")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(1)], vec![int(2)]]);

    let result = engine
        .query("SELECT id FROM prices WHERE price = CAST(2 AS decimal) ORDER BY id")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(5)]]);

    let result = engine
        .query("SELECT id FROM prices WHERE price > qty ORDER BY id")
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![vec![int(1)], vec![int(2)], vec![int(5)]]
    );

    let result = engine
        .query(
            "SELECT CAST('0.5' AS decimal) = CAST('0.5' AS float64) AS half, \
             CAST('0.1' AS decimal) = CAST('0.1' AS float64) AS tenth \
             FROM prices LIMIT 1",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![vec![Value::Boolean(true), Value::Boolean(false)]]
    );
}

#[test]
fn decimal_precision_scale_and_overflow_boundaries_error() {
    let (_directory, engine) = engine();
    let max = "9".repeat(38);
    let result = engine
        .query(&format!(
            "SELECT CAST('{max}' AS decimal) AS value FROM prices LIMIT 1"
        ))
        .unwrap();
    assert_eq!(rows(&result), vec![vec![decimal(&max)]]);

    let error = engine
        .query(&format!(
            "SELECT CAST('{max}' AS decimal) + 1 FROM prices LIMIT 1"
        ))
        .unwrap_err();
    assert!(error.to_string().contains("overflow"), "{error}");

    let error = engine
        .query(
            "SELECT CAST('0.0000000001' AS decimal) * CAST('0.0000000001' AS decimal) \
             FROM prices LIMIT 1",
        )
        .unwrap_err();
    assert!(error.to_string().contains("overflow"), "{error}");

    let error = engine
        .query("SELECT price / 0 FROM prices LIMIT 1")
        .unwrap_err();
    assert!(error.to_string().contains("division by zero"), "{error}");

    let result = engine
        .query(
            "SELECT round(1.5) AS r, round(-1.5) AS rn, \
             floor(-1.25) AS f, ceil(2.00) AS c FROM prices LIMIT 1",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![vec![
            decimal("2"),
            decimal("-2"),
            decimal("-2"),
            decimal("2")
        ]]
    );
}

#[test]
fn joins_coerce_integer_and_decimal_keys() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT p.id, k.label FROM prices p JOIN price_keys k \
             ON p.qty = k.key ORDER BY p.id",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![int(1), text("two")],
            vec![int(2), text("one")],
            vec![int(3), text("four")],
            vec![int(4), text("three")],
            vec![int(5), text("one")],
        ]
    );
}

#[test]
fn joins_compare_decimal_and_float_keys_exactly() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(
        directory.path().join("dec_keys.csv"),
        "\
id,label
9007199254740993,dec_two53_plus_one
9007199254740992,dec_two53
1.50,dec_one_half
0.1,dec_tenth
",
    )
    .unwrap();
    std::fs::write(
        directory.path().join("float_keys.csv"),
        "\
id,label
9.007199254740992e15,float_two53
1.5e0,float_one_half
1e-1,float_tenth
",
    )
    .unwrap();
    let engine = Engine::open(directory.path()).unwrap();
    let result = engine
        .query(
            "SELECT d.label, f.label FROM dec_keys d JOIN float_keys f \
             ON d.id = f.id ORDER BY d.label",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![text("dec_one_half"), text("float_one_half")],
            vec![text("dec_two53"), text("float_two53")],
        ]
    );
}
