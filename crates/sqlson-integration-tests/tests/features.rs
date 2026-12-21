//! End-to-end tests for the SQL features added after the v1 scaffold:
//! DISTINCT, HAVING, CAST, scalar functions, hidden ORDER BY keys, residual
//! join predicates, outer joins and join-key coercion.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::Path;

use sqlson::{CsvOptions, Engine, QueryResult, Value};
use sqlson_types::DataType;

fn write_fixture(directory: &Path) {
    std::fs::write(
        directory.join("sales.csv"),
        "\
sale_id,region,product,amount,units
1,north,widget,10.5,2
2,south,gizmo,7.0,1
3,north,thing,3.5,1
4,east,gizmo,22.0,4
5,south,widget,15.25,3
6,north,gizmo,8.0,2
7,west,widget,4.75,1
8,east,widget,31.0,5
9,nowhere,gizmo,2.0,1
10,north,thing,,1
11,north,geegaw,5.0,1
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
    std::fs::write(
        directory.join("products.csv"),
        "\
product,list_price
widget,9.99
gizmo,12.5
thing,3.0
doohickey,1.0
",
    )
    .unwrap();
    std::fs::write(
        directory.join("levels.csv"),
        "\
level,bonus
1,10
2,20
5,50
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

fn text(value: &str) -> Value {
    Value::Utf8(value.to_string())
}

#[test]
fn distinct_deduplicates_output_rows() {
    let (_directory, engine) = engine();
    let result = engine
        .query("SELECT DISTINCT region FROM sales ORDER BY region")
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![text("east")],
            vec![text("north")],
            vec![text("nowhere")],
            vec![text("south")],
            vec![text("west")],
        ]
    );
}

#[test]
fn having_filters_groups_by_aggregate() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT region, sum(amount) AS total FROM sales \
             GROUP BY region HAVING sum(amount) > 25 ORDER BY region",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![text("east"), float(53.0)],
            vec![text("north"), float(27.0)]
        ]
    );

    let result = engine
        .query(
            "SELECT region, count(*) AS n FROM sales \
             GROUP BY region HAVING count(*) > 2 ORDER BY region",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![text("north"), int(5)]]);
}

#[test]
fn order_by_can_use_input_columns_not_in_the_select_list() {
    let (_directory, engine) = engine();
    let result = engine
        .query("SELECT region FROM sales ORDER BY units DESC LIMIT 1")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![text("east")]]);

    let result = engine
        .query(
            "SELECT region FROM sales GROUP BY region \
             ORDER BY sum(amount) DESC LIMIT 1",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![text("east")]]);
}

#[test]
fn casts_and_scalar_functions_evaluate_per_row() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT CAST(amount AS int64) AS whole, upper(region) AS up, \
             length(region) AS len FROM sales WHERE sale_id = 1",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(10), text("NORTH"), int(5)]]);

    let result = engine
        .query(
            "SELECT round(amount) AS r, floor(amount) AS f, ceil(amount) AS c \
             FROM sales WHERE sale_id = 5",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![vec![float(15.0), float(15.0), float(16.0)]]
    );

    let result = engine
        .query("SELECT coalesce(amount, 0) AS filled FROM sales WHERE sale_id = 10")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![float(0.0)]]);

    let result = engine
        .query("SELECT CAST('42' AS int64) AS n FROM regions LIMIT 1")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(42)]]);

    let error = engine
        .query("SELECT CAST(region AS int64) FROM sales")
        .unwrap_err();
    assert!(
        error.to_string().contains("is not an int64 value"),
        "{error}"
    );
}

#[test]
fn right_and_full_joins_keep_unmatched_rows() {
    let (_directory, engine) = engine();

    let result = engine
        .query("SELECT count(*) AS n FROM sales s RIGHT JOIN products p ON s.product = p.product")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(11)]]);

    let result = engine
        .query("SELECT count(*) AS n FROM sales s FULL JOIN products p ON s.product = p.product")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(12)]]);

    let result = engine
        .query(
            "SELECT s.sale_id, p.product FROM sales s FULL JOIN products p ON s.product = p.product \
             WHERE s.sale_id IS NULL",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![Value::Null, text("doohickey")]]);

    let result = engine
        .query(
            "SELECT s.sale_id, p.product FROM sales s FULL JOIN products p ON s.product = p.product \
             WHERE p.product IS NULL",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(11), Value::Null]]);
}

#[test]
fn residual_on_predicates_filter_candidate_pairs() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT count(*) AS n FROM sales s JOIN regions r \
             ON s.region = r.code AND s.amount > 20",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(2)]]);

    let result = engine
        .query(
            "SELECT s.sale_id, r.name FROM sales s LEFT JOIN regions r \
             ON s.region = r.code AND s.amount > 20 \
             WHERE s.region = 'north' ORDER BY s.sale_id",
        )
        .unwrap();
    let rows = rows(&result);
    assert_eq!(rows.len(), 5);
    assert!(rows.iter().all(|row| row[1] == Value::Null));
    assert_eq!(rows[0][0], int(1));
    assert_eq!(rows[4][0], int(11));
}

#[test]
fn integer_join_keys_widen_to_float() {
    let directory = tempfile::tempdir().unwrap();
    write_fixture(directory.path());
    let mut options = CsvOptions::default();
    options
        .overrides
        .insert("levels", "level", DataType::Float64);
    let engine = Engine::open_with(directory.path(), options).unwrap();

    let result = engine
        .query(
            "SELECT s.sale_id, l.bonus FROM sales s JOIN levels l \
             ON s.units = l.level ORDER BY s.sale_id",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![int(1), int(20)],
            vec![int(2), int(10)],
            vec![int(3), int(10)],
            vec![int(6), int(20)],
            vec![int(7), int(10)],
            vec![int(8), int(50)],
            vec![int(9), int(10)],
            vec![int(10), int(10)],
            vec![int(11), int(10)],
        ]
    );
}

#[test]
fn cast_boundaries_and_empty_strings_are_enforced() {
    let (_directory, engine) = engine();

    let result = engine
        .query(
            "SELECT CAST(CAST('-9223372036854775808.0' AS float64) AS int64) AS low, \
             CAST('9223372036854775807' AS int64) AS high FROM regions LIMIT 1",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(i64::MIN), int(i64::MAX)]]);

    for value in ["NaN", "9223372036854775808.0", "1e30", "-1e30"] {
        let sql =
            format!("SELECT CAST(CAST('{value}' AS float64) AS int64) AS n FROM regions LIMIT 1");
        let error = engine.query(&sql).unwrap_err();
        assert!(
            error.to_string().contains("out of range"),
            "{value}: {error}"
        );
    }

    let result = engine
        .query(
            "SELECT CAST('' AS int64) AS empty_int,              CAST('   ' AS int64) AS blank_int,              CAST('' AS float64) AS empty_float,              CAST('   ' AS utf8) AS blank_text FROM regions LIMIT 1",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![vec![Value::Null, Value::Null, Value::Null, text("   ")]]
    );
}

#[test]
fn mixed_numeric_comparisons_are_exact_beyond_two_pow_53() {
    let (_directory, engine) = engine();

    let result = engine
        .query(
            "SELECT 1 FROM regions \
             WHERE 9007199254740993 > 9007199254740992.0 \
               AND 9007199254740992 = 9007199254740992.0 \
               AND 9007199254740993 <> 9007199254740992.0 \
             LIMIT 1",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(1)]]);

    let result = engine
        .query(
            "SELECT 1 FROM regions \
             WHERE 9223372036854775807 < 9223372036854775808.0 \
               AND -9223372036854775807 > -9223372036854775808.0 \
             LIMIT 1",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(1)]]);

    let result = engine
        .query(
            "SELECT CAST(9007199254740993 AS float64) = 9007199254740992.0 AS eq \
             FROM regions LIMIT 1",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![Value::Boolean(true)]]);
}
