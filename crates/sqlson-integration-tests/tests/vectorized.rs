//! End-to-end coverage for the vectorized execution paths: selection-vector
//! filtering with late-materialized projection, dictionary-encoded grouping,
//! distinct and joins, radix-partitioned joins across batches, and exact result
//! preservation on larger inputs.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::fmt::Write as _;

use sqlson::{Engine, QueryResult, Value};

fn write_large_fixture(directory: &std::path::Path) {
    let mut sales = String::from("id,region,amount,units\n");
    for id in 1..=2_500 {
        let region = match id % 7 {
            0 => "north",
            1 => "south",
            2 => "east",
            3 => "west",
            4 => "north",
            5 => "south",
            _ => "central",
        };
        let units = id % 5;
        if id % 10 == 0 {
            let _ = writeln!(sales, "{id},{region},,{units}");
        } else {
            let _ = writeln!(sales, "{id},{region},{},{}", id % 97, units);
        }
    }
    std::fs::write(directory.join("sales.csv"), sales).unwrap();

    let mut regions = String::from("code,name\n");
    for (code, name) in [
        ("north", "North"),
        ("south", "South"),
        ("east", "East"),
        ("west", "West"),
    ] {
        let _ = writeln!(regions, "{code},{name}");
    }
    // Duplicate and unmatched right-side keys exercise radix build buckets and
    // full outer join padding.
    regions.push_str("north,North duplicate\n");
    regions.push_str("zzz,Missing\n");
    std::fs::write(directory.join("regions.csv"), regions).unwrap();
}

fn engine() -> (tempfile::TempDir, Engine) {
    let directory = tempfile::tempdir().unwrap();
    write_large_fixture(directory.path());
    let engine = Engine::open(directory.path()).unwrap();
    (directory, engine)
}

fn int(value: i64) -> Value {
    Value::Int64(value)
}

fn text(value: &str) -> Value {
    Value::Utf8(value.to_string())
}

fn rows(result: &QueryResult) -> Vec<Vec<Value>> {
    result.rows().collect()
}

#[test]
fn late_materialized_filter_projection_matches_across_batches() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT id, region FROM sales \
             WHERE amount IS NOT NULL AND amount > 90 AND units >= 2 \
             ORDER BY id",
        )
        .unwrap();
    let expected: Vec<Vec<Value>> = (1..=2_500i64)
        .filter(|id| id % 10 != 0 && id % 97 > 90 && id % 5 >= 2)
        .map(|id| {
            let region = match id % 7 {
                0 => "north",
                1 => "south",
                2 => "east",
                3 => "west",
                4 => "north",
                5 => "south",
                _ => "central",
            };
            vec![int(id), text(region)]
        })
        .collect();
    assert_eq!(rows(&result), expected);

    let empty = engine
        .query("SELECT id FROM sales WHERE amount > 1000 ORDER BY id")
        .unwrap();
    assert!(empty.rows().next().is_none());

    let literal = engine.query("SELECT id FROM sales WHERE false").unwrap();
    assert_eq!(literal.num_rows(), 0);
}

#[test]
fn dictionary_group_by_and_distinct_preserve_text_results() {
    let (_directory, engine) = engine();
    let grouped = engine
        .query(
            "SELECT region, count(*) AS n, sum(units) AS units \
             FROM sales GROUP BY region ORDER BY region",
        )
        .unwrap();
    let mut expected = Vec::new();
    for region in ["central", "east", "north", "south", "west"] {
        let ids: Vec<i64> = (1..=2_500i64)
            .filter(|id| {
                let candidate = match id % 7 {
                    0 | 4 => "north",
                    1 | 5 => "south",
                    2 => "east",
                    3 => "west",
                    _ => "central",
                };
                candidate == region
            })
            .collect();
        let units: i64 = ids.iter().map(|id| id % 5).sum();
        expected.push(vec![text(region), int(ids.len() as i64), int(units)]);
    }
    assert_eq!(rows(&grouped), expected);

    let distinct = engine
        .query("SELECT DISTINCT region FROM sales ORDER BY region")
        .unwrap();
    assert_eq!(
        rows(&distinct),
        vec![
            vec![text("central")],
            vec![text("east")],
            vec![text("north")],
            vec![text("south")],
            vec![text("west")],
        ]
    );
}

#[test]
fn radix_join_matches_duplicate_and_null_keys_in_order() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT s.id, r.name FROM sales s JOIN regions r \
             ON s.region = r.code WHERE s.id <= 14 ORDER BY s.id, r.name",
        )
        .unwrap();
    let join_rows = rows(&result);
    // id 1 -> south (South), id 2 -> east (East), id 3 -> west (West),
    // id 4 -> north with two matching build rows.
    assert_eq!(join_rows[0], vec![int(1), text("South")]);
    assert_eq!(join_rows[1], vec![int(2), text("East")]);
    assert_eq!(join_rows[2], vec![int(3), text("West")]);
    assert_eq!(join_rows[3], vec![int(4), text("North")]);
    assert_eq!(join_rows[4], vec![int(4), text("North duplicate")]);

    // Outer join preserves unmatched rows on both sides.
    let full = engine
        .query(
            "SELECT s.id, r.code FROM sales s FULL JOIN regions r \
             ON s.region = r.code \
             WHERE s.region = 'central' OR r.code = 'zzz' \
             ORDER BY s.id, r.code",
        )
        .unwrap();
    let full_rows = rows(&full);
    assert!(
        full_rows
            .iter()
            .any(|row| row[0] == Value::Null && row[1] == text("zzz"))
    );
    assert!(
        full_rows
            .iter()
            .any(|row| !row[0].is_null() && row[1].is_null())
    );
    assert!(
        full_rows
            .iter()
            .all(|row| row[0].is_null() || row[1].is_null())
    );

    // Null keys never match an equality join.
    let null_keys = engine
        .query("SELECT count(*) AS n FROM sales a JOIN sales b ON a.amount = b.amount WHERE a.amount IS NULL")
        .unwrap();
    assert_eq!(rows(&null_keys), vec![vec![int(0)]]);
}
