//! End-to-end tests for Milestone 0.9: zero-dependency `DATE` and `TIMESTAMP`,
//! ISO-8601 CSV inference, literals, casts, comparisons, arithmetic,
//! `date_trunc`, `extract`, pushdown, write-mode durability, and parallel parity.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::fs;

use sqlson::{CsvOptions, DataType, Date, Engine, Timestamp, Value};
use tempfile::TempDir;

fn make_engine() -> (TempDir, Engine) {
    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("events.csv"),
        "id,date,timestamp,label\n\
         1,2024-02-29,2024-02-29T14:35:42.5Z,leap\n\
         2,2024-03-01,2024-03-01 00:00:00,march\n\
         3,1969-12-31,1969-12-31T23:59:59.999999Z,pre\n\
         4,,,empty\n\
         5,2024-05-15,2024-05-15 09:10:11,may\n",
    )
    .unwrap();
    fs::write(
        dir.path().join("dates_only.csv"),
        "id,d\n1,2024-02-29\n2,2024-03-01\n3,2024-05-15\n",
    )
    .unwrap();
    let engine = Engine::open(dir.path()).unwrap();
    (dir, engine)
}

fn rows(engine: &Engine, sql: &str) -> Vec<Vec<Value>> {
    engine.query(sql).unwrap().rows().collect()
}

fn d(text: &str) -> Value {
    Value::Date(Date::parse(text).unwrap())
}

fn ts(text: &str) -> Value {
    Value::Timestamp(Timestamp::parse(text).unwrap())
}

fn i(v: i64) -> Value {
    Value::Int64(v)
}

fn n() -> Value {
    Value::Null
}

#[test]
fn infers_temporal_columns_and_supports_utf8_override() {
    let (dir, engine) = make_engine();
    let schema = engine.table_schema("events").unwrap();
    assert_eq!(schema.field(1).unwrap().data_type, DataType::Date);
    assert_eq!(schema.field(2).unwrap().data_type, DataType::Timestamp);

    // Override back to utf8 when desired.
    let mut options = CsvOptions::default();
    options.overrides.insert("events", "date", DataType::Utf8);
    let overridden = Engine::open_with(dir.path(), options).unwrap();
    assert_eq!(
        overridden
            .table_schema("events")
            .unwrap()
            .field(1)
            .unwrap()
            .data_type,
        DataType::Utf8
    );

    // Mixed DATE and TIMESTAMP promotes to TIMESTAMP; mixed DATE and Utf8 promotes to Utf8.
    fs::write(
        dir.path().join("mixed.csv"),
        "a,b\n2024-01-01,2024-01-01\n2024-01-01 12:00:00,hello\n",
    )
    .unwrap();
    let reopened = Engine::open(dir.path()).unwrap();
    let mixed = reopened.table_schema("mixed").unwrap();
    assert_eq!(mixed.field(0).unwrap().data_type, DataType::Timestamp);
    assert_eq!(mixed.field(1).unwrap().data_type, DataType::Utf8);
}

#[test]
fn literals_casts_comparisons_and_unquoted_column_names() {
    let (_dir, engine) = make_engine();

    assert_eq!(
        rows(
            &engine,
            "SELECT id, date, timestamp FROM events WHERE date >= DATE '2024-02-29' ORDER BY date, id",
        ),
        vec![
            vec![i(1), d("2024-02-29"), ts("2024-02-29 14:35:42.5")],
            vec![i(2), d("2024-03-01"), ts("2024-03-01 00:00:00")],
            vec![i(5), d("2024-05-15"), ts("2024-05-15 09:10:11")],
        ]
    );

    assert_eq!(
        rows(
            &engine,
            "SELECT CAST(DATE '2024-01-02' AS timestamp),
                    CAST(TIMESTAMP '2024-01-02 15:30:00' AS date),
                    CAST(DATE '2024-01-02' AS utf8),
                    CAST('2024-01-02' AS date),
                    CAST('2024-01-02T15:30:00Z' AS timestamp)",
        ),
        vec![vec![
            ts("2024-01-02 00:00:00"),
            d("2024-01-02"),
            Value::Utf8("2024-01-02".to_string()),
            d("2024-01-02"),
            ts("2024-01-02 15:30:00"),
        ]]
    );

    assert!(
        engine
            .query("SELECT CAST(DATE '2024-01-01' AS int64)")
            .is_err()
    );
    assert!(engine.query("SELECT CAST(123 AS date)").is_err());
    assert!(engine.query("SELECT CAST(true AS timestamp)").is_err());
}

#[test]
fn arithmetic_date_trunc_extract_and_cross_type_joins() {
    let (_dir, engine) = make_engine();

    assert_eq!(
        rows(
            &engine,
            "SELECT DATE '2024-02-29' + 1,
                    1 + DATE '2024-02-29',
                    DATE '2024-03-01' - 1,
                    DATE '2024-03-01' - DATE '2024-02-28',
                    date_trunc('month', DATE '2024-05-15'),
                    date_trunc('week', DATE '2024-05-15'),
                    date_trunc('hour', TIMESTAMP '2024-02-29 14:35:42.5'),
                    EXTRACT(year FROM TIMESTAMP '1969-12-31 23:59:59.999999'),
                    EXTRACT(month FROM DATE '2024-05-15'),
                    EXTRACT(hour FROM TIMESTAMP '1969-12-31 23:59:59.999999'),
                    date_part('dow', DATE '1970-01-01')",
        ),
        vec![vec![
            d("2024-03-01"),
            d("2024-03-01"),
            d("2024-02-29"),
            i(2),
            d("2024-05-01"),
            d("2024-05-13"),
            ts("2024-02-29 14:00:00"),
            i(1969),
            i(5),
            i(23),
            i(4),
        ]]
    );

    // Date = Timestamp join matches midnight timestamps exactly.
    assert_eq!(
        rows(
            &engine,
            "SELECT e.id, o.id FROM events e JOIN dates_only o ON e.timestamp = o.d ORDER BY e.id",
        ),
        vec![vec![i(2), i(2)]]
    );

    // Invalid temporal arithmetic rejected.
    assert!(engine.query("SELECT DATE '2024-01-01' * 2").is_err());
    assert!(
        engine
            .query("SELECT DATE '2024-01-01' + DATE '2024-01-02'")
            .is_err()
    );
    assert!(
        engine
            .query("SELECT TIMESTAMP '2024-01-01 00:00:00' + 1")
            .is_err()
    );
}

#[test]
fn persists_temporal_tables_across_reopen_and_copy() {
    let dir = TempDir::new().unwrap();
    let export_path = dir.path().join("exported.csv");
    {
        let engine = Engine::open(dir.path()).unwrap();
        engine
            .execute("CREATE TABLE log (id int64, d date, ts timestamp)")
            .unwrap();
        engine
            .execute(
                "INSERT INTO log VALUES \
                 (1, DATE '2024-02-29', TIMESTAMP '2024-02-29T12:34:56.789Z'), \
                 (2, DATE '1969-12-31', TIMESTAMP '1969-12-31T23:59:59.5Z'), \
                 (3, NULL, NULL)",
            )
            .unwrap();
        engine
            .execute(&format!(
                "COPY log TO '{}'",
                export_path.to_string_lossy().replace('\'', "''")
            ))
            .unwrap();
    }

    let reopened = Engine::open(dir.path()).unwrap();
    assert_eq!(
        rows(&reopened, "SELECT id, d, ts FROM log ORDER BY id"),
        vec![
            vec![i(1), d("2024-02-29"), ts("2024-02-29 12:34:56.789")],
            vec![i(2), d("1969-12-31"), ts("1969-12-31 23:59:59.5")],
            vec![i(3), n(), n()],
        ]
    );
    assert_eq!(
        rows(&reopened, "SELECT min(d), max(d) FROM log"),
        vec![vec![d("1969-12-31"), d("2024-02-29")]]
    );
    let exported = fs::read_to_string(&export_path).unwrap();
    assert!(exported.contains("2024-02-29"), "{exported}");
    assert!(exported.contains("2024-02-29 12:34:56.789"), "{exported}");
}

#[test]
fn pushdown_and_parallel_parity_for_temporal_data() {
    let dir = TempDir::new().unwrap();
    let mut csv = String::from("id,d,ts\n");
    let start = Date::parse("2020-01-01").unwrap();
    for id in 0..20_000i64 {
        let day = start.checked_add_days(id % 1000).unwrap();
        csv.push_str(&format!("{id},{day},{day} 12:00:00\n"));
    }
    fs::write(dir.path().join("t.csv"), csv).unwrap();

    let serial = Engine::open(dir.path()).unwrap().with_workers(1);
    let parallel = Engine::open(dir.path()).unwrap().with_workers(4);

    let queries = [
        "SELECT count(*) FROM t WHERE d BETWEEN DATE '2021-01-01' AND DATE '2021-12-31'",
        "SELECT date_trunc('month', d) AS m, count(*) FROM t GROUP BY date_trunc('month', d) ORDER BY m",
        "SELECT id, d FROM t WHERE d > DATE '2022-09-20' ORDER BY d, id LIMIT 10",
    ];
    for sql in queries {
        assert_eq!(
            rows(&serial, sql),
            rows(&parallel, sql),
            "mismatch for {sql}"
        );
    }
}
