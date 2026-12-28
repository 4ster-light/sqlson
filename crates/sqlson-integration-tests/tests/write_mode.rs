//! End-to-end tests for write mode, persistence, recovery and snapshots.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use sqlson::{Engine, ExecutionResult, QueryResult, Value};

fn write_fixture(directory: &Path) {
    std::fs::write(
        directory.join("sales.csv"),
        "\
sale_id,region,product,amount,units,closed
1,north,widget,10.5,2,false
2,south,gizmo,7.0,1,true
3,north,thing,3.5,1,false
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

fn text(value: &str) -> Value {
    Value::Utf8(value.to_string())
}

fn decimal(value: &str) -> Value {
    Value::Decimal(sqlson::Decimal::parse(value).unwrap())
}

fn affected(engine: &Engine, sql: &str) -> usize {
    match engine.execute(sql).unwrap() {
        ExecutionResult::Write { rows_affected } => rows_affected,
        ExecutionResult::Query(_) => panic!("expected a write statement: {sql}"),
    }
}

fn count(engine: &Engine, table: &str) -> i64 {
    let result = engine
        .query(&format!("SELECT count(*) AS n FROM {table}"))
        .unwrap();
    match result.rows().next().and_then(|row| row.into_iter().next()) {
        Some(Value::Int64(value)) => value,
        other => panic!("unexpected count value {other:?}"),
    }
}

#[test]
fn create_table_as_persists_and_honors_if_not_exists() {
    let (directory, engine) = engine();

    assert_eq!(
        affected(
            &engine,
            "CREATE TABLE north_sales AS \
             SELECT sale_id, region, amount, closed FROM sales \
             WHERE region = 'north' ORDER BY sale_id"
        ),
        4
    );
    let result = engine
        .query("SELECT sale_id, region, amount, closed FROM north_sales ORDER BY sale_id")
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![
                int(1),
                text("north"),
                decimal("10.5"),
                Value::Boolean(false)
            ],
            vec![int(3), text("north"), decimal("3.5"), Value::Boolean(false)],
            vec![int(6), text("north"), decimal("8.0"), Value::Boolean(true)],
            vec![int(10), text("north"), Value::Null, Value::Boolean(false)],
        ]
    );
    let schema = engine.table_schema("north_sales").unwrap();
    assert_eq!(
        schema.field(0).and_then(|field| field.relation.clone()),
        Some("north_sales".to_string())
    );

    assert_eq!(
        affected(
            &engine,
            "CREATE TABLE IF NOT EXISTS north_sales AS SELECT 1 AS x FROM sales LIMIT 1"
        ),
        0
    );
    assert_eq!(count(&engine, "north_sales"), 4);

    let error = engine
        .execute("CREATE TABLE north_sales AS SELECT 1 AS x FROM sales LIMIT 1")
        .unwrap_err();
    assert!(error.to_string().contains("already exists"), "{error}");

    drop(engine);
    let reopened = Engine::open(directory.path()).unwrap();
    assert_eq!(count(&reopened, "north_sales"), 4);
    let result = reopened
        .query("SELECT sum(amount) AS total FROM north_sales")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![decimal("22.0")]]);
}

#[test]
fn create_table_schema_and_insert_forms_persist() {
    let (directory, engine) = engine();

    assert_eq!(
        affected(
            &engine,
            "CREATE TABLE people (id int64 NOT NULL, name utf8, score float64)"
        ),
        0
    );
    assert_eq!(
        affected(
            &engine,
            "INSERT INTO people VALUES (1, 'ada', 9.5), (2, upper('grace'), 10)"
        ),
        2
    );
    assert_eq!(
        affected(&engine, "INSERT INTO people (id, name) VALUES (3, 'linus')"),
        1
    );

    let error = engine
        .execute("INSERT INTO people VALUES (NULL, 'nope', 1.0)")
        .unwrap_err();
    assert!(error.to_string().contains("NOT NULL"), "{error}");

    assert_eq!(
        affected(
            &engine,
            "INSERT INTO people SELECT sale_id, region, CAST(amount AS float64) \
             FROM sales WHERE sale_id <= 2"
        ),
        2
    );

    let result = engine
        .query("SELECT id, name, score FROM people ORDER BY id, name")
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![int(1), text("ada"), float(9.5)],
            vec![int(1), text("north"), float(10.5)],
            vec![int(2), text("GRACE"), float(10.0)],
            vec![int(2), text("south"), float(7.0)],
            vec![int(3), text("linus"), Value::Null],
        ]
    );

    // INSERT ... SELECT reads the snapshot taken at statement start, so a
    // self-insert does not see its own new rows.
    assert_eq!(affected(&engine, "CREATE TABLE nums (n int64)"), 0);
    assert_eq!(affected(&engine, "INSERT INTO nums VALUES (1), (2)"), 2);
    assert_eq!(
        affected(&engine, "INSERT INTO nums SELECT n + 10 FROM nums"),
        2
    );
    let result = engine.query("SELECT n FROM nums ORDER BY n").unwrap();
    assert_eq!(
        rows(&result),
        vec![vec![int(1)], vec![int(2)], vec![int(11)], vec![int(12)]]
    );

    drop(engine);
    let reopened = Engine::open(directory.path()).unwrap();
    assert_eq!(count(&reopened, "people"), 5);
    assert_eq!(count(&reopened, "nums"), 4);
    let schema = reopened.table_schema("people").unwrap();
    assert_eq!(schema.field(0).map(|field| field.nullable), Some(false));
    assert_eq!(
        schema.field(2).map(|field| field.data_type),
        Some(sqlson::DataType::Float64)
    );
}

#[test]
fn insert_into_root_csv_table_overlays_and_persists() {
    let (directory, engine) = engine();
    let original = std::fs::read_to_string(directory.path().join("sales.csv")).unwrap();

    assert_eq!(
        affected(
            &engine,
            "INSERT INTO sales (sale_id, region, amount) VALUES (11, 'east', 1.25)"
        ),
        1
    );
    assert_eq!(count(&engine, "sales"), 11);
    assert_eq!(
        std::fs::read_to_string(directory.path().join("sales.csv")).unwrap(),
        original
    );

    drop(engine);
    let reopened = Engine::open(directory.path()).unwrap();
    assert_eq!(count(&reopened, "sales"), 11);
    let result = reopened
        .query("SELECT amount FROM sales WHERE sale_id = 11")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![decimal("1.25")]]);

    assert_eq!(
        affected(
            &reopened,
            "INSERT INTO sales (sale_id, region) VALUES (12, 'west')"
        ),
        1
    );
    drop(reopened);
    let reopened_again = Engine::open(directory.path()).unwrap();
    assert_eq!(count(&reopened_again, "sales"), 12);
    assert_eq!(
        std::fs::read_to_string(directory.path().join("sales.csv")).unwrap(),
        original
    );
}

#[test]
fn copy_from_and_copy_to_csv_round_trip() {
    let (directory, engine) = engine();
    let source_dir = tempfile::tempdir().unwrap();
    let source_path = source_dir.path().join("people.csv");
    std::fs::write(
        &source_path,
        "id,name,score\n1,ada,9.5\n2,\"grace, hopper\",\n3,linus,7\n",
    )
    .unwrap();
    let source_literal = source_path.to_str().unwrap().replace('\'', "''");

    assert_eq!(
        affected(&engine, &format!("COPY people FROM '{source_literal}'")),
        3
    );
    let result = engine
        .query("SELECT id, name, score FROM people ORDER BY id")
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![int(1), text("ada"), decimal("9.5")],
            vec![int(2), text("grace, hopper"), Value::Null],
            vec![int(3), text("linus"), decimal("7")],
        ]
    );

    let extra_path = source_dir.path().join("extra.csv");
    std::fs::write(&extra_path, "a;b\n4;ken\n").unwrap();
    let extra_literal = extra_path.to_str().unwrap().replace('\'', "''");
    assert_eq!(
        affected(
            &engine,
            &format!(
                "COPY people (id, name) FROM '{extra_literal}' \
                 WITH (FORMAT CSV, DELIMITER ';', HEADER true)"
            )
        ),
        1
    );

    let header_path = source_dir.path().join("names.csv");
    std::fs::write(&header_path, "name,score\nmargaret,8.5\n").unwrap();
    let header_literal = header_path.to_str().unwrap().replace('\'', "''");
    assert_eq!(
        affected(&engine, &format!("COPY people FROM '{header_literal}'")),
        1
    );
    let result = engine
        .query("SELECT id, name, score FROM people ORDER BY name")
        .unwrap();
    let values = rows(&result);
    assert!(values.contains(&vec![Value::Null, text("margaret"), decimal("8.5")]));
    assert!(values.contains(&vec![int(4), text("ken"), Value::Null]));

    drop(engine);
    let reopened = Engine::open(directory.path()).unwrap();
    assert_eq!(count(&reopened, "people"), 5);

    let export_path = source_dir.path().join("export.csv");
    let export_literal = export_path.to_str().unwrap().replace('\'', "''");
    assert_eq!(
        affected(&reopened, &format!("COPY people TO '{export_literal}'")),
        5
    );
    let exported = std::fs::read_to_string(&export_path).unwrap();
    assert!(exported.starts_with("id,name,score\n"), "{exported}");
    assert!(exported.contains("2,\"grace, hopper\",\n"), "{exported}");

    let subset_path = source_dir.path().join("subset.csv");
    let subset_literal = subset_path.to_str().unwrap().replace('\'', "''");
    assert_eq!(
        affected(
            &reopened,
            &format!(
                "COPY (SELECT id, name FROM people WHERE id <= 2 ORDER BY id) \
                 TO '{subset_literal}' WITH (HEADER false)"
            )
        ),
        2
    );
    assert_eq!(
        std::fs::read_to_string(&subset_path).unwrap(),
        "1,ada\n2,\"grace, hopper\"\n"
    );

    let semicolon_path = source_dir.path().join("semi.csv");
    let semicolon_literal = semicolon_path.to_str().unwrap().replace('\'', "''");
    assert_eq!(
        affected(
            &reopened,
            &format!("COPY regions TO '{semicolon_literal}' WITH (DELIMITER ';', HEADER false)")
        ),
        4
    );
    let semi = std::fs::read_to_string(&semicolon_path).unwrap();
    assert!(semi.starts_with("north;North\n"), "{semi}");

    let headerless_error = reopened
        .execute(&format!(
            "COPY missing FROM '{source_literal}' WITH (HEADER false)"
        ))
        .unwrap_err();
    assert!(
        headerless_error.to_string().contains("headerless"),
        "{headerless_error}"
    );

    let missing_export = source_dir.path().join("missing.csv");
    let _ = std::fs::remove_file(&missing_export);
    let missing_literal = missing_export.to_str().unwrap().replace('\'', "''");
    let error = reopened
        .execute(&format!(
            "COPY (SELECT * FROM missing) TO '{missing_literal}'"
        ))
        .unwrap_err();
    assert!(error.to_string().contains("unknown table"), "{error}");
    assert!(!missing_export.exists());
}

#[test]
fn drop_table_is_durable_and_snapshots_keep_old_table() {
    let (directory, engine) = engine();
    assert_eq!(
        affected(
            &engine,
            "CREATE TABLE t AS SELECT sale_id FROM sales LIMIT 2"
        ),
        2
    );
    let snapshot = engine.snapshot().unwrap();
    let snapshot_version = snapshot.version();
    assert!(snapshot_version > 0);

    assert_eq!(affected(&engine, "DROP TABLE t"), 0);
    assert!(engine.query("SELECT * FROM t").is_err());
    assert_eq!(
        rows(
            &snapshot
                .query("SELECT sale_id FROM t ORDER BY sale_id")
                .unwrap()
        ),
        vec![vec![int(1)], vec![int(2)]]
    );
    assert!(snapshot.query("DROP TABLE sales").is_err());

    assert_eq!(affected(&engine, "DROP TABLE IF EXISTS t"), 0);
    assert!(engine.execute("DROP TABLE t").is_err());

    drop(engine);
    let reopened = Engine::open(directory.path()).unwrap();
    assert!(reopened.query("SELECT * FROM t").is_err());
    assert_eq!(
        count(&reopened, "sales"),
        10,
        "dropping an unrelated table must not affect root CSV tables"
    );

    // Dropping a root CSV table is shadowed durably by the WAL.
    assert_eq!(affected(&reopened, "DROP TABLE regions"), 0);
    assert!(reopened.query("SELECT * FROM regions").is_err());
    drop(reopened);
    let reopened_again = Engine::open(directory.path()).unwrap();
    assert!(reopened_again.query("SELECT * FROM regions").is_err());

    // Recreating a dropped base table shadows the root CSV again.
    assert_eq!(
        affected(
            &reopened_again,
            "CREATE TABLE regions AS SELECT 'north' AS code, 'North' AS name FROM sales LIMIT 1"
        ),
        1
    );
    drop(reopened_again);
    let reopened_final = Engine::open(directory.path()).unwrap();
    assert_eq!(count(&reopened_final, "regions"), 1);
}

#[test]
fn interrupted_wal_tail_and_temp_files_are_recovered() {
    let (directory, engine) = engine();
    assert_eq!(
        affected(&engine, "CREATE TABLE events (id int64, note utf8)"),
        0
    );
    assert_eq!(
        affected(
            &engine,
            "INSERT INTO events VALUES (1, 'first'), (2, 'second')"
        ),
        2
    );
    drop(engine);

    let wal_path = directory.path().join(".sqlson").join("wal.log");
    let mut wal = std::fs::read(&wal_path).unwrap();
    wal.extend_from_slice(b"SQLSON_WAL_V1\t999\t0000000000000000\tdeadbeef");
    std::fs::write(&wal_path, &wal).unwrap();
    std::fs::write(
        directory
            .path()
            .join(".sqlson")
            .join("tables")
            .join("fake.tbl.tmp-1-2"),
        b"interrupted checkpoint",
    )
    .unwrap();

    let reopened = Engine::open(directory.path()).unwrap();
    assert_eq!(count(&reopened, "events"), 2);
    assert!(
        reopened
            .table_names()
            .unwrap()
            .iter()
            .all(|name| name != "fake")
    );
    assert_eq!(
        affected(&reopened, "INSERT INTO events VALUES (3, 'third')"),
        1
    );
    drop(reopened);

    let reopened_again = Engine::open(directory.path()).unwrap();
    assert_eq!(count(&reopened_again, "events"), 3);

    // Remove the checkpoints to simulate a crash after WAL commit but before
    // the next table checkpoint; recovery must replay the whole WAL.
    let tables_dir = directory.path().join(".sqlson").join("tables");
    for entry in std::fs::read_dir(&tables_dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().and_then(|extension| extension.to_str()) == Some("tbl") {
            std::fs::remove_file(path).unwrap();
        }
    }
    drop(reopened_again);
    let replayed = Engine::open(directory.path()).unwrap();
    assert_eq!(count(&replayed, "events"), 3);
    let result = replayed
        .query("SELECT id, note FROM events ORDER BY id")
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![int(1), text("first")],
            vec![int(2), text("second")],
            vec![int(3), text("third")],
        ]
    );
}

#[test]
fn stale_checkpoint_replays_only_newer_wal_records() {
    let (directory, engine) = engine();
    assert_eq!(affected(&engine, "CREATE TABLE log (id int64)"), 0);
    assert_eq!(affected(&engine, "INSERT INTO log VALUES (1)"), 1);

    let tables_dir = directory.path().join(".sqlson").join("tables");
    let checkpoint = std::fs::read_dir(&tables_dir)
        .unwrap()
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .find(|path| path.extension().and_then(|extension| extension.to_str()) == Some("tbl"))
        .unwrap();
    let old_checkpoint = std::fs::read(&checkpoint).unwrap();

    assert_eq!(affected(&engine, "INSERT INTO log VALUES (2)"), 1);
    assert_eq!(affected(&engine, "INSERT INTO log VALUES (3)"), 1);
    drop(engine);

    // Restore the older checkpoint: recovery must skip records already in it
    // and replay only the later inserts without duplicating row 1.
    std::fs::write(&checkpoint, old_checkpoint).unwrap();
    let reopened = Engine::open(directory.path()).unwrap();
    let result = reopened.query("SELECT id FROM log ORDER BY id").unwrap();
    assert_eq!(
        rows(&result),
        vec![vec![int(1)], vec![int(2)], vec![int(3)]]
    );
}

#[test]
fn explicit_and_concurrent_snapshots_are_consistent() {
    let (_directory, engine) = engine();
    assert_eq!(affected(&engine, "CREATE TABLE items (id int64)"), 0);
    let empty = engine.snapshot().unwrap();
    assert_eq!(
        rows(&empty.query("SELECT count(*) AS n FROM items").unwrap()),
        vec![vec![int(0)]]
    );

    assert_eq!(
        affected(&engine, "INSERT INTO items VALUES (1), (2), (3)"),
        3
    );
    assert_eq!(
        rows(&empty.query("SELECT count(*) AS n FROM items").unwrap()),
        vec![vec![int(0)]]
    );
    assert_eq!(count(&engine, "items"), 3);
    assert!(empty.version() < engine.snapshot().unwrap().version());

    let after_insert = engine.snapshot().unwrap();
    assert_eq!(affected(&engine, "DROP TABLE items"), 0);
    assert_eq!(
        rows(
            &after_insert
                .query("SELECT id FROM items ORDER BY id")
                .unwrap()
        ),
        vec![vec![int(1)], vec![int(2)], vec![int(3)]]
    );
    assert!(engine.query("SELECT * FROM items").is_err());

    // Concurrent readers while one writer appends atomic batches of 50 rows.
    assert_eq!(affected(&engine, "CREATE TABLE concurrent (n int64)"), 0);
    let engine = Arc::new(engine);
    let barrier = Arc::new(Barrier::new(3));
    let done = Arc::new(AtomicBool::new(false));
    let mut readers = Vec::new();
    for _ in 0..2 {
        let engine = Arc::clone(&engine);
        let barrier = Arc::clone(&barrier);
        let done = Arc::clone(&done);
        readers.push(thread::spawn(move || {
            barrier.wait();
            let mut observed = 0i64;
            while !done.load(Ordering::SeqCst) {
                let values: Vec<String> = (0..50)
                    .map(|offset| (observed + offset).to_string())
                    .collect();
                let result = engine
                    .query("SELECT count(*) AS n FROM concurrent")
                    .unwrap();
                let value = match result.rows().next().and_then(|row| row.into_iter().next()) {
                    Some(Value::Int64(value)) => value,
                    other => panic!("unexpected count {other:?}"),
                };
                assert_eq!(value % 50, 0, "saw a partial batch: {value}");
                assert!(
                    value >= observed,
                    "snapshot went backwards: {value} < {observed}"
                );
                assert!(value <= 400, "too many rows: {value}");
                observed = value;
                let _ = values;
            }
        }));
    }

    barrier.wait();
    for batch in 0..8 {
        let base = batch * 50;
        let values: Vec<String> = (0..50)
            .map(|offset| format!("({})", base + offset))
            .collect();
        let sql = format!("INSERT INTO concurrent VALUES {}", values.join(", "));
        assert_eq!(affected(&engine, &sql), 50);
        thread::sleep(Duration::from_millis(1));
    }
    done.store(true, Ordering::SeqCst);
    for reader in readers {
        reader.join().unwrap();
    }
    assert_eq!(count(&engine, "concurrent"), 400);
}

#[test]
fn write_statements_combine_with_ctes_subqueries_and_decimals() {
    let (directory, engine) = engine();

    assert_eq!(
        affected(
            &engine,
            "CREATE TABLE above_avg AS \
             WITH priced AS (SELECT sale_id, region, amount FROM sales WHERE amount IS NOT NULL) \
             SELECT sale_id, region, amount FROM priced \
             WHERE amount > (SELECT avg(amount) FROM sales) ORDER BY sale_id"
        ),
        3
    );
    assert_eq!(
        affected(
            &engine,
            "INSERT INTO above_avg \
             WITH extra AS (SELECT 11 AS sale_id, 'east' AS region, 1.25 AS amount FROM regions LIMIT 1) \
             SELECT sale_id, region, amount FROM extra"
        ),
        1
    );
    assert_eq!(
        affected(
            &engine,
            "INSERT INTO above_avg VALUES \
             (12, 'west', (SELECT max(amount) FROM above_avg))"
        ),
        1
    );

    let result = engine
        .query("SELECT sale_id, region, amount FROM above_avg WHERE sale_id >= 11 ORDER BY sale_id")
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![int(11), text("east"), decimal("1.25")],
            vec![int(12), text("west"), decimal("31.0")],
        ]
    );

    drop(engine);
    let reopened = Engine::open(directory.path()).unwrap();
    let result = reopened
        .query("SELECT amount FROM above_avg WHERE sale_id = 11")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![decimal("1.25")]]);

    let export_dir = tempfile::tempdir().unwrap();
    let export_path = export_dir.path().join("above.csv");
    let literal = export_path.to_str().unwrap().replace('\'', "''");
    assert_eq!(
        affected(
            &reopened,
            &format!(
                "COPY (WITH high AS (SELECT sale_id, amount FROM above_avg WHERE sale_id >= 11) \
                 SELECT sale_id, amount FROM high ORDER BY sale_id) \
                 TO '{literal}' WITH (HEADER false)"
            )
        ),
        2
    );
    assert_eq!(
        std::fs::read_to_string(&export_path).unwrap(),
        "11,1.25\n12,31.0\n"
    );
}

#[test]
fn written_table_pushdown_and_statistics_span_multiple_pages() {
    let (directory, engine) = engine();
    assert_eq!(
        affected(&engine, "CREATE TABLE numbers (n int64, label utf8)"),
        0
    );
    for start in [0, 400, 800] {
        let mut insert = String::from("INSERT INTO numbers VALUES ");
        for value in start..start + 400 {
            if value > start {
                insert.push_str(", ");
            }
            let label = if value % 2 == 0 { "even" } else { "odd" };
            insert.push_str(&format!("({value}, '{label}')"));
        }
        assert_eq!(affected(&engine, &insert), 400);
    }

    let result = engine
        .query("SELECT count(*) AS n FROM numbers WHERE n >= 1000")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(200)]]);

    let result = engine
        .query("SELECT n FROM numbers WHERE label = 'even' AND n >= 1190 ORDER BY n LIMIT 3")
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![vec![int(1190)], vec![int(1192)], vec![int(1194)]]
    );

    let result = engine
        .query("SELECT n FROM numbers WHERE n >= 1198")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(1198)], vec![int(1199)]]);

    let result = engine.query("SELECT n FROM numbers WHERE n < 0").unwrap();
    assert!(rows(&result).is_empty());

    drop(engine);
    let reopened = Engine::open(directory.path()).unwrap();
    assert_eq!(count(&reopened, "numbers"), 1200);
}

#[test]
fn write_overlay_works_with_gzip_multipart_and_headerless_csv() {
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write;

    let directory = tempfile::tempdir().unwrap();
    let events = directory.path().join("events");
    std::fs::create_dir(&events).unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(b"1,north\n2,south\n").unwrap();
    std::fs::write(events.join("part-a.csv.gz"), encoder.finish().unwrap()).unwrap();
    std::fs::write(events.join("part-b.csv"), "3,east\n").unwrap();

    let options = sqlson::CsvOptions::default()
        .with_header(false)
        .with_read_mode(sqlson::ReadMode::Buffered);
    let engine = Engine::open_with(directory.path(), options.clone()).unwrap();
    assert_eq!(
        affected(
            &engine,
            "INSERT INTO events (column1, column2) VALUES (4, 'west')"
        ),
        1
    );
    let result = engine
        .query("SELECT column1, column2 FROM events ORDER BY column1")
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![int(1), text("north")],
            vec![int(2), text("south")],
            vec![int(3), text("east")],
            vec![int(4), text("west")],
        ]
    );

    drop(engine);
    let reopened = Engine::open_with(directory.path(), options).unwrap();
    assert_eq!(count(&reopened, "events"), 4);
    let result = reopened
        .query("SELECT column2 FROM events WHERE column1 = 4")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![text("west")]]);
}

#[test]
fn copy_policy_restricts_filesystem_access() {
    let directory = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("sales.csv"), "id\n1\n2\n").unwrap();

    let disabled = Engine::open(directory.path())
        .unwrap()
        .with_copy_policy(sqlson::CopyPolicy::Disabled);
    let inside_out = directory.path().join("out.csv");
    let err = disabled
        .execute(&format!("COPY sales TO '{}'", inside_out.display()))
        .unwrap_err();
    assert!(err.to_string().contains("disabled"), "{err}");

    let confined =
        Engine::open(directory.path())
            .unwrap()
            .with_copy_policy(sqlson::CopyPolicy::ConfinedTo(
                directory.path().to_path_buf(),
            ));
    let outside_out = outside.path().join("escape.csv");
    let err = confined
        .execute(&format!("COPY sales TO '{}'", outside_out.display()))
        .unwrap_err();
    assert!(err.to_string().contains("escapes"), "{err}");
    assert!(!outside_out.exists());

    confined
        .execute(&format!("COPY sales TO '{}'", inside_out.display()))
        .unwrap();
    assert!(inside_out.exists());
}
