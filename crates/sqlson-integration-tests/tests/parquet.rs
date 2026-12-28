//! End-to-end queries against generated Parquet fixtures.
//!
//! The fixtures mirror the CSV smoke data so the same SQL queries can be run
//! against both catalogs and compared directly.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use parquet::arrow::ArrowWriter;
use sqlson::{Engine, QueryResult, Value};
use sqlson_types::DataType;

fn write_sales_parquet(path: &Path) {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("sale_id", ArrowDataType::Int64, false),
        ArrowField::new("region", ArrowDataType::Utf8, false),
        ArrowField::new("product", ArrowDataType::Utf8, true),
        ArrowField::new("amount", ArrowDataType::Float64, true),
        ArrowField::new("units", ArrowDataType::Int64, false),
        ArrowField::new("closed", ArrowDataType::Boolean, false),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![1_i64, 2, 3, 4, 5, 6, 7, 8, 9, 10])),
        Arc::new(StringArray::from(vec![
            "north", "south", "north", "east", "south", "north", "west", "east", "nowhere", "north",
        ])),
        Arc::new(StringArray::from(vec![
            "widget", "gizmo", "widget", "gizmo", "widget", "gizmo", "widget", "widget", "gizmo",
            "thing",
        ])),
        Arc::new(Float64Array::from(vec![
            Some(10.5),
            Some(7.0),
            Some(3.5),
            Some(22.0),
            Some(15.25),
            Some(8.0),
            Some(4.75),
            Some(31.0),
            Some(2.0),
            None,
        ])),
        Arc::new(Int64Array::from(vec![2_i64, 1, 1, 4, 3, 2, 1, 5, 1, 1])),
        Arc::new(BooleanArray::from(vec![
            false, true, false, true, false, true, false, true, false, false,
        ])),
    ];
    write_parquet(path, schema, columns);
}

fn write_regions_parquet(path: &Path) {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("code", ArrowDataType::Utf8, false),
        ArrowField::new("name", ArrowDataType::Utf8, true),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec!["north", "south", "east", "west"])),
        Arc::new(StringArray::from(vec![
            Some("North"),
            Some("South"),
            Some("East"),
            Some("West"),
        ])),
    ];
    write_parquet(path, schema, columns);
}

fn write_parquet(path: &Path, schema: Arc<ArrowSchema>, columns: Vec<ArrayRef>) {
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
    let file = File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn write_csv_fixture(directory: &Path) {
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

fn write_parquet_fixture(directory: &Path) {
    write_sales_parquet(&directory.join("sales.parquet"));
    write_regions_parquet(&directory.join("regions.parquet"));
}

fn rows(result: &QueryResult) -> Vec<Vec<Value>> {
    result.rows().collect()
}

fn text(value: &str) -> Value {
    Value::Utf8(value.to_string())
}

#[test]
fn reads_parquet_tables_and_schema_metadata() {
    let directory = tempfile::tempdir().unwrap();
    write_parquet_fixture(directory.path());
    std::fs::write(directory.path().join("notes.txt"), "ignored").unwrap();

    let engine = Engine::open_parquet(directory.path()).unwrap();
    assert_eq!(
        engine.table_names().unwrap(),
        vec!["regions".to_string(), "sales".to_string()]
    );

    let schema = engine.table_schema("sales").unwrap();
    let field_summary: Vec<(Option<&str>, &str, DataType, bool)> = schema
        .fields()
        .iter()
        .map(|field| {
            (
                field.relation.as_deref(),
                field.name.as_str(),
                field.data_type,
                field.nullable,
            )
        })
        .collect();
    assert_eq!(
        field_summary,
        vec![
            (Some("sales"), "sale_id", DataType::Int64, false),
            (Some("sales"), "region", DataType::Utf8, false),
            (Some("sales"), "product", DataType::Utf8, true),
            (Some("sales"), "amount", DataType::Float64, true),
            (Some("sales"), "units", DataType::Int64, false),
            (Some("sales"), "closed", DataType::Boolean, false),
        ]
    );
    assert!(
        engine
            .table_schema("missing")
            .unwrap_err()
            .to_string()
            .contains("unknown table 'missing'")
    );
}

#[test]
fn same_sql_smoke_suite_matches_csv() {
    let csv_directory = tempfile::tempdir().unwrap();
    let parquet_directory = tempfile::tempdir().unwrap();
    write_csv_fixture(csv_directory.path());
    write_parquet_fixture(parquet_directory.path());

    // Fixed-point text in the CSV fixture infers as `decimal`, while the
    // Parquet fixture stores `amount` as `float64`; override the CSV column so
    // the shared SQL smoke suite compares identical column types.
    let mut options = sqlson::CsvOptions::default();
    options
        .overrides
        .insert("sales", "amount", DataType::Float64);
    let csv_engine = Engine::open_with(csv_directory.path(), options).unwrap();
    let parquet_engine = Engine::open_parquet(parquet_directory.path()).unwrap();

    let queries = [
        "SELECT sale_id, region, amount FROM sales \
         WHERE amount > 8 ORDER BY amount DESC LIMIT 3",
        "SELECT region, count(*) AS n, sum(amount) AS total, avg(amount) AS mean \
         FROM sales GROUP BY region ORDER BY region",
        "SELECT count(*) AS all_rows, count(amount) AS with_amount FROM sales",
        "SELECT sale_id, region FROM sales WHERE amount IS NULL",
        "SELECT s.region, r.name, count(*) AS n, sum(s.amount) AS total \
         FROM sales s JOIN regions r ON s.region = r.code \
         GROUP BY s.region, r.name ORDER BY s.region",
        "SELECT DISTINCT product FROM sales ORDER BY product",
        "SELECT sale_id, upper(region) AS up, round(coalesce(amount, 0)) AS rounded \
         FROM sales WHERE sale_id = 1 OR sale_id = 10 ORDER BY sale_id",
    ];

    for sql in queries {
        let csv_result = csv_engine.query(sql).unwrap_or_else(|error| {
            panic!("CSV query failed: {sql}\n{error}");
        });
        let parquet_result = parquet_engine.query(sql).unwrap_or_else(|error| {
            panic!("Parquet query failed: {sql}\n{error}");
        });
        assert_eq!(
            parquet_result.headers(),
            csv_result.headers(),
            "headers differ for: {sql}"
        );
        assert_eq!(
            rows(&parquet_result),
            rows(&csv_result),
            "rows differ for: {sql}"
        );
    }

    let result = parquet_engine
        .query("SELECT sale_id, amount FROM sales WHERE amount IS NULL")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![Value::Int64(10), Value::Null]]);

    let result = parquet_engine
        .query("SELECT region, count(*) AS n FROM sales GROUP BY region ORDER BY region")
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![text("east"), Value::Int64(2)],
            vec![text("north"), Value::Int64(4)],
            vec![text("nowhere"), Value::Int64(1)],
            vec![text("south"), Value::Int64(2)],
            vec![text("west"), Value::Int64(1)],
        ]
    );
}

#[test]
fn shared_sql_suite_matches_csv_for_decimal_date_and_timestamp() {
    use arrow_array::{Date32Array, Decimal128Array, TimestampMicrosecondArray};
    use arrow_schema::TimeUnit;
    use sqlson::{Date, Decimal, Timestamp};

    let csv_dir = tempfile::tempdir().unwrap();
    let pq_dir = tempfile::tempdir().unwrap();
    std::fs::write(
        csv_dir.path().join("events.csv"),
        "\
id,price,day,ts
1,10.50,2024-01-15,2024-01-15 09:30:00
2,25.25,2024-02-29,2024-02-29 23:59:59.500000
3,,1969-12-31,1969-12-31 12:00:00
4,5.00,2024-01-15,2024-01-15 14:15:00
",
    )
    .unwrap();

    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Int64, true),
        ArrowField::new("price", ArrowDataType::Decimal128(18, 2), true),
        ArrowField::new("day", ArrowDataType::Date32, true),
        ArrowField::new(
            "ts",
            ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        ),
    ]));
    write_parquet(
        &pq_dir.path().join("events.parquet"),
        schema,
        vec![
            Arc::new(Int64Array::from(vec![
                Some(1_i64),
                Some(2),
                Some(3),
                Some(4),
            ])),
            Arc::new(
                Decimal128Array::from(vec![Some(1050_i128), Some(2525), None, Some(500)])
                    .with_precision_and_scale(18, 2)
                    .unwrap(),
            ),
            Arc::new(Date32Array::from(vec![
                Some(Date::from_ymd(2024, 1, 15).unwrap().days()),
                Some(Date::from_ymd(2024, 2, 29).unwrap().days()),
                Some(Date::from_ymd(1969, 12, 31).unwrap().days()),
                Some(Date::from_ymd(2024, 1, 15).unwrap().days()),
            ])),
            Arc::new(TimestampMicrosecondArray::from(vec![
                Some(
                    Timestamp::from_ymdhms_micros(2024, 1, 15, 9, 30, 0, 0)
                        .unwrap()
                        .micros(),
                ),
                Some(
                    Timestamp::from_ymdhms_micros(2024, 2, 29, 23, 59, 59, 500_000)
                        .unwrap()
                        .micros(),
                ),
                Some(
                    Timestamp::from_ymdhms_micros(1969, 12, 31, 12, 0, 0, 0)
                        .unwrap()
                        .micros(),
                ),
                Some(
                    Timestamp::from_ymdhms_micros(2024, 1, 15, 14, 15, 0, 0)
                        .unwrap()
                        .micros(),
                ),
            ])),
        ],
    );

    let csv_engine = Engine::open(csv_dir.path()).unwrap();
    let pq_engine = Engine::open_parquet(pq_dir.path()).unwrap();

    let queries = [
        "SELECT id, price, day, ts FROM events WHERE price >= 10.50 ORDER BY id",
        "SELECT day, count(*) AS n, sum(price) AS total FROM events GROUP BY day ORDER BY day",
        "SELECT id, extract(year FROM day) AS y, date_trunc('month', ts) AS m FROM events ORDER BY id",
        "SELECT id FROM events WHERE day < DATE '2000-01-01'",
    ];
    for sql in queries {
        let csv_res = csv_engine.query(sql).unwrap();
        let pq_res = pq_engine.query(sql).unwrap();
        assert_eq!(rows(&pq_res), rows(&csv_res), "rows differ for: {sql}");
    }
    let check = pq_engine
        .query("SELECT price FROM events WHERE id = 1")
        .unwrap();
    assert_eq!(
        rows(&check),
        vec![vec![Value::Decimal(Decimal::parse("10.50").unwrap())]]
    );
}

#[test]
fn parquet_row_group_pruning_parallel_parity_and_join_stats() {
    use parquet::file::properties::WriterProperties;

    let directory = tempfile::tempdir().unwrap();
    let big_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("k", ArrowDataType::Int64, false),
        ArrowField::new("v", ArrowDataType::Int64, false),
    ]));
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(10))
        .build();
    let file = File::create(directory.path().join("big.parquet")).unwrap();
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&big_schema), Some(props)).unwrap();
    let ks: Vec<i64> = (0..100).collect();
    let vs: Vec<i64> = (0..100).map(|x| x * 3).collect();
    let batch = RecordBatch::try_new(
        big_schema,
        vec![
            Arc::new(Int64Array::from(ks)),
            Arc::new(Int64Array::from(vs)),
        ],
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let small_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("k", ArrowDataType::Int64, false),
        ArrowField::new("label", ArrowDataType::Utf8, false),
    ]));
    write_parquet(
        &directory.path().join("small.parquet"),
        small_schema,
        vec![
            Arc::new(Int64Array::from(vec![5_i64, 55, 95])),
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
        ],
    );

    let serial = Engine::open_parquet(directory.path())
        .unwrap()
        .with_workers(1);
    let parallel = Engine::open_parquet(directory.path())
        .unwrap()
        .with_workers(4);

    let sql = "SELECT k, v FROM big WHERE k >= 75 AND k < 85 ORDER BY k";
    assert_eq!(
        rows(&serial.query(sql).unwrap()),
        rows(&parallel.query(sql).unwrap())
    );
    assert_eq!(rows(&serial.query(sql).unwrap()).len(), 10);

    // Join planner uses Parquet row-count statistics to place `small` on the build side.
    let plan = serial
        .explain("SELECT b.k, s.label FROM big b JOIN small s ON b.k = s.k")
        .unwrap();
    assert!(plan.contains("HashJoin (INNER) build=right"), "{plan}");
    assert!(plan.contains("Scan small"), "{plan}");
}

#[test]
fn copy_csv_and_parquet_round_trips_losslessly() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("source.csv"),
        "\
id,flag,ratio,price,day,ts,note
1,true,1.5,12.34,2024-02-29,2024-02-29 10:20:30.123456,alpha
2,false,2.25,99.00,1969-12-31,1969-12-31 23:59:59.000001,beta
3,,,,,,
",
    )
    .unwrap();

    let engine = Engine::open(dir.path()).unwrap();
    let exported = dir.path().join("export.parquet");
    let query_exported = dir.path().join("subset.parquet");

    let res = engine
        .execute(&format!(
            "COPY source TO '{}' WITH (FORMAT PARQUET)",
            exported.display()
        ))
        .unwrap();
    assert!(matches!(
        res,
        sqlson::ExecutionResult::Write { rows_affected: 3 }
    ));

    // Extension-inferred format.
    let res = engine
        .execute(&format!(
            "COPY (SELECT id, price, day FROM source WHERE id <= 2 ORDER BY id) TO '{}'",
            query_exported.display()
        ))
        .unwrap();
    assert!(matches!(
        res,
        sqlson::ExecutionResult::Write { rows_affected: 2 }
    ));

    // Import into a brand-new table via COPY FROM (Parquet).
    let res = engine
        .execute(&format!(
            "COPY loaded FROM '{}' WITH (FORMAT PARQUET)",
            exported.display()
        ))
        .unwrap();
    assert!(matches!(
        res,
        sqlson::ExecutionResult::Write { rows_affected: 3 }
    ));

    let original = engine
        .query("SELECT id, flag, ratio, price, day, ts, note FROM source ORDER BY id")
        .unwrap();
    let loaded = engine
        .query("SELECT id, flag, ratio, price, day, ts, note FROM loaded ORDER BY id")
        .unwrap();
    assert_eq!(rows(&loaded), rows(&original));

    // Reopen directory directly and confirm `export` is auto-discovered as a Parquet table.
    let reopened = Engine::open(dir.path()).unwrap();
    let exported_rows = reopened
        .query("SELECT id, flag, ratio, price, day, ts, note FROM export ORDER BY id")
        .unwrap();
    assert_eq!(rows(&exported_rows), rows(&original));

    // Import subset of columns into an existing table.
    reopened
        .execute("CREATE TABLE partial (id int64, price decimal, extra utf8)")
        .unwrap();
    let res = reopened.execute(&format!(
        "COPY partial (id, price, note) FROM '{}'",
        query_exported.display()
    ));
    assert!(res.is_err());
    let res = reopened.execute(&format!(
        "COPY partial (id, price) FROM '{}'",
        query_exported.display()
    ));
    assert!(res.is_err());
    reopened
        .execute(&format!(
            "COPY partial (id, price) FROM '{}'",
            dir.path().join("id_price.parquet").display()
        ))
        .unwrap_err();
    reopened
        .execute(&format!(
            "COPY (SELECT id, price FROM source WHERE id = 1) TO '{}'",
            dir.path().join("id_price.parquet").display()
        ))
        .unwrap();
    let loaded_partial = reopened
        .execute(&format!(
            "COPY partial (id, price) FROM '{}'",
            dir.path().join("id_price.parquet").display()
        ))
        .unwrap();
    assert!(matches!(
        loaded_partial,
        sqlson::ExecutionResult::Write { rows_affected: 1 }
    ));
    let partial_rows = reopened
        .query("SELECT id, price, extra FROM partial")
        .unwrap();
    assert_eq!(
        rows(&partial_rows),
        vec![vec![
            Value::Int64(1),
            Value::Decimal(sqlson::Decimal::parse("12.34").unwrap()),
            Value::Null,
        ]]
    );
}

#[test]
fn unified_mixed_directory_joins_overlays_and_rejects_duplicates() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("orders.csv"),
        "order_id,product_id,qty\n1,10,2\n2,20,1\n",
    )
    .unwrap();
    let products_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Int64, false),
        ArrowField::new("name", ArrowDataType::Utf8, false),
    ]));
    write_parquet(
        &dir.path().join("products.parquet"),
        products_schema,
        vec![
            Arc::new(Int64Array::from(vec![10_i64, 20])),
            Arc::new(StringArray::from(vec!["widget", "gizmo"])),
        ],
    );
    let events_dir = dir.path().join("events");
    std::fs::create_dir(&events_dir).unwrap();
    let events_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("order_id", ArrowDataType::Int64, false),
        ArrowField::new("status", ArrowDataType::Utf8, false),
    ]));
    write_parquet(
        &events_dir.join("part-1.parquet"),
        Arc::clone(&events_schema),
        vec![
            Arc::new(Int64Array::from(vec![1_i64])),
            Arc::new(StringArray::from(vec!["paid"])),
        ],
    );
    write_parquet(
        &events_dir.join("part-2.parquet"),
        events_schema,
        vec![
            Arc::new(Int64Array::from(vec![2_i64])),
            Arc::new(StringArray::from(vec!["shipped"])),
        ],
    );

    let engine = Engine::open(dir.path()).unwrap();
    assert_eq!(
        engine.table_names().unwrap(),
        vec!["events", "orders", "products"]
    );

    let joined = engine
        .query(
            "SELECT o.order_id, p.name, e.status \
             FROM orders o \
             JOIN products p ON o.product_id = p.id \
             JOIN events e ON o.order_id = e.order_id \
             ORDER BY o.order_id",
        )
        .unwrap();
    assert_eq!(
        rows(&joined),
        vec![
            vec![Value::Int64(1), text("widget"), text("paid")],
            vec![Value::Int64(2), text("gizmo"), text("shipped")],
        ]
    );

    // Snapshot captures before-write state.
    let before = engine.snapshot().unwrap();
    engine
        .execute("INSERT INTO products VALUES (30, 'gadget')")
        .unwrap();
    assert_eq!(
        rows(&before.query("SELECT count(*) FROM products").unwrap()),
        vec![vec![Value::Int64(2)]]
    );
    assert_eq!(
        rows(&engine.query("SELECT count(*) FROM products").unwrap()),
        vec![vec![Value::Int64(3)]]
    );

    // COPY CSV onto a root Parquet table (`events`).
    let extra_dir = tempfile::tempdir().unwrap();
    let extra_events = extra_dir.path().join("extra_events.csv");
    std::fs::write(&extra_events, "order_id,status\n3,delivered\n").unwrap();
    let copied = engine
        .execute(&format!("COPY events FROM '{}'", extra_events.display()))
        .unwrap();
    assert!(matches!(
        copied,
        sqlson::ExecutionResult::Write { rows_affected: 1 }
    ));
    assert_eq!(
        rows(&engine.query("SELECT count(*) FROM events").unwrap()),
        vec![vec![Value::Int64(3)]]
    );

    // DROP TABLE on a root Parquet table persists across reopen.
    engine.execute("DROP TABLE events").unwrap();
    let reopened = Engine::open(dir.path()).unwrap();
    assert_eq!(reopened.table_names().unwrap(), vec!["orders", "products"]);
    assert_eq!(
        rows(&reopened.query("SELECT count(*) FROM products").unwrap()),
        vec![vec![Value::Int64(3)]]
    );

    // Duplicate table stem across CSV and Parquet is rejected.
    let dup_dir = tempfile::tempdir().unwrap();
    std::fs::write(dup_dir.path().join("sales.csv"), "id\n1\n").unwrap();
    write_sales_parquet(&dup_dir.path().join("sales.parquet"));
    let err = Engine::open(dup_dir.path()).unwrap_err();
    assert!(err.to_string().contains("duplicate table name"), "{err}");

    // Mixed subdirectory containing both CSV and Parquet files is also rejected.
    let mixed_dir = tempfile::tempdir().unwrap();
    let sub = mixed_dir.path().join("both");
    std::fs::create_dir(&sub).unwrap();
    std::fs::write(sub.join("a.csv"), "id\n1\n").unwrap();
    write_sales_parquet(&sub.join("b.parquet"));
    let err = Engine::open(mixed_dir.path()).unwrap_err();
    assert!(err.to_string().contains("duplicate table name"), "{err}");
}

#[test]
fn engine_opens_single_files_and_empty_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let csv_path = dir.path().join("sales.csv");
    std::fs::write(&csv_path, "id,amount\n1,5\n2,10\n").unwrap();
    let pq_path = dir.path().join("items.parquet");
    write_regions_parquet(&pq_path);

    let csv_engine = Engine::open(&csv_path).unwrap();
    assert_eq!(
        rows(&csv_engine.query("SELECT sum(amount) FROM sales").unwrap()),
        vec![vec![Value::Int64(15)]]
    );
    assert!(csv_engine.execute("DROP TABLE sales").is_err());

    let pq_engine = Engine::open(&pq_path).unwrap();
    assert_eq!(
        rows(&pq_engine.query("SELECT count(*) FROM items").unwrap()),
        vec![vec![Value::Int64(4)]]
    );

    let empty = Engine::open_empty();
    assert!(empty.table_names().unwrap().is_empty());
    assert_eq!(
        rows(&empty.query("SELECT 2 + 3 AS s").unwrap()),
        vec![vec![Value::Int64(5)]]
    );
}
