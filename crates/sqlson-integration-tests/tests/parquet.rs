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
