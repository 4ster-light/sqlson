//! End-to-end tests for CTEs, derived tables and expression subqueries:
//! scalar, IN, EXISTS, correlated forms, null semantics and name resolution.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::Path;

use sqlson::{Decimal, Engine, QueryResult, Value};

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
    std::fs::write(
        directory.join("tags.csv"),
        "\
tag,weight
alpha,1
beta,2
gamma,3
,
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

fn dec(value: &str) -> Value {
    Value::Decimal(Decimal::parse(value).unwrap())
}

fn text(value: &str) -> Value {
    Value::Utf8(value.to_string())
}

#[test]
fn single_cte_filters_and_groups() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "WITH north_sales AS (
                 SELECT region, amount FROM sales WHERE region = 'north'
             )
             SELECT region, count(*) AS n, count(amount) AS priced, sum(amount) AS total
             FROM north_sales GROUP BY region",
        )
        .unwrap();
    assert_eq!(result.headers(), vec!["region", "n", "priced", "total"]);
    assert_eq!(
        rows(&result),
        vec![vec![text("north"), int(5), int(4), dec("27.0")]]
    );
}

#[test]
fn multiple_ctes_can_reference_earlier_definitions() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "WITH high AS (
                 SELECT region, amount FROM sales WHERE amount > 10
             ),
             by_region AS (
                 SELECT region, count(*) AS n, sum(amount) AS total
                 FROM high GROUP BY region
             )
             SELECT region, n, total FROM by_region ORDER BY region",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![text("east"), int(2), dec("53.0")],
            vec![text("north"), int(1), dec("10.5")],
            vec![text("south"), int(1), dec("15.25")],
        ]
    );
}

#[test]
fn cte_column_lists_rename_and_qualify_columns() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "WITH totals(reg, n, total) AS (
                 SELECT region, count(*), sum(amount) FROM sales GROUP BY region
             )
             SELECT totals.reg, totals.total
             FROM totals WHERE totals.reg = 'east'",
        )
        .unwrap();
    assert_eq!(result.headers(), vec!["reg", "total"]);
    assert_eq!(rows(&result), vec![vec![text("east"), dec("53.0")]]);

    let error = engine
        .query("WITH totals(reg) AS (SELECT region, amount FROM sales) SELECT * FROM totals")
        .unwrap_err();
    assert!(error.to_string().contains("column names"), "{error}");

    let error = engine
        .query("WITH totals(a, a) AS (SELECT region, amount FROM sales) SELECT * FROM totals")
        .unwrap_err();
    assert!(
        error.to_string().contains("duplicate column name"),
        "{error}"
    );
}

#[test]
fn cte_shadowing_base_table_and_nested_with() {
    let (_directory, engine) = engine();

    // A CTE shadows a catalog table of the same name.
    let result = engine
        .query(
            "WITH regions AS (SELECT 1 AS marker FROM sales LIMIT 1)
             SELECT marker FROM regions",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(1)]]);

    // A CTE is not visible inside its own definition, so the body sees the
    // catalog table of the same name.
    let result = engine
        .query("WITH regions AS (SELECT code FROM regions) SELECT count(*) FROM regions")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(4)]]);

    // Inner WITH shadows the outer CTE for the nested query only.
    let result = engine
        .query(
            "WITH c AS (SELECT 1 AS x FROM regions LIMIT 1)
             SELECT (WITH c AS (SELECT 2 AS y FROM regions LIMIT 1) SELECT y FROM c) AS v
             FROM c",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(2)]]);

    let result = engine
        .query(
            "WITH c AS (SELECT 1 AS x FROM regions LIMIT 1)
             SELECT x FROM c UNION ALL SELECT 2 FROM c",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(1)], vec![int(2)]]);
}

#[test]
fn cte_errors_are_clear() {
    let (_directory, engine) = engine();

    let error = engine
        .query("WITH c AS (SELECT 1 FROM regions), c AS (SELECT 2 FROM regions) SELECT * FROM c")
        .unwrap_err();
    assert!(error.to_string().contains("duplicate CTE name"), "{error}");

    let error = engine.query("SELECT * FROM missing_cte").unwrap_err();
    assert!(error.to_string().contains("unknown table"), "{error}");

    let error = engine
        .query("WITH RECURSIVE c AS (SELECT 1 FROM regions) SELECT * FROM c")
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("WITH RECURSIVE is not supported"),
        "{error}"
    );

    // A forward reference is not visible and falls back to catalog lookup.
    let error = engine
        .query("WITH a AS (SELECT * FROM b), b AS (SELECT 1 FROM regions) SELECT * FROM a")
        .unwrap_err();
    assert!(error.to_string().contains("unknown table 'b'"), "{error}");
}

#[test]
fn cte_can_be_referenced_multiple_times_and_aliased() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "WITH totals AS (
                 SELECT region, sum(amount) AS total FROM sales GROUP BY region
             )
             SELECT a.region, b.total
             FROM totals a JOIN totals b ON a.region = b.region
             WHERE a.region = 'east'",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![text("east"), dec("53.0")]]);
}

#[test]
fn derived_tables_in_from_and_joins() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT t.region, t.total
             FROM (SELECT region, sum(amount) AS total FROM sales GROUP BY region) AS t
             WHERE t.total > 20 ORDER BY t.region",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![text("east"), dec("53.0")],
            vec![text("north"), dec("27.0")],
            vec![text("south"), dec("22.25")],
        ]
    );

    let result = engine
        .query(
            "SELECT d.product, p.list_price
             FROM (SELECT DISTINCT product FROM sales) AS d
             JOIN products p ON d.product = p.product
             ORDER BY d.product",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![text("gizmo"), dec("12.5")],
            vec![text("thing"), dec("3.0")],
            vec![text("widget"), dec("9.99")],
        ]
    );
}

#[test]
fn derived_table_column_aliases_and_nesting() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT t.a, t.b FROM (SELECT sale_id, amount FROM sales WHERE sale_id <= 2) AS t(a, b)
             ORDER BY t.a",
        )
        .unwrap();
    assert_eq!(result.headers(), vec!["a", "b"]);
    assert_eq!(
        rows(&result),
        vec![vec![int(1), dec("10.5")], vec![int(2), dec("7.0")]]
    );

    let result = engine
        .query(
            "SELECT x.n FROM (
                 SELECT count(*) AS n FROM (
                     SELECT region FROM sales WHERE amount > 10
                 ) inner_t
             ) x",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(4)]]);
}

#[test]
fn derived_table_errors_are_clear() {
    let (_directory, engine) = engine();

    let error = engine
        .query("SELECT * FROM (SELECT region FROM sales)")
        .unwrap_err();
    assert!(error.to_string().contains("requires an alias"), "{error}");

    let error = engine
        .query("SELECT * FROM (SELECT region, amount FROM sales) AS t(a)")
        .unwrap_err();
    assert!(error.to_string().contains("column names"), "{error}");

    let error = engine
        .query("SELECT * FROM (SELECT region, amount FROM sales) AS t(a, a)")
        .unwrap_err();
    assert!(
        error.to_string().contains("duplicate column name"),
        "{error}"
    );

    let error = engine
        .query("SELECT * FROM (SELECT region FROM sales) AS t WHERE t.missing = 1")
        .unwrap_err();
    assert!(
        error.to_string().contains("unknown column 't.missing'"),
        "{error}"
    );
}

#[test]
fn uncorrelated_scalar_subqueries_in_select_and_where() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT (SELECT max(amount) FROM sales) AS top,
                    (SELECT count(*) FROM regions) AS n
             FROM regions LIMIT 1",
        )
        .unwrap();
    assert_eq!(result.headers(), vec!["top", "n"]);
    assert_eq!(rows(&result), vec![vec![dec("31.0"), int(4)]]);

    let result = engine
        .query("SELECT sale_id FROM sales WHERE amount = (SELECT max(amount) FROM sales)")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(8)]]);

    let result = engine
        .query(
            "SELECT (SELECT amount FROM sales WHERE sale_id = 999) AS missing
             FROM regions LIMIT 1",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![Value::Null]]);

    let result = engine
        .query("SELECT sale_id FROM sales WHERE amount > (SELECT avg(amount) FROM sales WHERE region = 'east') ORDER BY sale_id")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(8)]]);

    let result = engine
        .query(
            "SELECT (SELECT amount FROM sales WHERE amount IS NOT NULL
                     ORDER BY amount DESC LIMIT 1) AS top
             FROM regions LIMIT 1",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![dec("31.0")]]);
}

#[test]
fn scalar_subquery_cardinality_and_column_errors() {
    let (_directory, engine) = engine();

    let error = engine
        .query("SELECT (SELECT region, amount FROM sales) FROM regions")
        .unwrap_err();
    assert!(error.to_string().contains("exactly one column"), "{error}");

    let error = engine
        .query("SELECT (SELECT amount FROM sales) FROM regions LIMIT 1")
        .unwrap_err();
    assert!(error.to_string().contains("more than one row"), "{error}");
}

#[test]
fn correlated_scalar_subqueries_in_select_and_where() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT s.sale_id,
                    (SELECT max(s2.amount) FROM sales s2 WHERE s2.region = s.region) AS region_max
             FROM sales s WHERE s.sale_id <= 4 ORDER BY s.sale_id",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![int(1), dec("10.5")],
            vec![int(2), dec("15.25")],
            vec![int(3), dec("10.5")],
            vec![int(4), dec("31.0")],
        ]
    );

    let result = engine
        .query(
            "SELECT sale_id FROM sales s
             WHERE amount > (SELECT avg(s2.amount) FROM sales s2 WHERE s2.region = s.region)
             ORDER BY sale_id",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![vec![int(1)], vec![int(5)], vec![int(6)], vec![int(8)]]
    );
}

#[test]
fn correlated_subquery_in_having_and_grouped_projection() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT region, sum(amount) AS total FROM sales
             GROUP BY region
             HAVING sum(amount) > (SELECT avg(amount) FROM sales)
             ORDER BY region",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![text("east"), dec("53.0")],
            vec![text("north"), dec("27.0")],
            vec![text("south"), dec("22.25")],
        ]
    );

    let result = engine
        .query(
            "SELECT s.region,
                    (SELECT max(s2.amount) FROM sales s2 WHERE s2.region = s.region) AS m
             FROM sales s GROUP BY s.region ORDER BY s.region",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![text("east"), dec("31.0")],
            vec![text("north"), dec("10.5")],
            vec![text("nowhere"), dec("2.0")],
            vec![text("south"), dec("15.25")],
            vec![text("west"), dec("4.75")],
        ]
    );

    let error = engine
        .query(
            "SELECT s.region,
                    (SELECT max(s2.amount) FROM sales s2 WHERE s2.region = s.product)
             FROM sales s GROUP BY s.region",
        )
        .unwrap_err();
    assert!(error.to_string().contains("GROUP BY"), "{error}");
}

#[test]
fn nested_correlation_reaches_grandparent_scopes() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT s.sale_id FROM sales s
             WHERE EXISTS (
                 SELECT 1 FROM sales t
                 WHERE t.region = s.region
                   AND t.amount > (
                       SELECT avg(u.amount) FROM sales u WHERE u.region = s.region
                   )
             )
             ORDER BY s.sale_id",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![int(1)],
            vec![int(2)],
            vec![int(3)],
            vec![int(4)],
            vec![int(5)],
            vec![int(6)],
            vec![int(8)],
            vec![int(10)],
            vec![int(11)],
        ]
    );
}

#[test]
fn in_subquery_uncorrelated_filtering_and_numeric_coercion() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT region, count(*) AS n FROM sales
             WHERE region IN (SELECT code FROM regions WHERE name <> 'West')
             GROUP BY region ORDER BY region",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![text("east"), int(2)],
            vec![text("north"), int(5)],
            vec![text("south"), int(2)],
        ]
    );

    let result = engine
        .query(
            "SELECT sale_id FROM sales
             WHERE units IN (SELECT level FROM levels)
             ORDER BY sale_id",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![int(1)],
            vec![int(2)],
            vec![int(3)],
            vec![int(6)],
            vec![int(7)],
            vec![int(8)],
            vec![int(9)],
            vec![int(10)],
            vec![int(11)],
        ]
    );
}

#[test]
fn in_and_not_in_null_semantics() {
    let (_directory, engine) = engine();

    let result = engine
        .query("SELECT 1 AS v FROM regions WHERE 'alpha' IN (SELECT tag FROM tags) LIMIT 1")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(1)]]);

    // Subquery contains NULL and no match: NULL IN (...) is NULL.
    let result = engine
        .query("SELECT 1 AS v FROM regions WHERE 'missing' IN (SELECT tag FROM tags)")
        .unwrap();
    assert!(rows(&result).is_empty());

    // NULL IN a non-empty set is NULL; NOT IN is also NULL.
    let result = engine
        .query("SELECT 1 AS v FROM regions WHERE NULL IN (SELECT tag FROM tags)")
        .unwrap();
    assert!(rows(&result).is_empty());
    let result = engine
        .query("SELECT 1 AS v FROM regions WHERE NULL NOT IN (SELECT tag FROM tags)")
        .unwrap();
    assert!(rows(&result).is_empty());

    // Empty subquery: IN is FALSE, NOT IN is TRUE even for a NULL left side.
    let result = engine
        .query("SELECT 1 AS v FROM regions WHERE 'missing' IN (SELECT tag FROM tags WHERE tag = 'nope')")
        .unwrap();
    assert!(rows(&result).is_empty());
    let result = engine
        .query("SELECT 1 AS v FROM regions WHERE 'missing' NOT IN (SELECT tag FROM tags WHERE tag = 'nope') LIMIT 1")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(1)]]);
    let result = engine
        .query("SELECT 1 AS v FROM regions WHERE NULL NOT IN (SELECT tag FROM tags WHERE tag = 'nope') LIMIT 1")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(1)]]);

    // A NULL in the subquery makes a non-matching NOT IN unknown.
    let result = engine
        .query("SELECT 1 AS v FROM regions WHERE 'missing' NOT IN (SELECT tag FROM tags)")
        .unwrap();
    assert!(rows(&result).is_empty());

    // When a match exists, IN is TRUE and NOT IN is FALSE despite NULLs.
    let result = engine
        .query("SELECT 1 AS v FROM regions WHERE 'alpha' NOT IN (SELECT tag FROM tags)")
        .unwrap();
    assert!(rows(&result).is_empty());
}

#[test]
fn correlated_in_and_not_in_subqueries() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT s.sale_id FROM sales s
             WHERE s.product IN (
                 SELECT p.product FROM products p WHERE p.list_price > 9.5
             )
             ORDER BY s.sale_id",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![int(1)],
            vec![int(2)],
            vec![int(4)],
            vec![int(5)],
            vec![int(6)],
            vec![int(7)],
            vec![int(8)],
            vec![int(9)],
        ]
    );

    let result = engine
        .query(
            "SELECT r.code FROM regions r
             WHERE r.code NOT IN (
                 SELECT s.region FROM sales s WHERE s.amount > 20
             )
             ORDER BY r.code",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![vec![text("north")], vec![text("south")], vec![text("west")],]
    );
}

#[test]
fn in_subquery_errors() {
    let (_directory, engine) = engine();

    let error = engine
        .query("SELECT * FROM sales WHERE region IN (SELECT sale_id FROM sales)")
        .unwrap_err();
    assert!(error.to_string().contains("cannot compare"), "{error}");

    let error = engine
        .query("SELECT * FROM sales WHERE region IN (SELECT region, amount FROM sales)")
        .unwrap_err();
    assert!(error.to_string().contains("exactly one column"), "{error}");

    let result = engine
        .query("SELECT sale_id FROM sales WHERE region IN ('north', 'south') ORDER BY sale_id")
        .unwrap();
    let expected = engine
        .query(
            "SELECT sale_id FROM sales WHERE region = 'north' OR region = 'south' ORDER BY sale_id",
        )
        .unwrap();
    assert_eq!(rows(&result), rows(&expected));

    let error = engine
        .query("SELECT * FROM sales WHERE region IN ()")
        .unwrap_err();
    assert!(error.to_string().contains("cannot be empty"), "{error}");
}

#[test]
fn exists_and_not_exists_with_correlation() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT count(*) AS n FROM regions r
             WHERE EXISTS (
                 SELECT 1 FROM sales s WHERE s.region = r.code AND s.amount > 20
             )",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(1)]]);

    let result = engine
        .query(
            "SELECT r.code FROM regions r
             WHERE NOT EXISTS (
                 SELECT 1 FROM sales s WHERE s.region = r.code AND s.product = 'gizmo'
             )
             ORDER BY r.code",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![text("west")]]);

    let result = engine
        .query(
            "SELECT count(*) AS n FROM regions r
             WHERE EXISTS (SELECT 1 FROM sales s WHERE s.region = r.code)
               AND NOT EXISTS (SELECT 1 FROM sales s WHERE s.region = r.code AND s.amount IS NULL)",
        )
        .unwrap();
    // north has a null amount, so three of four regions remain.
    assert_eq!(rows(&result), vec![vec![int(3)]]);

    let result = engine
        .query("SELECT count(*) AS n FROM regions WHERE EXISTS (SELECT 1 FROM sales WHERE 1 = 0)")
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(0)]]);

    let result = engine
        .query(
            "SELECT count(*) AS n FROM regions WHERE NOT EXISTS (SELECT 1 FROM sales WHERE 1 = 0)",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(4)]]);

    // EXISTS does not restrict the subquery to one column.
    let result = engine
        .query(
            "SELECT count(*) AS n FROM regions
             WHERE EXISTS (SELECT region, amount FROM sales WHERE region = 'east')",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(4)]]);
}

#[test]
fn subquery_in_order_by_and_derived_table_join_pushdown() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT s.sale_id FROM sales s ORDER BY
                 (SELECT max(t.amount) FROM sales t WHERE t.region = s.region) DESC,
                 s.sale_id ASC
             LIMIT 4",
        )
        .unwrap();
    // Regional maxima: east 31, south 15.25, north 10.5, west 4.75, nowhere 2.
    assert_eq!(
        rows(&result),
        vec![vec![int(4)], vec![int(8)], vec![int(2)], vec![int(5)],]
    );

    let result = engine
        .query(
            "SELECT t.product FROM (
                 SELECT product, sum(amount) AS total FROM sales GROUP BY product
             ) t
             WHERE t.total > 20
             ORDER BY t.product",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![vec![text("gizmo")], vec![text("widget")],]
    );
}

#[test]
fn derived_tables_and_ctes_cannot_correlate_to_outer_columns() {
    let (_directory, engine) = engine();
    let error = engine
        .query(
            "SELECT * FROM sales s
             WHERE EXISTS (
                 SELECT 1 FROM (
                     SELECT sale_id FROM sales t WHERE t.region = s.region
                 ) d
             )",
        )
        .unwrap_err();
    assert!(error.to_string().contains("unknown column"), "{error}");

    let error = engine
        .query(
            "SELECT * FROM sales s
             WHERE (WITH c AS (SELECT sale_id FROM sales t WHERE t.region = s.region)
                    SELECT count(*) FROM c) > 0",
        )
        .unwrap_err();
    assert!(error.to_string().contains("unknown column"), "{error}");
}

#[test]
fn inner_relation_alias_shadows_outer_alias() {
    let (_directory, engine) = engine();
    let error = engine
        .query(
            "SELECT s.code FROM regions s
             WHERE EXISTS (SELECT 1 FROM sales s WHERE s.code = 1)",
        )
        .unwrap_err();
    assert!(
        error.to_string().contains("unknown column 's.code'"),
        "{error}"
    );

    // Unqualified names still resolve to the outer scope when the inner query
    // does not have that column.
    let result = engine
        .query(
            "SELECT r.code FROM regions r
             WHERE EXISTS (
                 SELECT 1 FROM sales s WHERE s.region = r.code AND s.amount > 30
             )",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![text("east")]]);
}

#[test]
fn subqueries_in_join_on_having_and_grouped_order_by() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT s.sale_id FROM sales s
             JOIN regions r ON s.region = r.code
               AND s.amount = (SELECT max(s2.amount) FROM sales s2 WHERE s2.region = s.region)
             ORDER BY s.sale_id",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![vec![int(1)], vec![int(5)], vec![int(7)], vec![int(8)],]
    );

    let result = engine
        .query(
            "SELECT s.region, sum(s.amount) AS total FROM sales s
             GROUP BY s.region
             HAVING EXISTS (
                 SELECT 1 FROM sales t WHERE t.region = s.region AND t.amount > 20
             )
             ORDER BY s.region",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![text("east"), dec("53.0")]]);

    let result = engine
        .query(
            "SELECT s.region FROM sales s GROUP BY s.region
             ORDER BY (SELECT max(t.amount) FROM sales t WHERE t.region = s.region) DESC,
                      s.region ASC",
        )
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![text("east")],
            vec![text("south")],
            vec![text("north")],
            vec![text("west")],
            vec![text("nowhere")],
        ]
    );
}

#[test]
fn derived_table_may_use_ctes_and_its_own_with_clause() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "WITH north AS (SELECT sale_id FROM sales WHERE region = 'north')
             SELECT t.n, t.sale_id
             FROM (SELECT count(*) AS n, min(sale_id) AS sale_id FROM north) AS t",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(5), int(1)]]);

    let result = engine
        .query(
            "SELECT t.total FROM (
                 WITH totals AS (SELECT sum(amount) AS total FROM sales WHERE region = 'east')
                 SELECT total FROM totals
             ) t",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![dec("53.0")]]);

    // A CTE body can contain a subquery correlated with the CTE's own scope.
    let result = engine
        .query(
            "WITH regional AS (
                 SELECT s.region,
                        (SELECT max(t.amount) FROM sales t WHERE t.region = s.region) AS m
                 FROM sales s GROUP BY s.region
             )
             SELECT region, m FROM regional WHERE region = 'east'",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![text("east"), dec("31.0")]]);
}

#[test]
fn scalar_subquery_null_results_work_with_is_null() {
    let (_directory, engine) = engine();
    let result = engine
        .query(
            "SELECT sale_id FROM sales s
             WHERE (SELECT t.amount FROM sales t WHERE t.sale_id = 10) IS NULL
             ORDER BY sale_id LIMIT 2",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(1)], vec![int(2)]]);

    let result = engine
        .query(
            "SELECT sale_id FROM sales s
             WHERE s.sale_id = 9
               AND (SELECT t.amount FROM sales t WHERE t.sale_id = 10) IS NULL",
        )
        .unwrap();
    assert_eq!(rows(&result), vec![vec![int(9)]]);
}
