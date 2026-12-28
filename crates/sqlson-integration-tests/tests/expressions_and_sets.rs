//! End-to-end tests for Milestone 0.8: CASE, LIKE/ILIKE, BETWEEN, IN lists,
//! OFFSET, FROM-less SELECT, scalar string/null helpers, set operations,
//! aggregate DISTINCT and FILTER (WHERE ...), and parallel parity.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::fs;

use sqlson::{Decimal, Engine, Value};
use tempfile::TempDir;

fn make_engine() -> (TempDir, Engine) {
    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("items.csv"),
        "id,grp,name,amount,flag\n\
         1,a,Alpha_1,10,true\n\
         2,a,alpha%2,20,false\n\
         3,a,Beta,20,true\n\
         4,b,Gamma,0,true\n\
         5,b,  padded  ,30,false\n\
         6,b,café,,\n\
         7,c,,15,true\n\
         8,c,Delta,15,false\n",
    )
    .unwrap();
    fs::write(
        dir.path().join("left_tbl.csv"),
        "v,label\n1,x\n1,x\n1,x\n2,y\n3,z\n,n\n,n\n",
    )
    .unwrap();
    fs::write(
        dir.path().join("right_tbl.csv"),
        "v,label\n1,x\n1,x\n2,y\n4,w\n,n\n",
    )
    .unwrap();
    let engine = Engine::open(dir.path()).unwrap();
    (dir, engine)
}

fn rows(engine: &Engine, sql: &str) -> Vec<Vec<Value>> {
    engine.query(sql).unwrap().rows().collect()
}

fn i(v: i64) -> Value {
    Value::Int64(v)
}

fn f(v: f64) -> Value {
    Value::Float64(v)
}

fn s(v: &str) -> Value {
    Value::Utf8(v.to_string())
}

fn b(v: bool) -> Value {
    Value::Boolean(v)
}

fn n() -> Value {
    Value::Null
}

#[test]
fn case_expressions_and_short_circuiting() {
    let (_dir, engine) = make_engine();
    assert_eq!(
        rows(
            &engine,
            "SELECT id,
                    CASE WHEN amount >= 20 THEN 'high' WHEN amount >= 10 THEN 'mid' ELSE 'low' END,
                    CASE grp WHEN 'a' THEN 1 WHEN 'b' THEN 2.5 END,
                    CASE WHEN amount = 0 THEN 0 ELSE 100 / amount END
             FROM items
             WHERE id IN (1, 4, 6, 7)
             ORDER BY id",
        ),
        vec![
            vec![i(1), s("mid"), Value::Decimal(Decimal::from_i64(1)), i(10),],
            vec![
                i(4),
                s("low"),
                Value::Decimal(Decimal::parse("2.5").unwrap()),
                i(0),
            ],
            vec![
                i(6),
                s("low"),
                Value::Decimal(Decimal::parse("2.5").unwrap()),
                n(),
            ],
            vec![i(7), s("mid"), n(), i(6)],
        ]
    );

    // Simple CASE does not match NULL with NULL.
    assert_eq!(
        rows(&engine, "SELECT CASE NULL WHEN NULL THEN 1 ELSE 2 END"),
        vec![vec![i(2)]]
    );

    // Nested CASE.
    assert_eq!(
        rows(
            &engine,
            "SELECT CASE WHEN true THEN CASE WHEN false THEN 1 ELSE 2 END ELSE 3 END",
        ),
        vec![vec![i(2)]]
    );

    let err = engine
        .query("SELECT CASE WHEN true THEN 'a' ELSE 1 END")
        .unwrap_err();
    assert!(err.to_string().contains("incompatible"), "{err}");
}

#[test]
fn like_ilike_escape_and_unicode() {
    let (_dir, engine) = make_engine();

    assert_eq!(
        rows(
            &engine,
            "SELECT id FROM items WHERE name LIKE 'Alpha%' ORDER BY id",
        ),
        vec![vec![i(1)]]
    );
    assert_eq!(
        rows(
            &engine,
            "SELECT id FROM items WHERE name ILIKE 'alpha%' ORDER BY id",
        ),
        vec![vec![i(1)], vec![i(2)]]
    );
    assert_eq!(
        rows(
            &engine,
            "SELECT id FROM items WHERE name LIKE '%\\_%' ESCAPE '\\' ORDER BY id",
        ),
        vec![vec![i(1)]]
    );
    assert_eq!(
        rows(
            &engine,
            "SELECT id FROM items WHERE name LIKE '%\\%%' ESCAPE '\\' ORDER BY id",
        ),
        vec![vec![i(2)]]
    );
    assert!(
        rows(
            &engine,
            "SELECT id FROM items WHERE name NOT LIKE '%a%' ORDER BY id",
        )
        .is_empty()
    );
    assert!(
        rows(
            &engine,
            "SELECT id FROM items WHERE name NOT LIKE '%e%' AND name NOT LIKE '%a%' ORDER BY id",
        )
        .is_empty()
    );
    assert_eq!(
        rows(
            &engine,
            "SELECT id FROM items WHERE name NOT LIKE '%l%' ORDER BY id",
        ),
        vec![vec![i(3)], vec![i(4)], vec![i(5)], vec![i(6)]]
    );
    assert_eq!(
        rows(
            &engine,
            "SELECT id FROM items WHERE name LIKE 'caf_' ORDER BY id",
        ),
        vec![vec![i(6)]]
    );
}

#[test]
fn like_handles_backtracking_pattern_and_invalid_escape() {
    let (_dir, engine) = make_engine();
    assert_eq!(
        rows(
            &engine,
            "SELECT 'aaaaaaaaaaaaaaaaaaaaaaaaaaaa' LIKE '%a%a%a%a%a%a%b', NULL LIKE 'a', 'a' LIKE NULL",
        ),
        vec![vec![b(false), n(), n()]]
    );
    assert_eq!(
        rows(&engine, "SELECT 'a' NOT ILIKE 'B', 'AbC' ILIKE 'a_c'"),
        vec![vec![b(true), b(true)]]
    );

    let err = engine.query("SELECT 'a' LIKE 'a' ESCAPE 'xx'").unwrap_err();
    assert!(err.to_string().contains("single character"), "{err}");
    let err = engine
        .query("SELECT 'a' LIKE 'a\\' ESCAPE '\\'")
        .unwrap_err();
    assert!(err.to_string().contains("escape character"), "{err}");
}

#[test]
fn between_and_in_value_lists_follow_three_valued_logic() {
    let (_dir, engine) = make_engine();

    assert_eq!(
        rows(
            &engine,
            "SELECT 5 BETWEEN 1 AND 10,
                    5 BETWEEN 10 AND NULL,
                    5 BETWEEN 1 AND NULL,
                    5 NOT BETWEEN 10 AND NULL,
                    5 NOT BETWEEN 1 AND NULL,
                    5 BETWEEN 4.5 AND 5.5",
        ),
        vec![vec![b(true), b(false), n(), b(true), n(), b(true)]]
    );
    assert_eq!(
        rows(&engine, "SELECT 5 BETWEEN 10 AND NULL"),
        vec![vec![b(false)]]
    );
}

#[test]
fn in_value_lists_and_null_semantics() {
    let (_dir, engine) = make_engine();
    assert_eq!(
        rows(
            &engine,
            "SELECT 1 IN (1, 2, NULL),
                    3 IN (1, 2, NULL),
                    1 NOT IN (1, 2, NULL),
                    3 NOT IN (1, 2, NULL),
                    NULL IN (1, 2),
                    1 IN (0.5, 1.0, 2.5)",
        ),
        vec![vec![b(true), n(), b(false), n(), n(), b(true)]]
    );
}

#[test]
fn fromless_select_and_offset() {
    let (_dir, engine) = make_engine();
    assert_eq!(rows(&engine, "SELECT 1 + 2 AS s"), vec![vec![i(3)]]);
    assert!(rows(&engine, "SELECT 1 WHERE false").is_empty());
    let err = engine.query("SELECT *").unwrap_err();
    assert!(err.to_string().contains("FROM"), "{err}");

    assert_eq!(
        rows(&engine, "SELECT id FROM items ORDER BY id OFFSET 6"),
        vec![vec![i(7)], vec![i(8)]]
    );
    assert_eq!(
        rows(&engine, "SELECT id FROM items ORDER BY id LIMIT 2 OFFSET 3"),
        vec![vec![i(4)], vec![i(5)]]
    );
    assert_eq!(
        rows(&engine, "SELECT id FROM items ORDER BY id OFFSET 3 LIMIT 2"),
        vec![vec![i(4)], vec![i(5)]]
    );
    assert!(rows(&engine, "SELECT id FROM items ORDER BY id OFFSET 100").is_empty());
}

#[test]
fn scalar_string_and_null_helpers() {
    let (_dir, engine) = make_engine();
    assert_eq!(
        rows(
            &engine,
            "SELECT substr('café!', 3, 2),
                    substring('hello', 2),
                    substr('hello', 0, 3),
                    substr('hello', -2, 4),
                    trim('  hi  '),
                    ltrim('xxhi', 'x'),
                    rtrim('hiyy', 'y'),
                    concat('a', NULL, 1, true),
                    replace('a-b-a', 'a', 'z'),
                    nullif(1, 1.0),
                    nullif(1, 2.0),
                    nullif(NULL, 1)",
        ),
        vec![vec![
            s("fé"),
            s("ello"),
            s("he"),
            s("h"),
            s("hi"),
            s("hi"),
            s("hi"),
            s("a1true"),
            s("z-b-z"),
            n(),
            i(1),
            n(),
        ]]
    );
    let err = engine.query("SELECT substr('abc', 1, -1)").unwrap_err();
    assert!(err.to_string().contains("non-negative"), "{err}");
}

#[test]
fn set_operations_and_precedence() {
    let (_dir, engine) = make_engine();

    assert_eq!(
        rows(
            &engine,
            "SELECT v FROM left_tbl UNION SELECT v FROM right_tbl ORDER BY v",
        ),
        vec![vec![i(1)], vec![i(2)], vec![i(3)], vec![i(4)], vec![n()]]
    );
    assert_eq!(
        rows(
            &engine,
            "SELECT count(*) FROM (SELECT v FROM left_tbl UNION ALL SELECT v FROM right_tbl) u",
        ),
        vec![vec![i(12)]]
    );
    assert_eq!(
        rows(
            &engine,
            "SELECT v FROM left_tbl INTERSECT SELECT v FROM right_tbl ORDER BY v",
        ),
        vec![vec![i(1)], vec![i(2)], vec![n()]]
    );
    assert_eq!(
        rows(
            &engine,
            "SELECT v FROM left_tbl INTERSECT ALL SELECT v FROM right_tbl ORDER BY v",
        ),
        vec![vec![i(1)], vec![i(1)], vec![i(2)], vec![n()]]
    );
    assert_eq!(
        rows(
            &engine,
            "SELECT v FROM left_tbl EXCEPT SELECT v FROM right_tbl ORDER BY v",
        ),
        vec![vec![i(3)]]
    );
    assert_eq!(
        rows(
            &engine,
            "SELECT v FROM left_tbl EXCEPT ALL SELECT v FROM right_tbl ORDER BY v",
        ),
        vec![vec![i(1)], vec![i(3)], vec![n()]]
    );

    // INTERSECT binds tighter than UNION.
    assert_eq!(
        rows(
            &engine,
            "SELECT 1 UNION SELECT 2 INTERSECT SELECT 3 ORDER BY 1",
        ),
        vec![vec![i(1)]]
    );

    // Numeric promotion across branches (2.5 is Decimal, 1 widens to Decimal).
    assert_eq!(
        rows(&engine, "SELECT 1 AS n UNION ALL SELECT 2.5 ORDER BY n"),
        vec![
            vec![Value::Decimal(Decimal::from_i64(1))],
            vec![Value::Decimal(Decimal::parse("2.5").unwrap())],
        ]
    );

    let err = engine.query("SELECT 1, 2 UNION SELECT 1").unwrap_err();
    assert!(
        err.to_string().contains("different numbers of columns"),
        "{err}"
    );
    let err = engine.query("SELECT 1 UNION SELECT 'a'").unwrap_err();
    assert!(err.to_string().contains("incompatible"), "{err}");
}

#[test]
fn aggregate_distinct_and_filter_clauses() {
    let (_dir, engine) = make_engine();

    assert_eq!(
        rows(
            &engine,
            "SELECT grp,
                    count(DISTINCT amount),
                    sum(DISTINCT amount),
                    avg(DISTINCT amount),
                    min(DISTINCT amount),
                    max(DISTINCT amount),
                    count(*) FILTER (WHERE flag = true),
                    sum(amount) FILTER (WHERE flag = true),
                    count(DISTINCT amount) FILTER (WHERE flag = true)
             FROM items
             GROUP BY grp
             ORDER BY grp",
        ),
        vec![
            vec![
                s("a"),
                i(2),
                i(30),
                f(15.0),
                i(10),
                i(20),
                i(2),
                i(30),
                i(2),
            ],
            vec![s("b"), i(2), i(30), f(15.0), i(0), i(30), i(1), i(0), i(1),],
            vec![
                s("c"),
                i(1),
                i(15),
                f(15.0),
                i(15),
                i(15),
                i(1),
                i(15),
                i(1),
            ],
        ]
    );

    // Group where FILTER matches no rows.
    assert_eq!(
        rows(
            &engine,
            "SELECT count(*) FILTER (WHERE false), sum(amount) FILTER (WHERE false) FROM items",
        ),
        vec![vec![i(0), n()]]
    );

    let err = engine
        .query("SELECT count(DISTINCT *) FROM items")
        .unwrap_err();
    assert!(err.to_string().contains("COUNT(DISTINCT *)"), "{err}");
    let err = engine
        .query("SELECT lower(DISTINCT name) FROM items")
        .unwrap_err();
    assert!(err.to_string().contains("DISTINCT"), "{err}");
    let err = engine
        .query("SELECT lower(name) FILTER (WHERE true) FROM items")
        .unwrap_err();
    assert!(err.to_string().contains("FILTER"), "{err}");
}

#[test]
fn parallel_matches_serial_for_new_operators() {
    let dir = TempDir::new().unwrap();
    let mut csv = String::from("id,grp,name,amount\n");
    for id in 0..20_000i64 {
        let grp = match id % 5 {
            0 => "alpha",
            1 => "beta",
            2 => "gamma",
            3 => "delta",
            _ => "epsilon",
        };
        let amount = id % 17;
        csv.push_str(&format!("{id},{grp},{grp}_{id},{amount}\n"));
    }
    fs::write(dir.path().join("big.csv"), csv).unwrap();

    let serial = Engine::open(dir.path()).unwrap().with_workers(1);
    let parallel = Engine::open(dir.path()).unwrap().with_workers(4);

    let queries = [
        "SELECT grp, count(DISTINCT amount), sum(amount) FILTER (WHERE name LIKE '%0' AND amount BETWEEN 2 AND 12)
         FROM big GROUP BY grp ORDER BY grp",
        "SELECT CASE WHEN amount > 8 THEN 'hi' ELSE 'lo' END AS band, count(*)
         FROM big WHERE grp IN ('alpha', 'gamma', 'epsilon')
         GROUP BY CASE WHEN amount > 8 THEN 'hi' ELSE 'lo' END
         ORDER BY band",
        "SELECT grp FROM big WHERE amount = 1
         UNION
         SELECT grp FROM big WHERE amount = 2
         ORDER BY grp",
        "SELECT id FROM big ORDER BY id LIMIT 10 OFFSET 15000",
    ];
    for sql in queries {
        assert_eq!(
            rows(&serial, sql),
            rows(&parallel, sql),
            "mismatch for {sql}"
        );
    }
}
