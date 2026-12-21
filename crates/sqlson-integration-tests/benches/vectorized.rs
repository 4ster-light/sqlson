//! Lightweight end-to-end benchmark for the vectorized execution paths.
//!
//! Run with `cargo bench -p sqlson-integration-tests --bench vectorized`.
//! The synthetic fixture has many repeated string keys, which exercises the
//! dictionary paths, radix-partitioned joins, late-materialized projections and
//! dictionary-encoded grouping/distinct without external benchmark crates.

use std::fmt::Write as _;
use std::hint::black_box;
use std::time::{Duration, Instant};

use sqlson::Engine;

fn write_fixture(directory: &std::path::Path) -> Result<(), Box<dyn std::error::Error>> {
    let mut sales = String::from("id,region,amount,units\n");
    for id in 1..=20_000i64 {
        let region = format!("r{:02}", id % 64);
        let amount = (id % 500) as f64 / 2.0;
        let units = id % 17;
        writeln!(sales, "{id},{region},{amount},{units}")?;
    }
    std::fs::write(directory.join("sales.csv"), sales)?;

    let mut regions = String::from("code,name\n");
    for index in 0..64 {
        let code = format!("r{index:02}");
        writeln!(regions, "{code},Region {index}")?;
    }
    std::fs::write(directory.join("regions.csv"), regions)?;
    Ok(())
}

fn time_query(
    engine: &Engine,
    name: &str,
    sql: &str,
    iterations: u32,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut best = Duration::MAX;
    let mut rows = 0usize;
    for _ in 0..iterations {
        let start = Instant::now();
        let result = engine.query(sql)?;
        let elapsed = start.elapsed();
        rows = result.num_rows();
        black_box(result.num_rows());
        if elapsed < best {
            best = elapsed;
        }
    }
    println!("{name:30} {best:>10.3?}  rows={rows}");
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let directory = tempfile::tempdir()?;
    write_fixture(directory.path())?;
    let engine = Engine::open(directory.path())?;

    // Warm the lazily cached CSV statistics before timing joins.
    let _ = engine.query("SELECT count(*) FROM sales s JOIN regions r ON s.region = r.code")?;

    std::hint::black_box(&engine);
    time_query(
        &engine,
        "filter+project (late)",
        "SELECT id, region FROM sales \
         WHERE amount > 220 AND units > 2 ORDER BY id",
        5,
    )?;
    time_query(
        &engine,
        "string group by",
        "SELECT region, count(*) AS n, sum(amount) AS total \
         FROM sales GROUP BY region ORDER BY region",
        5,
    )?;
    time_query(
        &engine,
        "distinct strings",
        "SELECT DISTINCT region FROM sales ORDER BY region",
        5,
    )?;
    time_query(
        &engine,
        "radix+dict join",
        "SELECT s.region, r.name, count(*) AS n \
         FROM sales s JOIN regions r ON s.region = r.code \
         GROUP BY s.region, r.name ORDER BY s.region",
        5,
    )?;
    Ok(())
}
