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
    sql: &str,
    iterations: u32,
) -> Result<(Duration, String), Box<dyn std::error::Error>> {
    let mut best = Duration::MAX;
    let mut digest = String::new();
    for _ in 0..iterations {
        let start = Instant::now();
        let result = engine.query(sql)?;
        let elapsed = start.elapsed();
        // Hash the ordered rows so a worker comparison cannot pass on a
        // result that silently differs from the single-worker run.
        let mut hash: u64 = 1469598103934665603;
        for row in result.rows() {
            let text = format!("{row:?}");
            for byte in text.bytes() {
                hash ^= u64::from(byte);
                hash = hash.wrapping_mul(1099511628211);
            }
        }
        digest = format!("{} rows={}", hash, result.num_rows());
        black_box(result.num_rows());
        if elapsed < best {
            best = elapsed;
        }
    }
    Ok((best, digest))
}

/// Times `sql` on one worker and on every available worker, and checks that
/// both produce the same ordered rows.
fn compare_workers(
    serial: &Engine,
    parallel: &Engine,
    name: &str,
    sql: &str,
    iterations: u32,
) -> Result<(), Box<dyn std::error::Error>> {
    let (one, one_digest) = time_query(serial, sql, iterations)?;
    let (many, many_digest) = time_query(parallel, sql, iterations)?;
    if one_digest != many_digest {
        return Err(format!("{name}: results differ between worker counts").into());
    }
    println!(
        "{name:30} 1w={:.2}ms  {}w={:.2}ms  speed-up {:.2}x",
        one.as_secs_f64() * 1_000.0,
        parallel.execution_config().workers(),
        many.as_secs_f64() * 1_000.0,
        one.as_secs_f64() / many.as_secs_f64().max(f64::EPSILON)
    );
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let directory = tempfile::tempdir()?;
    write_fixture(directory.path())?;
    let engine = Engine::open(directory.path())?;

    // Warm the lazily cached CSV statistics before timing joins.
    let _ = engine.query("SELECT count(*) FROM sales s JOIN regions r ON s.region = r.code")?;

    std::hint::black_box(&engine);
    // Explicitly pin the baseline to one worker; the default uses all CPUs.
    let serial = engine.clone().with_workers(1);
    let parallel = engine;
    compare_workers(
        &serial,
        &parallel,
        "filter+project (late)",
        "SELECT id, region FROM sales \
         WHERE amount > 220 AND units > 2 ORDER BY id",
        5,
    )?;
    compare_workers(
        &serial,
        &parallel,
        "string group by",
        "SELECT region, count(*) AS n, sum(amount) AS total \
         FROM sales GROUP BY region ORDER BY region",
        5,
    )?;
    // Distinct stays serial: it is the control case that should not speed up.
    compare_workers(
        &serial,
        &parallel,
        "distinct strings (control)",
        "SELECT DISTINCT region FROM sales ORDER BY region",
        5,
    )?;
    compare_workers(
        &serial,
        &parallel,
        "stable sort with ties",
        "SELECT id, region FROM sales ORDER BY region, amount",
        5,
    )?;
    compare_workers(
        &serial,
        &parallel,
        "radix+dict join",
        "SELECT s.region, r.name, count(*) AS n \
         FROM sales s JOIN regions r ON s.region = r.code \
         GROUP BY s.region, r.name ORDER BY s.region",
        5,
    )?;
    Ok(())
}
