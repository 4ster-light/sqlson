use super::*;
use arrow_array::{Float64Array, RecordBatch, StringArray};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use clap::Parser;
use parquet::arrow::ArrowWriter;
use std::io::Cursor;
use std::sync::Arc;

fn fixture() -> tempfile::TempDir {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(
        directory.path().join("sales.csv"),
        "region,amount\nnorth,10.5\nsouth,7\neast,22\n",
    )
    .unwrap();
    directory
}

fn parquet_fixture() -> tempfile::TempDir {
    let directory = tempfile::tempdir().unwrap();
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("region", ArrowDataType::Utf8, false),
        ArrowField::new("amount", ArrowDataType::Float64, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec!["north", "south", "east"])),
            Arc::new(Float64Array::from(vec![Some(10.5), Some(7.0), None])),
        ],
    )
    .unwrap();
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(directory.path().join("sales.parquet")).unwrap(),
        schema,
        None,
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    directory
}

fn run_cli(args: &[&str]) -> (String, String) {
    let cli = Cli::parse_from(std::iter::once("sqlson").chain(args.iter().copied()));
    let mut out = Vec::new();
    let mut err = Vec::new();
    let mut input = Cursor::new(Vec::new());
    run_with(cli, &mut out, &mut err, &mut input).unwrap();
    (
        String::from_utf8(out).unwrap(),
        String::from_utf8(err).unwrap(),
    )
}

fn run_repl(directory: &tempfile::TempDir, args: &[&str], input: &str) -> (String, String) {
    let cli = Cli::parse_from(
        std::iter::once("sqlson")
            .chain([directory.path().to_str().unwrap()])
            .chain(args.iter().copied()),
    );
    let mut out = Vec::new();
    let mut err = Vec::new();
    let mut cursor = Cursor::new(input.as_bytes().to_vec());
    run_with(cli, &mut out, &mut err, &mut cursor).unwrap();
    (
        String::from_utf8(out).unwrap(),
        String::from_utf8(err).unwrap(),
    )
}

#[test]
fn runs_a_query_with_csv_output() {
    let directory = fixture();
    let (out, err) = run_cli(&[
        directory.path().to_str().unwrap(),
        "-q",
        "SELECT region, amount FROM sales ORDER BY amount",
        "-f",
        "csv",
    ]);
    assert_eq!(out, "region,amount\nsouth,7\nnorth,10.5\neast,22\n");
    assert!(err.is_empty(), "{err}");
}

#[test]
fn runs_a_query_with_json_output() {
    let directory = fixture();
    let (out, err) = run_cli(&[
        directory.path().to_str().unwrap(),
        "-q",
        "SELECT count(*) AS n FROM sales",
        "-f",
        "json",
    ]);
    assert!(out.contains("\"n\": 3"), "{out}");
    assert!(err.is_empty(), "{err}");
}

#[test]
fn mode_flag_alias_selects_the_output_format() {
    let directory = fixture();
    let (out, err) = run_cli(&[
        directory.path().to_str().unwrap(),
        "-q",
        "SELECT region FROM sales ORDER BY region",
        "--mode",
        "csv",
    ]);
    assert_eq!(out, "region\neast\nnorth\nsouth\n");
    assert!(err.is_empty(), "{err}");
}

#[test]
fn prints_an_aligned_table() {
    let directory = fixture();
    let (out, _) = run_cli(&[
        directory.path().to_str().unwrap(),
        "-q",
        "SELECT region FROM sales ORDER BY region",
    ]);
    assert!(out.contains("region"), "{out}");
    assert!(out.contains("east"), "{out}");
    assert!(out.contains("south"), "{out}");
}

#[test]
fn explains_a_query() {
    let directory = fixture();
    let (out, _) = run_cli(&[
        directory.path().to_str().unwrap(),
        "-q",
        "SELECT region FROM sales WHERE amount > 1",
        "--explain",
    ]);
    assert!(out.contains("Scan sales"), "{out}");
    assert!(out.contains("filter"), "{out}");
}

#[test]
fn decimal_outputs_preserve_precision() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(
        directory.path().join("prices.csv"),
        "v\n123456789012345678901234567890.123456\n",
    )
    .unwrap();
    let (json, err) = run_cli(&[
        directory.path().to_str().unwrap(),
        "-q",
        "SELECT v FROM prices",
        "-f",
        "json",
    ]);
    assert!(err.is_empty(), "{err}");
    assert!(
        json.contains("123456789012345678901234567890.123456"),
        "{json}"
    );

    let (csv, err) = run_cli(&[
        directory.path().to_str().unwrap(),
        "-q",
        "SELECT v FROM prices",
        "-f",
        "csv",
    ]);
    assert!(err.is_empty(), "{err}");
    assert_eq!(csv, "v\n123456789012345678901234567890.123456\n");
}

#[test]
fn reports_query_errors() {
    let directory = fixture();
    let cli = Cli::parse_from([
        "sqlson",
        directory.path().to_str().unwrap(),
        "-q",
        "SELECT nope FROM sales",
    ]);
    let mut out = Vec::new();
    let mut err = Vec::new();
    let mut input = Cursor::new(Vec::new());
    assert!(run_with(cli, &mut out, &mut err, &mut input).is_err());
}

#[test]
fn json_output_keeps_duplicate_headers_distinct() {
    let directory = fixture();
    let (out, err) = run_cli(&[
        directory.path().to_str().unwrap(),
        "-q",
        "SELECT region AS r, amount AS r FROM sales ORDER BY amount LIMIT 1",
        "-f",
        "json",
    ]);
    assert!(err.is_empty(), "{err}");
    let value: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(
        value[0]["r"],
        serde_json::Value::String("south".to_string())
    );
    assert_eq!(value[0]["r_2"].as_f64(), Some(7.0));
}

#[test]
fn one_shot_output_flag_writes_to_a_file() {
    let directory = fixture();
    let output_path = directory.path().join("result.csv");
    let (out, err) = run_cli(&[
        directory.path().to_str().unwrap(),
        "-q",
        "SELECT region FROM sales ORDER BY region",
        "-f",
        "csv",
        "-o",
        output_path.to_str().unwrap(),
    ]);
    assert!(out.is_empty(), "{out}");
    assert!(err.is_empty(), "{err}");
    assert_eq!(
        std::fs::read_to_string(&output_path).unwrap(),
        "region\neast\nnorth\nsouth\n"
    );
}

#[test]
fn one_shot_output_flag_writes_explain_output_to_a_file() {
    let directory = fixture();
    let output_path = directory.path().join("plan.txt");
    let (out, err) = run_cli(&[
        directory.path().to_str().unwrap(),
        "-q",
        "SELECT region FROM sales",
        "--explain",
        "-o",
        output_path.to_str().unwrap(),
    ]);
    assert!(out.is_empty(), "{out}");
    assert!(err.is_empty(), "{err}");
    let plan = std::fs::read_to_string(&output_path).unwrap();
    assert!(plan.contains("Scan sales"), "{plan}");
}

#[test]
fn explicit_streams_do_not_inherit_process_tty_interactivity() {
    let directory = fixture();
    let cli = Cli::parse_from(["sqlson", directory.path().to_str().unwrap(), "-f", "csv"]);
    let mut out = Vec::new();
    let mut err = Vec::new();
    let mut input = Cursor::new(b"SELECT count(*) AS n FROM sales;\n.quit\n".to_vec());
    run_with_streams(cli, &mut out, &mut err, &mut input, false).unwrap();
    let out = String::from_utf8(out).unwrap();
    assert!(out.contains("n\n3"), "{out}");
    assert!(!out.contains("sqlson>"), "{out}");
    assert!(!out.contains("for commands"), "{out}");

    let cli = Cli::parse_from(["sqlson", directory.path().to_str().unwrap()]);
    let mut out = Vec::new();
    let mut err = Vec::new();
    let mut input = Cursor::new(b".quit\n".to_vec());
    run_with_streams(cli, &mut out, &mut err, &mut input, true).unwrap();
    let out = String::from_utf8(out).unwrap();
    assert!(out.contains("for commands"), "{out}");
    assert!(out.contains("sqlson>"), "{out}");
    assert!(err.is_empty());
}

fn gzip_bytes(text: &str) -> Vec<u8> {
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write;

    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(text.as_bytes()).unwrap();
    encoder.finish().unwrap()
}

#[test]
fn supports_headerless_and_null_marker_options() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("events.csv"), "1,NULL\n2,north\n").unwrap();
    let (out, err) = run_cli(&[
        directory.path().to_str().unwrap(),
        "-q",
        "SELECT column1, column2 FROM events ORDER BY column1",
        "-f",
        "csv",
        "--headerless",
        "--null-marker",
        "NULL",
    ]);
    assert_eq!(out, "column1,column2\n1,\n2,north\n");
    assert!(err.is_empty(), "{err}");
}

#[test]
fn queries_gzip_and_multi_file_tables() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(
        directory.path().join("sales.csv.gz"),
        gzip_bytes("region,amount\nnorth,10\nsouth,7\n"),
    )
    .unwrap();
    let north = directory.path().join("north");
    std::fs::create_dir(&north).unwrap();
    std::fs::write(north.join("part-1.csv"), "region,manager\nnorth,ada\n").unwrap();
    std::fs::write(
        north.join("part-2.csv.gz"),
        gzip_bytes("region,manager\nsouth,grace\n"),
    )
    .unwrap();
    let (out, err) = run_cli(&[
        directory.path().to_str().unwrap(),
        "-q",
        "SELECT s.region, n.manager FROM sales s JOIN north n ON s.region = n.region \
         ORDER BY s.region",
        "-f",
        "csv",
    ]);
    assert_eq!(out, "region,manager\nnorth,ada\nsouth,grace\n");
    assert!(err.is_empty(), "{err}");
}

#[test]
fn queries_parquet_directories_with_flag() {
    let directory = parquet_fixture();
    let (out, err) = run_cli(&[
        directory.path().to_str().unwrap(),
        "--parquet",
        "-q",
        "SELECT region, amount FROM sales ORDER BY amount",
        "-f",
        "csv",
    ]);
    assert_eq!(out, "region,amount\nsouth,7.0\nnorth,10.5\neast,\n");
    assert!(err.is_empty(), "{err}");
}

#[test]
fn parquet_flag_rejects_csv_only_options() {
    let directory = parquet_fixture();
    for csv_only in [
        vec!["--delimiter", ";"],
        vec!["--sample-rows", "10"],
        vec!["--type", "sales.amount=float64"],
        vec!["--headerless"],
        vec!["--null-marker", "NULL"],
    ] {
        let mut args = vec!["sqlson", directory.path().to_str().unwrap(), "--parquet"];
        args.extend(csv_only);
        args.extend(["-q", "SELECT count(*) FROM sales"]);
        let cli = Cli::parse_from(args);
        let mut out = Vec::new();
        let mut err = Vec::new();
        let mut input = Cursor::new(Vec::new());
        let error = run_with(cli, &mut out, &mut err, &mut input).unwrap_err();
        assert!(error.to_string().contains("CSV sources only"), "{error}");
    }
}

#[test]
fn reads_statements_from_the_repl_input() {
    let directory = fixture();
    let cli = Cli::parse_from(["sqlson", directory.path().to_str().unwrap(), "-f", "csv"]);
    let mut out = Vec::new();
    let mut err = Vec::new();
    let mut input =
        Cursor::new(b"SELECT region FROM sales ORDER BY region;\n.tables\n.quit\n".to_vec());
    run_with(cli, &mut out, &mut err, &mut input).unwrap();
    let out = String::from_utf8(out).unwrap();
    assert!(out.contains("east"), "{out}");
    assert!(out.contains("sales"), "{out}");
    assert!(err.is_empty(), "{}", String::from_utf8_lossy(&err));
}

#[test]
fn write_statements_persist_across_cli_invocations() {
    let directory = fixture();
    let path = directory.path().to_str().unwrap();
    let (create_out, err) = run_cli(&[
        path,
        "-q",
        "CREATE TABLE north AS SELECT region, amount FROM sales WHERE region = 'north'",
    ]);
    assert!(create_out.contains("1 row(s) affected"), "{create_out}");
    assert!(err.is_empty(), "{err}");

    let (insert_out, err) = run_cli(&[path, "-q", "INSERT INTO north VALUES ('north', 99.5)"]);
    assert!(insert_out.contains("1 row(s) affected"), "{insert_out}");
    assert!(err.is_empty(), "{err}");

    let (out, err) = run_cli(&[
        path,
        "-f",
        "csv",
        "-q",
        "SELECT region, amount FROM north ORDER BY amount",
    ]);
    assert!(err.is_empty(), "{err}");
    assert_eq!(out, "region,amount\nnorth,10.5\nnorth,99.5\n");

    let (explain_out, err) = run_cli(&[
        path,
        "--explain",
        "-q",
        "INSERT INTO north VALUES ('north', 1.0)",
    ]);
    assert!(explain_out.contains("InsertValues north"), "{explain_out}");
    assert!(err.is_empty(), "{err}");
}

#[test]
fn repl_executes_write_statements() {
    let directory = fixture();
    let cli = Cli::parse_from(["sqlson", directory.path().to_str().unwrap(), "-f", "csv"]);
    let mut out = Vec::new();
    let mut err = Vec::new();
    let mut input = Cursor::new(
        b"CREATE TABLE repl AS SELECT region FROM sales LIMIT 1;\n\
          INSERT INTO repl VALUES ('added');\n\
          SELECT region FROM repl ORDER BY region;\n.quit\n"
            .to_vec(),
    );
    run_with(cli, &mut out, &mut err, &mut input).unwrap();
    let out = String::from_utf8(out).unwrap();
    assert!(out.contains("1 row(s) affected"), "{out}");
    assert!(out.contains("added"), "{out}");
    assert!(out.contains("north"), "{out}");
    assert!(err.is_empty(), "{}", String::from_utf8_lossy(&err));
}

#[test]
fn mode_command_switches_formats_and_reports_current_mode() {
    let directory = fixture();
    let input = "\
.mode csv
SELECT region FROM sales ORDER BY region;
.mode json
SELECT count(*) AS n FROM sales;
.mode
.mode nope
.mode
.mode table
SELECT region FROM sales ORDER BY region LIMIT 1;
.quit
";
    let (out, err) = run_repl(&directory, &[], input);
    assert!(out.contains("region\neast\nnorth\nsouth\n"), "{out}");
    assert!(out.contains("\"n\": 3"), "{out}");
    assert_eq!(out.matches("json\n").count(), 2, "{out}");
    assert!(out.contains("region\n------\neast"), "{out}");
    assert!(
        err.contains("unknown mode 'nope'"),
        "expected invalid mode error, got {err}"
    );
}

#[test]
fn output_command_redirects_and_resets_query_results() {
    let directory = fixture();
    let output_path = directory.path().join("repl-results.csv");
    let input = format!(
        "\
.mode csv
.output {}
SELECT region FROM sales ORDER BY region LIMIT 1;
SELECT region FROM sales ORDER BY region DESC LIMIT 1;
.output
.output stdout
SELECT count(*) AS n FROM sales;
.quit
",
        output_path.display()
    );
    let (out, err) = run_repl(&directory, &[], &input);
    assert!(err.is_empty(), "{err}");
    assert!(
        out.contains(output_path.to_str().unwrap()),
        "expected .output to print the current destination: {out}"
    );
    assert!(out.contains("n\n3"), "{out}");
    assert!(!out.contains("east\nsouth"), "{out}");
    let written = std::fs::read_to_string(&output_path).unwrap();
    assert_eq!(written, "region\neast\nregion\nsouth\n");
}

#[test]
fn output_command_redirects_write_responses() {
    let directory = fixture();
    let output_path = directory.path().join("repl-write.txt");
    let input = format!(
        "\
.output {}
CREATE TABLE repl_out AS SELECT region FROM sales LIMIT 1;
.output stdout
SELECT region FROM repl_out;
.quit
",
        output_path.display()
    );
    let (out, err) = run_repl(&directory, &[], &input);
    assert!(err.is_empty(), "{err}");
    assert!(out.contains("north"), "{out}");
    assert!(!out.contains("row(s) affected"), "{out}");
    assert_eq!(
        std::fs::read_to_string(&output_path).unwrap(),
        "1 row(s) affected\n"
    );
}

#[test]
fn history_file_records_commands_and_statements() {
    let directory = fixture();
    let history_path = directory.path().join("state").join("history");
    let args = ["--history-file", history_path.to_str().unwrap()];
    let input = "\
.mode csv
SELECT region
  FROM sales
  ORDER BY region
  LIMIT 1;
.quit
";
    let (out, err) = run_repl(&directory, &args, input);
    assert!(err.is_empty(), "{err}");
    assert!(out.contains("region\neast"), "{out}");
    assert_eq!(
        std::fs::read_to_string(&history_path).unwrap(),
        ".mode csv\nSELECT region FROM sales ORDER BY region LIMIT 1;\n"
    );

    // Running again loads the existing history and does not duplicate a
    // consecutive identical statement.
    let (_, err) = run_repl(
        &directory,
        &args,
        "SELECT region FROM sales ORDER BY region LIMIT 1;\n.quit\n",
    );
    assert!(err.is_empty(), "{err}");
    assert_eq!(
        std::fs::read_to_string(&history_path).unwrap(),
        ".mode csv\nSELECT region FROM sales ORDER BY region LIMIT 1;\n"
    );
}

#[test]
fn non_interactive_repl_does_not_write_history_without_a_flag() {
    let directory = fixture();
    let cli = Cli::parse_from(["sqlson", directory.path().to_str().unwrap()]);
    assert!(resolve_history_path(&cli, false).is_none());

    let input = "SELECT count(*) AS n FROM sales;\n.quit\n";
    let (out, err) = run_repl(&directory, &["-f", "csv"], input);
    assert!(out.contains("n\n3"), "{out}");
    assert!(err.is_empty(), "{err}");
    assert!(!directory.path().join(".sqlson_history").exists());
    assert!(!directory.path().join("history").exists());
}

#[test]
fn one_shot_output_flag_handles_decimal_results_and_write_responses() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(
        directory.path().join("prices.csv"),
        "v\n123456789012345678901234567890.123456\n",
    )
    .unwrap();
    let query_path = directory.path().join("result.csv");
    let (out, err) = run_cli(&[
        directory.path().to_str().unwrap(),
        "-q",
        "SELECT v FROM prices",
        "-f",
        "csv",
        "-o",
        query_path.to_str().unwrap(),
    ]);
    assert!(out.is_empty(), "{out}");
    assert!(err.is_empty(), "{err}");
    assert_eq!(
        std::fs::read_to_string(&query_path).unwrap(),
        "v\n123456789012345678901234567890.123456\n"
    );

    let write_path = directory.path().join("write.txt");
    let (out, err) = run_cli(&[
        directory.path().to_str().unwrap(),
        "-q",
        "CREATE TABLE prices_copy AS SELECT v FROM prices",
        "-o",
        write_path.to_str().unwrap(),
    ]);
    assert!(out.is_empty(), "{out}");
    assert!(err.is_empty(), "{err}");
    assert_eq!(
        std::fs::read_to_string(&write_path).unwrap(),
        "1 row(s) affected\n"
    );
}

#[test]
fn queries_single_csv_gzip_and_parquet_files() {
    let dir = tempfile::tempdir().unwrap();
    let csv_path = dir.path().join("orders.csv");
    std::fs::write(&csv_path, "id,amount\n1,10.5\n2,20.0\n").unwrap();
    let (out, err) = run_cli(&[
        csv_path.to_str().unwrap(),
        "-q",
        "SELECT count(*) AS n FROM orders",
        "-f",
        "csv",
    ]);
    assert!(err.is_empty(), "{err}");
    assert_eq!(out, "n\n2\n");

    let gz_path = dir.path().join("archive.csv.gz");
    std::fs::write(&gz_path, gzip_bytes("k,v\na,5\n")).unwrap();
    let (out, err) = run_cli(&[
        gz_path.to_str().unwrap(),
        "-q",
        "SELECT k, v FROM archive",
        "-f",
        "csv",
    ]);
    assert!(err.is_empty(), "{err}");
    assert_eq!(out, "k,v\na,5\n");

    let parquet_dir = parquet_fixture();
    let pq_path = parquet_dir.path().join("sales.parquet");
    let (out, err) = run_cli(&[
        pq_path.to_str().unwrap(),
        "-q",
        "SELECT count(*) AS n FROM sales",
        "-f",
        "csv",
    ]);
    assert!(err.is_empty(), "{err}");
    assert_eq!(out, "n\n3\n");

    let cli = Cli::parse_from([
        "sqlson",
        pq_path.to_str().unwrap(),
        "--delimiter",
        ";",
        "-q",
        "SELECT count(*) FROM sales",
    ]);
    let mut out = Vec::new();
    let mut err = Vec::new();
    let mut input = Cursor::new(Vec::new());
    let error = run_with(cli, &mut out, &mut err, &mut input).unwrap_err();
    assert!(error.to_string().contains("CSV sources only"), "{error}");
}

#[test]
fn pathless_fromless_query_runs_without_opening_cwd() {
    let (out, err) = run_cli(&["-q", "SELECT 1 + 2 AS total", "-f", "csv"]);
    assert!(err.is_empty(), "{err}");
    assert_eq!(out, "total\n3\n");
}

#[test]
fn queries_mixed_csv_and_parquet_directory_without_flag() {
    let dir = parquet_fixture();
    std::fs::write(
        dir.path().join("regions.csv"),
        "code,name\nnorth,North\nsouth,South\neast,East\n",
    )
    .unwrap();
    let (out, err) = run_cli(&[
        dir.path().to_str().unwrap(),
        "-q",
        "SELECT r.name, s.amount FROM sales s JOIN regions r ON s.region = r.code ORDER BY r.name",
        "-f",
        "csv",
    ]);
    assert!(err.is_empty(), "{err}");
    assert_eq!(out, "name,amount\nEast,\nNorth,10.5\nSouth,7.0\n");
}

#[test]
fn read_only_and_copy_sandbox_flags_block_mutations_and_escapes() {
    let dir = fixture();
    let outside = tempfile::tempdir().unwrap();
    let escaped = outside.path().join("leak.csv");
    let allowed = dir.path().join("out.csv");

    let cli = Cli::parse_from([
        "sqlson",
        dir.path().to_str().unwrap(),
        "--read-only",
        "-q",
        "CREATE TABLE t AS SELECT * FROM sales",
    ]);
    let mut out = Vec::new();
    let mut err = Vec::new();
    let mut input = Cursor::new(Vec::new());
    let error = run_with(cli, &mut out, &mut err, &mut input).unwrap_err();
    assert!(error.to_string().contains("read-only"), "{error}");
    assert!(!dir.path().join(".sqlson").exists());

    // --read-only with --copy-dir still permits exporting into allowed dir
    let (out_text, err_text) = run_cli(&[
        dir.path().to_str().unwrap(),
        "--read-only",
        "--copy-dir",
        dir.path().to_str().unwrap(),
        "-q",
        &format!("COPY sales TO '{}'", allowed.display()),
    ]);
    assert!(err_text.is_empty(), "{err_text}");
    assert!(out_text.contains("3 row(s) affected"), "{out_text}");
    assert!(allowed.exists());

    // --copy-dir blocks paths outside allowed dir
    let cli = Cli::parse_from([
        "sqlson",
        dir.path().to_str().unwrap(),
        "--copy-dir",
        dir.path().to_str().unwrap(),
        "-q",
        &format!("COPY sales TO '{}'", escaped.display()),
    ]);
    let mut out = Vec::new();
    let mut err = Vec::new();
    let mut input = Cursor::new(Vec::new());
    let error = run_with(cli, &mut out, &mut err, &mut input).unwrap_err();
    assert!(error.to_string().contains("escapes"), "{error}");
    assert!(!escaped.exists());

    // --no-copy blocks COPY even for pathless FROM-less queries
    let cli = Cli::parse_from([
        "sqlson",
        "--no-copy",
        "-q",
        &format!("COPY (SELECT 1) TO '{}'", escaped.display()),
    ]);
    let mut out = Vec::new();
    let mut err = Vec::new();
    let mut input = Cursor::new(Vec::new());
    let error = run_with(cli, &mut out, &mut err, &mut input).unwrap_err();
    assert!(error.to_string().contains("COPY is disabled"), "{error}");
}

#[test]
fn jsonl_and_ndjson_stream_rows_in_one_shot_file_and_repl() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("prices.csv"),
        "region,v\nnorth,123456789012345678901234567890.123456\nsouth,7\n",
    )
    .unwrap();

    let (out, err) = run_cli(&[
        dir.path().to_str().unwrap(),
        "-f",
        "jsonl",
        "-q",
        "SELECT region, v FROM prices ORDER BY region",
    ]);
    assert!(err.is_empty(), "{err}");
    let lines: Vec<&str> = out.lines().collect();
    assert_eq!(lines.len(), 2, "{out}");
    assert!(
        lines[0].contains("123456789012345678901234567890.123456"),
        "{}",
        lines[0]
    );
    let parsed: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
    assert_eq!(parsed["region"], "south");

    // --mode ndjson alias + -o file
    let out_file = dir.path().join("rows.ndjson");
    let (_, err) = run_cli(&[
        dir.path().to_str().unwrap(),
        "--mode",
        "ndjson",
        "-o",
        out_file.to_str().unwrap(),
        "-q",
        "SELECT region FROM prices ORDER BY region",
    ]);
    assert!(err.is_empty(), "{err}");
    let file_text = std::fs::read_to_string(&out_file).unwrap();
    assert_eq!(file_text.lines().count(), 2, "{file_text}");

    // REPL .mode jsonl
    let (repl_out, repl_err) = run_repl(
        &dir,
        &[],
        ".mode jsonl\nSELECT region FROM prices ORDER BY region LIMIT 1;\n",
    );
    assert!(repl_err.is_empty(), "{repl_err}");
    let row: serde_json::Value = serde_json::from_str(repl_out.trim()).unwrap();
    assert_eq!(row["region"], "north");
}

#[test]
fn structured_json_errors_cover_cli_sql_csv_policy_and_limits() {
    let dir = tempfile::tempdir().unwrap();
    let bad_csv = dir.path().join("bad.csv");
    std::fs::write(&bad_csv, "id,amount\n1,10\n2,oops\n").unwrap();

    // CSV error includes path, line, and column
    let cli = Cli::parse_from([
        "sqlson",
        dir.path().to_str().unwrap(),
        "--sample-rows",
        "1",
        "--error-format",
        "json",
        "-q",
        "SELECT amount FROM bad",
    ]);
    let mut out = Vec::new();
    let mut err = Vec::new();
    let mut input = Cursor::new(Vec::new());
    assert!(run_with(cli, &mut out, &mut err, &mut input).is_err());
    let json: serde_json::Value = serde_json::from_str(std::str::from_utf8(&err).unwrap()).unwrap();
    assert_eq!(json["error"]["kind"], "csv");
    assert_eq!(json["error"]["line"], 3);
    assert_eq!(json["error"]["column"], 2);
    assert!(
        json["error"]["path"].as_str().unwrap().ends_with("bad.csv"),
        "{json}"
    );

    // Syntax error includes line & column
    let cli = Cli::parse_from(["sqlson", "--error-format", "json", "-q", "SELECT FROM"]);
    let mut out = Vec::new();
    let mut err = Vec::new();
    let mut input = Cursor::new(Vec::new());
    assert!(run_with(cli, &mut out, &mut err, &mut input).is_err());
    let json: serde_json::Value = serde_json::from_str(std::str::from_utf8(&err).unwrap()).unwrap();
    assert_eq!(json["error"]["kind"], "syntax");
    assert!(json["error"]["line"].is_u64());

    // Resource limit error from --max-rows
    let dir2 = fixture();
    let cli = Cli::parse_from([
        "sqlson",
        dir2.path().to_str().unwrap(),
        "--max-rows",
        "1",
        "--error-format",
        "json",
        "-q",
        "SELECT * FROM sales",
    ]);
    let mut out = Vec::new();
    let mut err = Vec::new();
    let mut input = Cursor::new(Vec::new());
    assert!(run_with(cli, &mut out, &mut err, &mut input).is_err());
    let json: serde_json::Value = serde_json::from_str(std::str::from_utf8(&err).unwrap()).unwrap();
    assert_eq!(json["error"]["kind"], "resource_limit");

    // Unsupported error from --read-only
    let cli = Cli::parse_from([
        "sqlson",
        dir2.path().to_str().unwrap(),
        "--read-only",
        "--error-format",
        "json",
        "-q",
        "DROP TABLE sales",
    ]);
    let mut out = Vec::new();
    let mut err = Vec::new();
    let mut input = Cursor::new(Vec::new());
    assert!(run_with(cli, &mut out, &mut err, &mut input).is_err());
    let json: serde_json::Value = serde_json::from_str(std::str::from_utf8(&err).unwrap()).unwrap();
    assert_eq!(json["error"]["kind"], "unsupported");

    // CLI error from invalid --timeout
    let cli = Cli::parse_from([
        "sqlson",
        dir2.path().to_str().unwrap(),
        "--timeout",
        "0s",
        "--error-format",
        "json",
        "-q",
        "SELECT 1",
    ]);
    let mut out = Vec::new();
    let mut err = Vec::new();
    let mut input = Cursor::new(Vec::new());
    assert!(run_with(cli, &mut out, &mut err, &mut input).is_err());
    let json: serde_json::Value = serde_json::from_str(std::str::from_utf8(&err).unwrap()).unwrap();
    assert_eq!(json["error"]["kind"], "cli");
}

#[test]
fn lineage_flag_exposes_file_and_line_and_rejects_parquet() {
    let dir = fixture();
    let (out, err) = run_cli(&[
        dir.path().to_str().unwrap(),
        "--lineage",
        "-f",
        "jsonl",
        "-q",
        "SELECT region, _file, _line FROM sales ORDER BY _line",
    ]);
    assert!(err.is_empty(), "{err}");
    let rows: Vec<serde_json::Value> = out
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["_line"], 2);
    assert_eq!(rows[2]["_line"], 4);
    assert!(
        rows[0]["_file"].as_str().unwrap().ends_with("sales.csv"),
        "{}",
        rows[0]
    );

    let parquet_dir = parquet_fixture();
    let cli = Cli::parse_from([
        "sqlson",
        parquet_dir.path().to_str().unwrap(),
        "--parquet",
        "--lineage",
        "-q",
        "SELECT count(*) FROM sales",
    ]);
    let mut out = Vec::new();
    let mut err = Vec::new();
    let mut input = Cursor::new(Vec::new());
    let error = run_with(cli, &mut out, &mut err, &mut input).unwrap_err();
    assert!(error.to_string().contains("--lineage"), "{error}");
}

#[test]
fn parses_duration_and_byte_size_flags() {
    assert_eq!(parse_duration("500ms").unwrap(), Duration::from_millis(500));
    assert_eq!(parse_duration("1.5s").unwrap(), Duration::from_millis(1500));
    assert_eq!(parse_duration("2m").unwrap(), Duration::from_secs(120));
    assert!(parse_duration("0s").is_err());
    assert!(parse_duration("5h").is_err());

    assert_eq!(parse_byte_size("1024").unwrap(), 1024);
    assert_eq!(parse_byte_size("64KiB").unwrap(), 64 * 1024);
    assert_eq!(parse_byte_size("10MB").unwrap(), 10_000_000);
    assert_eq!(parse_byte_size("2MiB").unwrap(), 2 * 1024 * 1024);
    assert!(parse_byte_size("0B").is_err());
    assert!(parse_byte_size("5XB").is_err());
}
