//! End-to-end CLI tests that drive the built `sqlson` binary over pipes.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::io::Write;
use std::process::{Command, Output, Stdio};

fn fixture() -> tempfile::TempDir {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(
        directory.path().join("sales.csv"),
        "region,amount\nnorth,10.5\nsouth,7\neast,22\n",
    )
    .unwrap();
    directory
}

fn run_binary(args: &[&str], input: &str) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_sqlson"))
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    child.wait_with_output().unwrap()
}

fn stdout(output: &Output) -> String {
    String::from_utf8(output.stdout.clone()).unwrap()
}

fn stderr(output: &Output) -> String {
    String::from_utf8(output.stderr.clone()).unwrap()
}

#[test]
fn one_shot_output_flag_writes_result_file() {
    let directory = fixture();
    let output_path = directory.path().join("result.csv");
    let output = run_binary(
        &[
            directory.path().to_str().unwrap(),
            "-q",
            "SELECT region FROM sales ORDER BY region",
            "--mode",
            "csv",
            "--output",
            output_path.to_str().unwrap(),
        ],
        "",
    );
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(stdout(&output).is_empty(), "{}", stdout(&output));
    assert!(stderr(&output).is_empty(), "{}", stderr(&output));
    assert_eq!(
        std::fs::read_to_string(&output_path).unwrap(),
        "region\neast\nnorth\nsouth\n"
    );
}

#[test]
fn piped_repl_supports_mode_output_and_history() {
    let directory = fixture();
    let output_path = directory.path().join("count.json");
    let history_path = directory.path().join("state").join("history");
    let input = format!(
        "\
.mode json
.output {}
SELECT count(*) AS n FROM sales;
.output stdout
.mode csv
SELECT region FROM sales ORDER BY region;
.quit
",
        output_path.display()
    );
    let output = run_binary(
        &[
            directory.path().to_str().unwrap(),
            "--history-file",
            history_path.to_str().unwrap(),
        ],
        &input,
    );
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(stderr(&output).is_empty(), "{}", stderr(&output));
    let out = stdout(&output);
    assert!(!out.contains("sqlson>"), "{out}");
    assert!(!out.contains("for commands"), "{out}");
    assert!(
        out.contains("region\neast\nnorth\nsouth\n"),
        "expected CSV output after resetting .output: {out}"
    );

    let written = std::fs::read_to_string(&output_path).unwrap();
    let value: serde_json::Value = serde_json::from_str(&written).unwrap();
    assert_eq!(value[0]["n"], 3);

    let history = std::fs::read_to_string(&history_path).unwrap();
    assert!(
        history.starts_with(".mode json\n.output "),
        "history: {history}"
    );
    assert!(
        history.contains("SELECT count(*) AS n FROM sales;\n"),
        "history: {history}"
    );
    assert!(history.ends_with(".mode csv\nSELECT region FROM sales ORDER BY region;\n"));
}

#[test]
fn piped_repl_help_lists_new_commands() {
    let directory = fixture();
    let output = run_binary(&[directory.path().to_str().unwrap()], ".help\n.quit\n");
    assert!(output.status.success(), "{}", stderr(&output));
    let out = stdout(&output);
    assert!(out.contains(".mode [table|csv|json|jsonl]"), "{out}");
    assert!(out.contains(".output [FILE|stdout]"), "{out}");
    assert!(out.contains("Tab completes"), "{out}");
}

#[test]
fn invalid_mode_reports_error_and_keeps_current_format() {
    let directory = fixture();
    let output = run_binary(
        &[directory.path().to_str().unwrap()],
        ".mode nope\nSELECT count(*) AS n FROM sales;\n.quit\n",
    );
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("unknown mode 'nope'"),
        "{}",
        stderr(&output)
    );
    assert!(stdout(&output).contains("n\n-\n3\n"), "{}", stdout(&output));
}

#[test]
fn pathless_fromless_query_works_in_directory_with_bad_csv() {
    let directory = tempfile::tempdir().unwrap();
    // Unclosed quote would fail directory discovery if cwd were opened.
    std::fs::write(directory.path().join("broken.csv"), "a,b\n\"unterminated").unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_sqlson"))
        .current_dir(directory.path())
        .args(["-q", "SELECT 2 * 21 AS answer", "-f", "csv"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(stderr(&output).is_empty(), "{}", stderr(&output));
    assert_eq!(stdout(&output), "answer\n42\n");
}
