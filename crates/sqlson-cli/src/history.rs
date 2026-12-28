//! File-backed REPL history.
//!
//! History entries are stored one per line. Multi-line statements are
//! normalized to a single line so the file stays easy to read and every entry
//! can be recalled and edited as one line in the REPL.

use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::PathBuf;

const MAX_HISTORY: usize = 1000;
const COMPACT_THRESHOLD: usize = MAX_HISTORY * 2;

/// In-memory and optionally file-backed command history.
#[derive(Debug, Default)]
pub(crate) struct History {
    path: Option<PathBuf>,
    entries: Vec<String>,
    disk_lines: usize,
}

impl History {
    /// Loads history from `path`, if present.
    ///
    /// A missing file is treated as empty history; other read errors are
    /// returned so the caller can warn without failing the REPL.
    pub(crate) fn load(path: Option<PathBuf>) -> (Self, Option<io::Error>) {
        let mut entries = Vec::new();
        let mut disk_lines = 0usize;
        let mut error = None;
        if let Some(path) = &path {
            match std::fs::read_to_string(path) {
                Ok(contents) => {
                    for line in contents.lines() {
                        disk_lines += 1;
                        if let Some(entry) = normalize_entry(line) {
                            if entries.last() != Some(&entry) {
                                entries.push(entry);
                            }
                        }
                    }
                    if entries.len() > MAX_HISTORY {
                        entries.drain(0..entries.len() - MAX_HISTORY);
                    }
                }
                Err(read_error) if read_error.kind() == io::ErrorKind::NotFound => {}
                Err(read_error) => error = Some(read_error),
            }
        }
        (
            Self {
                path,
                entries,
                disk_lines,
            },
            error,
        )
    }

    /// Previously recorded entries, oldest first.
    pub(crate) fn entries(&self) -> &[String] {
        &self.entries
    }

    /// Records a command or statement, appending it to the backing file.
    ///
    /// Empty entries and consecutive duplicates are ignored.
    pub(crate) fn record(&mut self, entry: &str) -> io::Result<()> {
        let Some(entry) = normalize_entry(entry) else {
            return Ok(());
        };
        if self.entries.last() == Some(&entry) {
            return Ok(());
        }
        self.entries.push(entry.clone());
        if self.entries.len() > MAX_HISTORY {
            self.entries.remove(0);
        }
        if let Some(path) = &self.path {
            if let Some(parent) = path.parent() {
                if !parent.as_os_str().is_empty() {
                    std::fs::create_dir_all(parent)?;
                }
            }
            self.disk_lines += 1;
            if self.disk_lines > COMPACT_THRESHOLD {
                let mut file = open_private_file(path, false)?;
                for item in &self.entries {
                    writeln!(file, "{item}")?;
                }
                self.disk_lines = self.entries.len();
            } else {
                let mut file = open_private_file(path, true)?;
                writeln!(file, "{entry}")?;
            }
        }
        Ok(())
    }
}

fn open_private_file(path: &std::path::Path, append: bool) -> io::Result<std::fs::File> {
    let mut options = OpenOptions::new();
    options.create(true).write(true);
    if append {
        options.append(true);
    } else {
        options.truncate(true);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

fn normalize_entry(entry: &str) -> Option<String> {
    let lines: Vec<&str> = entry
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();
    if lines.is_empty() {
        None
    } else {
        Some(lines.join(" "))
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    #[test]
    fn loads_existing_history_and_appends_new_entries() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("nested").join("history");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, "SELECT 1;\n.mode csv\n").unwrap();

        let (mut history, error) = History::load(Some(path.clone()));
        assert!(error.is_none());
        assert_eq!(history.entries(), ["SELECT 1;", ".mode csv"]);

        history.record("SELECT 2;").unwrap();
        history.record("SELECT 2;").unwrap();
        assert_eq!(history.entries(), ["SELECT 1;", ".mode csv", "SELECT 2;"]);
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "SELECT 1;\n.mode csv\nSELECT 2;\n"
        );
    }

    #[test]
    fn normalizes_multiline_entries_and_creates_missing_parents() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("state").join("history");
        let (mut history, error) = History::load(Some(path.clone()));
        assert!(error.is_none());

        history
            .record("  SELECT\n  region\n\n  FROM sales; ")
            .unwrap();
        history.record("   \n\t").unwrap();
        assert_eq!(history.entries(), ["SELECT region FROM sales;"]);
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "SELECT region FROM sales;\n"
        );
    }

    #[test]
    fn missing_file_is_empty_history_and_none_disables_persistence() {
        let directory = tempfile::tempdir().unwrap();
        let missing = directory.path().join("history");
        let (history, error) = History::load(Some(missing));
        assert!(error.is_none());
        assert!(history.entries().is_empty());

        let (mut disabled, error) = History::load(None);
        assert!(error.is_none());
        disabled.record("SELECT 1;").unwrap();
        assert_eq!(disabled.entries(), ["SELECT 1;"]);
        assert!(!directory.path().join("history").exists());
    }
}
