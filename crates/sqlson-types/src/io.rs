//! Filesystem and CSV utility helpers shared across sqlson crates.

use std::fs::{self, File, OpenOptions};
use std::io::ErrorKind;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::{Error, Result};

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);
const MAX_TEMP_ATTEMPTS: usize = 64;

/// Writes a file atomically through a newly created sibling temporary file,
/// syncing both the file and its parent directory before/after rename.
///
/// Uses `create_new(true)` so pre-existing symlinks or colliding temporary
/// filenames are never followed or overwritten.
pub fn write_atomic<T>(path: &Path, write_fn: impl FnOnce(&Path, File) -> Result<T>) -> Result<T> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| Error::semantic(format!("'{}' is not a valid file path", path.display())))?;
    fs::create_dir_all(parent).map_err(|error| Error::io(parent, error))?;

    let pid = std::process::id();
    let mut created = None;
    for _ in 0..MAX_TEMP_ATTEMPTS {
        let counter = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let temp_path = parent.join(format!(".{file_name}.tmp-{pid}-{counter}"));
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp_path)
        {
            Ok(file) => {
                created = Some((temp_path, file));
                break;
            }
            Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(Error::io(&temp_path, error)),
        }
    }

    let (temp_path, file) = created.ok_or_else(|| {
        Error::io(
            path,
            std::io::Error::new(
                ErrorKind::AlreadyExists,
                "could not allocate a unique temporary file",
            ),
        )
    })?;

    let sync_handle = file
        .try_clone()
        .map_err(|error| Error::io(&temp_path, error))?;

    let outcome = write_fn(&temp_path, file).and_then(|value| {
        sync_handle
            .sync_all()
            .map_err(|error| Error::io(&temp_path, error))?;
        Ok(value)
    });

    match outcome {
        Ok(value) => {
            if let Err(error) = fs::rename(&temp_path, path) {
                let _ = fs::remove_file(&temp_path);
                return Err(Error::io(path, error));
            }
            sync_directory(parent);
            Ok(value)
        }
        Err(error) => {
            let _ = fs::remove_file(&temp_path);
            Err(error)
        }
    }
}

/// Best-effort `fsync` of a directory after a rename or unlink.
///
/// Platforms or filesystems that do not support syncing directory descriptors
/// ignore the call.
pub fn sync_directory(directory: &Path) {
    if let Ok(handle) = File::open(directory) {
        let _ = handle.sync_all();
    }
}

/// Validates a CSV field delimiter byte.
///
/// Rejects non-ASCII bytes and control/quote bytes (`"`, `\n`, `\r`, `\0`)
/// that conflict with RFC 4180 record framing.
pub fn validate_csv_delimiter(delimiter: u8) -> Result<u8> {
    if !delimiter.is_ascii() || matches!(delimiter, b'"' | b'\n' | b'\r' | b'\0') {
        return Err(Error::semantic(format!(
            "invalid CSV delimiter byte 0x{delimiter:02x}; delimiter must be an ASCII character other than '\"', '\\n', '\\r' or NUL"
        )));
    }
    Ok(delimiter)
}

/// Quotes a CSV field if it contains `delimiter`, double quotes, or newlines.
#[must_use]
pub fn csv_quote_field(text: &str, delimiter: u8) -> String {
    let delimiter_char = char::from(delimiter);
    let needs_quotes = text
        .chars()
        .any(|character| character == delimiter_char || matches!(character, '"' | '\n' | '\r'));
    if needs_quotes {
        format!("\"{}\"", text.replace('"', "\"\""))
    } else {
        text.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_invalid_csv_delimiters() {
        for bad in [b'"', b'\n', b'\r', b'\0', 0x80] {
            assert!(validate_csv_delimiter(bad).is_err(), "byte 0x{bad:02x}");
        }
        for good in *b",;\t|" {
            assert_eq!(validate_csv_delimiter(good).unwrap(), good);
        }
    }

    #[test]
    fn quotes_csv_fields_when_needed() {
        assert_eq!(csv_quote_field("plain", b','), "plain");
        assert_eq!(csv_quote_field("a,b", b','), "\"a,b\"");
        assert_eq!(csv_quote_field("say \"hi\"", b','), "\"say \"\"hi\"\"\"");
        assert_eq!(csv_quote_field("a;b", b';'), "\"a;b\"");
    }
}
