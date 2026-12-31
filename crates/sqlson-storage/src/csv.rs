//! Minimal CSV record reader.
//!
//! The reader works over the file bytes (mapped or buffered) and records field
//! boundaries instead of allocating strings. Only projected columns are decoded
//! by the scan, and text is only copied when a quoted field contains escaped
//! quotes.

use std::borrow::Cow;
use std::path::{Path, PathBuf};

use sqlson_types::{Error, Result};

/// Byte range and starting line of one field inside the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RawField {
    pub(crate) start: usize,
    pub(crate) end: usize,
    pub(crate) line: usize,
    pub(crate) quoted: bool,
}

/// Splits a byte buffer into CSV records.
#[derive(Debug)]
pub(crate) struct RecordReader<'a> {
    data: &'a [u8],
    position: usize,
    delimiter: u8,
    path: PathBuf,
    line: usize,
    record_line: usize,
}

impl<'a> RecordReader<'a> {
    pub(crate) fn new(data: &'a [u8], delimiter: u8, path: &Path) -> Self {
        Self::at(data, 0, delimiter, path, 1)
    }

    pub(crate) fn at(
        data: &'a [u8],
        position: usize,
        delimiter: u8,
        path: &Path,
        line: usize,
    ) -> Self {
        Self {
            data,
            position,
            delimiter,
            path: path.to_path_buf(),
            line,
            record_line: line,
        }
    }

    pub(crate) fn position(&self) -> usize {
        self.position
    }

    pub(crate) fn line(&self) -> usize {
        self.line
    }

    pub(crate) fn record_line(&self) -> usize {
        self.record_line
    }

    /// Reads the next record into `fields`.
    ///
    /// Returns `false` at end of input. Blank lines are skipped.
    pub(crate) fn next_record(&mut self, fields: &mut Vec<RawField>) -> Result<bool> {
        loop {
            if self.position >= self.data.len() {
                return Ok(false);
            }
            if self.data[self.position] == b'\n' {
                self.position += 1;
                self.line += 1;
                continue;
            }
            if self.data[self.position] == b'\r' && self.data.get(self.position + 1) == Some(&b'\n')
            {
                self.position += 2;
                self.line += 1;
                continue;
            }
            break;
        }

        fields.clear();
        self.record_line = self.line;
        loop {
            let field_column = fields.len() + 1;
            let (field, terminator) = self.read_field(field_column)?;
            fields.push(field);
            match terminator {
                Some(byte) => {
                    self.position += 1;
                    if byte == b'\n' {
                        self.line += 1;
                        return Ok(true);
                    }
                }
                None => return Ok(true),
            }
        }
    }

    fn read_field(&mut self, field_column: usize) -> Result<(RawField, Option<u8>)> {
        let field_line = self.line;
        if self.data.get(self.position) == Some(&b'"') {
            self.position += 1;
            let start = self.position;
            loop {
                match self.data.get(self.position) {
                    None => {
                        return Err(Error::csv_at(
                            &self.path,
                            field_line,
                            field_column,
                            "unterminated quoted field",
                        ));
                    }
                    Some(b'"') => {
                        if self.data.get(self.position + 1) == Some(&b'"') {
                            self.position += 2;
                            continue;
                        }
                        let end = self.position;
                        self.position += 1;
                        let terminator = match self.data.get(self.position) {
                            Some(&byte) if byte == self.delimiter || byte == b'\n' => Some(byte),
                            Some(&b'\r') if self.data.get(self.position + 1) == Some(&b'\n') => {
                                Some(b'\r')
                            }
                            None => None,
                            Some(&byte) => {
                                return Err(Error::csv_at(
                                    &self.path,
                                    self.line,
                                    field_column,
                                    format!(
                                        "unexpected character '{}' after closing quote",
                                        char::from(byte)
                                    ),
                                ));
                            }
                        };
                        if terminator == Some(b'\r') {
                            self.position += 1;
                        }
                        return Ok((
                            RawField {
                                start,
                                end,
                                line: field_line,
                                quoted: true,
                            },
                            terminator.map(|byte| if byte == b'\r' { b'\n' } else { byte }),
                        ));
                    }
                    Some(&b'\n') => {
                        self.line += 1;
                        self.position += 1;
                    }
                    Some(_) => self.position += 1,
                }
            }
        }

        let start = self.position;
        while let Some(&byte) = self.data.get(self.position) {
            if byte == self.delimiter || byte == b'\n' {
                break;
            }
            self.position += 1;
        }
        let mut end = self.position;
        if end > start && self.data.get(end - 1) == Some(&b'\r') {
            end -= 1;
        }
        let terminator = self.data.get(self.position).copied();
        Ok((
            RawField {
                start,
                end,
                line: field_line,
                quoted: false,
            },
            terminator,
        ))
    }
}

/// True when `text` exactly matches one of `markers`.
pub(crate) fn is_null_marker(markers: &[String], text: &str) -> bool {
    markers.iter().any(|marker| marker == text)
}

/// Decodes a field as UTF-8, undoing doubled quotes in quoted fields.
pub(crate) fn decode_field(
    data: &[u8],
    field: RawField,
) -> std::result::Result<Cow<'_, str>, String> {
    let bytes = data
        .get(field.start..field.end)
        .ok_or_else(|| "field range is out of bounds".to_string())?;
    let text = std::str::from_utf8(bytes).map_err(|error| format!("invalid UTF-8: {error}"))?;
    if field.quoted && text.contains("\"\"") {
        Ok(Cow::Owned(text.replace("\"\"", "\"")))
    } else {
        Ok(Cow::Borrowed(text))
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    fn records(input: &str, delimiter: u8) -> Vec<Vec<String>> {
        let mut reader = RecordReader::new(input.as_bytes(), delimiter, Path::new("test.csv"));
        let mut fields = Vec::new();
        let mut records = Vec::new();
        while reader.next_record(&mut fields).unwrap() {
            records.push(
                fields
                    .iter()
                    .map(|field| decode_field(input.as_bytes(), *field).unwrap().into_owned())
                    .collect(),
            );
        }
        records
    }

    #[test]
    fn reads_plain_records() {
        assert_eq!(
            records("a,b,c\n1,2,3\n", b','),
            vec![
                vec!["a".to_string(), "b".into(), "c".into()],
                vec!["1".to_string(), "2".into(), "3".into()],
            ]
        );
    }

    #[test]
    fn handles_quotes_commas_and_newlines() {
        let input = "name,note\n\"a,b\",\"line one\nline two\"\n";
        assert_eq!(
            records(input, b','),
            vec![
                vec!["name".to_string(), "note".into()],
                vec!["a,b".to_string(), "line one\nline two".into()],
            ]
        );
    }

    #[test]
    fn unescapes_doubled_quotes() {
        assert_eq!(
            records("x\n\"say \"\"hi\"\"\"\n", b',')[1],
            vec!["say \"hi\"".to_string()]
        );
    }

    #[test]
    fn skips_blank_lines_and_handles_crlf() {
        assert_eq!(
            records("a,b\r\n\r\n1,2\r\n", b','),
            vec![
                vec!["a".to_string(), "b".into()],
                vec!["1".to_string(), "2".into()],
            ]
        );
    }

    #[test]
    fn supports_other_delimiters() {
        assert_eq!(
            records("a;b\n1;2\n", b';'),
            vec![
                vec!["a".to_string(), "b".into()],
                vec!["1".to_string(), "2".into()]
            ]
        );
    }

    #[test]
    fn reports_unterminated_quote() {
        let mut reader = RecordReader::new(b"a\n\"oops", b',', Path::new("test.csv"));
        let mut fields = Vec::new();
        assert!(reader.next_record(&mut fields).is_ok());
        let error = reader.next_record(&mut fields).unwrap_err();
        assert!(
            error.to_string().contains("unterminated quoted field"),
            "{error}"
        );
    }
}
