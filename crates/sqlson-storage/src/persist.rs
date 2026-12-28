//! On-disk table checkpoints and the write-ahead log.
//!
//! The internal directory layout is:
//!
//! - `.sqlson/wal.log`: append-only commit log. Each line is one complete
//!   committed statement record with a checksum. A partial or corrupt trailing
//!   line is treated as an interrupted write and truncated on open.
//! - `.sqlson/tables/<hex-name>.tbl`: checkpoint images of written tables.
//!   They are written to a temporary file, synced and atomically renamed, and
//!   carry the LSN they include so recovery skips WAL records already applied.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use sqlson_types::{
    DataType, Date, Decimal, Error, Field, Result, Schema, Timestamp, Value, sync_directory,
    write_atomic,
};

const TABLE_MAGIC_V1: &[u8] = b"SQLSON_TABLE_V1";
const TABLE_MAGIC_V2: &[u8] = b"SQLSON_TABLE_V2";
const WAL_MAGIC: &str = "SQLSON_WAL_V1";
const MAX_PREALLOC: usize = 4096;

/// Decoded table checkpoint.
#[derive(Debug)]
pub(crate) struct TableFile {
    pub(crate) name: String,
    pub(crate) lsn: u64,
    pub(crate) schema: Schema,
    pub(crate) rows: Vec<Vec<Value>>,
}

/// One committed WAL record.
#[derive(Debug)]
pub(crate) enum WalRecord {
    Create {
        lsn: u64,
        name: String,
        schema: Schema,
        rows: Vec<Vec<Value>>,
    },
    Insert {
        lsn: u64,
        name: String,
        rows: Vec<Vec<Value>>,
    },
    Drop {
        lsn: u64,
        name: String,
    },
}

impl WalRecord {
    pub(crate) fn lsn(&self) -> u64 {
        match self {
            Self::Create { lsn, .. } | Self::Insert { lsn, .. } | Self::Drop { lsn, .. } => *lsn,
        }
    }
}

/// Result of reading a WAL file.
#[derive(Debug)]
pub(crate) struct WalContents {
    pub(crate) records: Vec<WalRecord>,
    pub(crate) valid_len: u64,
    pub(crate) total_len: u64,
}

/// Directory holding internal persistence files.
pub(crate) fn internal_dir(root: &Path) -> PathBuf {
    root.join(".sqlson")
}

/// Directory holding table checkpoints.
pub(crate) fn tables_dir(root: &Path) -> PathBuf {
    internal_dir(root).join("tables")
}

/// Path of the WAL file.
pub(crate) fn wal_path(root: &Path) -> PathBuf {
    internal_dir(root).join("wal.log")
}

/// Path of a table checkpoint.
pub(crate) fn table_path(root: &Path, name: &str) -> PathBuf {
    tables_dir(root).join(format!("{}.tbl", hex_encode(name.as_bytes())))
}

/// Writes a table checkpoint atomically through a synced temporary file.
pub(crate) fn write_table_file<'a, I>(
    root: &Path,
    name: &str,
    lsn: u64,
    schema: &Schema,
    row_count: usize,
    rows: I,
) -> Result<()>
where
    I: IntoIterator<Item = &'a Vec<Value>>,
{
    let bytes = encode_table_file(name, lsn, schema, row_count, rows)?;
    let final_path = table_path(root, name);
    write_atomic(&final_path, |temp_path, mut file| {
        file.write_all(&bytes)
            .map_err(|error| Error::io(temp_path, error))
    })
}

pub(crate) fn remove_table_file(root: &Path, name: &str) -> Result<()> {
    let path = table_path(root, name);
    match fs::remove_file(&path) {
        Ok(()) => {
            sync_directory(&tables_dir(root));
            Ok(())
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(Error::io(&path, error)),
    }
}

/// Reads all `.tbl` checkpoints in the internal table directory.
pub(crate) fn read_table_files(root: &Path) -> Result<Vec<TableFile>> {
    let directory = tables_dir(root);
    let entries = match fs::read_dir(&directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(Error::io(&directory, error)),
    };
    let mut tables = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|error| Error::io(&directory, error))?;
        let path = entry.path();
        if path.extension().and_then(|extension| extension.to_str()) != Some("tbl") {
            continue;
        }
        let file_type = entry.file_type().map_err(|error| Error::io(&path, error))?;
        if !file_type.is_file() {
            continue;
        }
        tables.push(read_table_file(&path)?);
    }
    Ok(tables)
}

fn read_table_file(path: &Path) -> Result<TableFile> {
    let bytes = fs::read(path).map_err(|error| Error::io(path, error))?;
    decode_table_file(&bytes).map_err(|message| {
        Error::Internal(format!(
            "corrupt written table file '{}': {message}",
            path.display()
        ))
    })
}

/// Appends a `Create` record to the WAL and syncs it.
pub(crate) fn append_wal_create(
    root: &Path,
    lsn: u64,
    name: &str,
    schema: &Schema,
    rows: &[Vec<Value>],
) -> Result<()> {
    let mut payload = Vec::new();
    payload.push(1);
    push_str(&mut payload, name)?;
    push_schema(&mut payload, schema)?;
    push_rows(&mut payload, rows, Some(schema.len()))?;
    append_wal_record(root, lsn, &payload)
}

/// Appends an `Insert` record to the WAL and syncs it.
pub(crate) fn append_wal_insert(
    root: &Path,
    lsn: u64,
    name: &str,
    rows: &[Vec<Value>],
) -> Result<()> {
    let mut payload = Vec::new();
    payload.push(2);
    push_str(&mut payload, name)?;
    push_rows(&mut payload, rows, None)?;
    append_wal_record(root, lsn, &payload)
}

/// Appends a `Drop` record to the WAL and syncs it.
pub(crate) fn append_wal_drop(root: &Path, lsn: u64, name: &str) -> Result<()> {
    let mut payload = Vec::new();
    payload.push(3);
    push_str(&mut payload, name)?;
    append_wal_record(root, lsn, &payload)
}

fn append_wal_record(root: &Path, lsn: u64, payload: &[u8]) -> Result<()> {
    let directory = internal_dir(root);
    fs::create_dir_all(&directory).map_err(|error| Error::io(&directory, error))?;
    let path = wal_path(root);
    let checksum = checksum(payload);
    let line = format!(
        "{WAL_MAGIC}\t{lsn}\t{checksum:016x}\t{}\n",
        hex_encode(payload)
    );
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .map_err(|error| Error::io(&path, error))?;
    file.write_all(line.as_bytes())
        .map_err(|error| Error::io(&path, error))?;
    file.sync_all().map_err(|error| Error::io(&path, error))?;
    sync_directory(&directory);
    Ok(())
}

/// Reads valid records from the WAL, stopping at the first incomplete line.
pub(crate) fn read_wal(root: &Path) -> Result<WalContents> {
    let path = wal_path(root);
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(WalContents {
                records: Vec::new(),
                valid_len: 0,
                total_len: 0,
            });
        }
        Err(error) => return Err(Error::io(&path, error)),
    };
    let mut records: Vec<WalRecord> = Vec::new();
    let mut start = 0usize;
    while start < bytes.len() {
        let Some(offset) = bytes[start..].iter().position(|byte| *byte == b'\n') else {
            break;
        };
        let end = start + offset;
        let Some(record) = parse_wal_line(&bytes[start..end]) else {
            break;
        };
        if let Some(previous) = records.last() {
            if record.lsn() <= previous.lsn() {
                break;
            }
        }
        records.push(record);
        start = end + 1;
    }
    Ok(WalContents {
        records,
        valid_len: start as u64,
        total_len: bytes.len() as u64,
    })
}

/// Truncates an interrupted tail from the WAL after recovering its prefix.
pub(crate) fn truncate_wal(root: &Path, valid_len: u64) -> Result<()> {
    let path = wal_path(root);
    let file = OpenOptions::new()
        .write(true)
        .open(&path)
        .map_err(|error| Error::io(&path, error))?;
    file.set_len(valid_len)
        .map_err(|error| Error::io(&path, error))?;
    file.sync_all().map_err(|error| Error::io(&path, error))?;
    Ok(())
}

fn parse_wal_line(line: &[u8]) -> Option<WalRecord> {
    let text = std::str::from_utf8(line).ok()?;
    let mut parts = text.split('\t');
    let magic = parts.next()?;
    if magic != WAL_MAGIC {
        return None;
    }
    let lsn = parts.next()?.parse::<u64>().ok()?;
    if lsn == 0 {
        return None;
    }
    let checksum_text = parts.next()?;
    if checksum_text.len() != 16 {
        return None;
    }
    let expected = u64::from_str_radix(checksum_text, 16).ok()?;
    let payload = hex_decode(parts.next()?)?;
    if parts.next().is_some() || checksum(&payload) != expected {
        return None;
    }
    let mut cursor = Cursor::new(&payload);
    let kind = cursor.read_u8().ok()?;
    let name = cursor.read_str().ok()?;
    let record = match kind {
        1 => {
            let schema = cursor.read_schema().ok()?;
            let rows = cursor.read_rows().ok()?;
            if rows.iter().any(|row| row.len() != schema.len()) {
                return None;
            }
            WalRecord::Create {
                lsn,
                name,
                schema,
                rows,
            }
        }
        2 => {
            let rows = cursor.read_rows().ok()?;
            WalRecord::Insert { lsn, name, rows }
        }
        3 => WalRecord::Drop { lsn, name },
        _ => return None,
    };
    if cursor.remaining() != 0 {
        return None;
    }
    Some(record)
}

fn encode_table_file<'a, I>(
    name: &str,
    lsn: u64,
    schema: &Schema,
    row_count: usize,
    rows: I,
) -> Result<Vec<u8>>
where
    I: IntoIterator<Item = &'a Vec<Value>>,
{
    let mut body = Vec::new();
    body.extend_from_slice(&lsn.to_le_bytes());
    push_str(&mut body, name)?;
    push_schema(&mut body, schema)?;
    let count = u64::try_from(row_count)
        .map_err(|_| Error::Internal("row count does not fit in u64".to_string()))?;
    body.extend_from_slice(&count.to_le_bytes());
    let mut written = 0usize;
    for row in rows {
        if row.len() != schema.len() {
            return Err(Error::Internal(format!(
                "row has {} values but schema has {} fields",
                row.len(),
                schema.len()
            )));
        }
        for value in row {
            push_value(&mut body, value)?;
        }
        written += 1;
    }
    if written != row_count {
        return Err(Error::Internal(format!(
            "expected {row_count} rows for table checkpoint, found {written}"
        )));
    }
    let digest = checksum(&body);
    let mut bytes = Vec::with_capacity(TABLE_MAGIC_V2.len() + 8 + body.len());
    bytes.extend_from_slice(TABLE_MAGIC_V2);
    bytes.extend_from_slice(&digest.to_le_bytes());
    bytes.extend_from_slice(&body);
    Ok(bytes)
}

fn decode_table_file(bytes: &[u8]) -> std::result::Result<TableFile, String> {
    let body = if let Some(rest) = bytes.strip_prefix(TABLE_MAGIC_V2) {
        if rest.len() < 8 {
            return Err("truncated table file checksum".to_string());
        }
        let mut checksum_bytes = [0u8; 8];
        checksum_bytes.copy_from_slice(&rest[..8]);
        let expected = u64::from_le_bytes(checksum_bytes);
        let payload = &rest[8..];
        if checksum(payload) != expected {
            return Err("table file checksum mismatch".to_string());
        }
        payload
    } else if let Some(rest) = bytes.strip_prefix(TABLE_MAGIC_V1) {
        rest
    } else {
        return Err("missing table file magic".to_string());
    };
    let mut cursor = Cursor::new(body);
    let lsn = cursor.read_u64().map_err(|error| error.to_string())?;
    let name = cursor.read_str().map_err(|error| error.to_string())?;
    let schema = cursor.read_schema().map_err(|error| error.to_string())?;
    let row_count = cursor
        .read_u64()
        .map_err(|error| error.to_string())
        .and_then(|count| usize::try_from(count).map_err(|error| error.to_string()))?;
    let min_row_bytes = schema.len().max(1);
    if row_count > cursor.remaining() / min_row_bytes {
        return Err("persisted row count exceeds remaining file data".to_string());
    }
    let mut rows = Vec::with_capacity(row_count.min(MAX_PREALLOC));
    for _ in 0..row_count {
        let mut row = Vec::with_capacity(schema.len());
        for _ in 0..schema.len() {
            row.push(cursor.read_value().map_err(|error| error.to_string())?);
        }
        for (index, value) in row.iter().enumerate() {
            if let Some(field) = schema.field(index) {
                if !value.is_null() && value.data_type() != field.data_type {
                    return Err(format!(
                        "value in column '{}' has type {} but schema says {}",
                        field.name,
                        value.data_type(),
                        field.data_type
                    ));
                }
            }
        }
        rows.push(row);
    }
    if cursor.remaining() != 0 {
        return Err("trailing bytes after table file rows".to_string());
    }
    Ok(TableFile {
        name,
        lsn,
        schema,
        rows,
    })
}

fn push_str(bytes: &mut Vec<u8>, text: &str) -> Result<()> {
    let length = u32::try_from(text.len())
        .map_err(|_| Error::Internal("string is too long to persist".to_string()))?;
    bytes.extend_from_slice(&length.to_le_bytes());
    bytes.extend_from_slice(text.as_bytes());
    Ok(())
}

fn push_schema(bytes: &mut Vec<u8>, schema: &Schema) -> Result<()> {
    let count = u32::try_from(schema.len())
        .map_err(|_| Error::Internal("schema has too many fields to persist".to_string()))?;
    bytes.extend_from_slice(&count.to_le_bytes());
    for field in schema.fields() {
        bytes.push(type_tag(field.data_type));
        bytes.push(u8::from(field.nullable));
        // Field relations are derived from the table name on load.
        push_str(bytes, &field.name)?;
    }
    Ok(())
}

fn push_rows(bytes: &mut Vec<u8>, rows: &[Vec<Value>], width: Option<usize>) -> Result<()> {
    let count = u64::try_from(rows.len())
        .map_err(|_| Error::Internal("too many rows to persist".to_string()))?;
    bytes.extend_from_slice(&count.to_le_bytes());
    for row in rows {
        if let Some(width) = width {
            if row.len() != width {
                return Err(Error::Internal(format!(
                    "row has {} values but expected {width}",
                    row.len()
                )));
            }
        }
        let columns = u32::try_from(row.len())
            .map_err(|_| Error::Internal("row has too many columns to persist".to_string()))?;
        bytes.extend_from_slice(&columns.to_le_bytes());
        for value in row {
            push_value(bytes, value)?;
        }
    }
    Ok(())
}

fn push_value(bytes: &mut Vec<u8>, value: &Value) -> Result<()> {
    match value {
        Value::Null => bytes.push(0),
        Value::Boolean(value) => {
            bytes.push(1);
            bytes.push(u8::from(*value));
        }
        Value::Int64(value) => {
            bytes.push(2);
            bytes.extend_from_slice(&value.to_le_bytes());
        }
        Value::Float64(value) => {
            bytes.push(3);
            bytes.extend_from_slice(&value.to_bits().to_le_bytes());
        }
        Value::Utf8(value) => {
            bytes.push(4);
            push_str(bytes, value)?;
        }
        Value::Decimal(value) => {
            bytes.push(5);
            bytes.extend_from_slice(&value.mantissa().to_le_bytes());
            bytes.push(value.scale());
        }
        Value::Date(value) => {
            bytes.push(6);
            bytes.extend_from_slice(&value.days().to_le_bytes());
        }
        Value::Timestamp(value) => {
            bytes.push(7);
            bytes.extend_from_slice(&value.micros().to_le_bytes());
        }
    }
    Ok(())
}

fn type_tag(data_type: DataType) -> u8 {
    match data_type {
        DataType::Null => 0,
        DataType::Boolean => 1,
        DataType::Int64 => 2,
        DataType::Float64 => 3,
        DataType::Utf8 => 4,
        DataType::Decimal => 5,
        DataType::Date => 6,
        DataType::Timestamp => 7,
    }
}

fn type_from_tag(tag: u8) -> Option<DataType> {
    match tag {
        0 => Some(DataType::Null),
        1 => Some(DataType::Boolean),
        2 => Some(DataType::Int64),
        3 => Some(DataType::Float64),
        4 => Some(DataType::Utf8),
        5 => Some(DataType::Decimal),
        6 => Some(DataType::Date),
        7 => Some(DataType::Timestamp),
        _ => None,
    }
}

struct Cursor<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }

    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.position)
    }

    fn read_u8(&mut self) -> Result<u8> {
        let byte = self
            .bytes
            .get(self.position)
            .copied()
            .ok_or_else(|| Error::Internal("unexpected end of persisted data".to_string()))?;
        self.position += 1;
        Ok(byte)
    }

    fn read_u32(&mut self) -> Result<u32> {
        let mut buffer = [0u8; 4];
        for slot in &mut buffer {
            *slot = self.read_u8()?;
        }
        Ok(u32::from_le_bytes(buffer))
    }

    fn read_u64(&mut self) -> Result<u64> {
        let mut buffer = [0u8; 8];
        for slot in &mut buffer {
            *slot = self.read_u8()?;
        }
        Ok(u64::from_le_bytes(buffer))
    }

    fn read_i128(&mut self) -> Result<i128> {
        let mut buffer = [0u8; 16];
        for slot in &mut buffer {
            *slot = self.read_u8()?;
        }
        Ok(i128::from_le_bytes(buffer))
    }

    fn read_bytes(&mut self, length: usize) -> Result<&'a [u8]> {
        let end = self
            .position
            .checked_add(length)
            .ok_or_else(|| Error::Internal("persisted length overflow".to_string()))?;
        let slice = self
            .bytes
            .get(self.position..end)
            .ok_or_else(|| Error::Internal("unexpected end of persisted data".to_string()))?;
        self.position = end;
        Ok(slice)
    }

    fn read_str(&mut self) -> Result<String> {
        let length = self.read_u32()? as usize;
        let bytes = self.read_bytes(length)?;
        std::str::from_utf8(bytes)
            .map(str::to_string)
            .map_err(|_| Error::Internal("persisted text is not valid UTF-8".to_string()))
    }

    fn read_schema(&mut self) -> Result<Schema> {
        let count = self.read_u32()? as usize;
        // Each field requires at least type (1) + nullable (1) + name length (4) bytes.
        if count > self.remaining() / 6 {
            return Err(Error::Internal(
                "persisted schema field count exceeds remaining data".to_string(),
            ));
        }
        let mut fields = Vec::with_capacity(count.min(MAX_PREALLOC));
        for _ in 0..count {
            let data_type = type_from_tag(self.read_u8()?)
                .ok_or_else(|| Error::Internal("unknown persisted column type".to_string()))?;
            let nullable = match self.read_u8()? {
                0 => false,
                1 => true,
                _ => return Err(Error::Internal("invalid nullable flag".to_string())),
            };
            let name = self.read_str()?;
            fields.push(Field::new(name, data_type, nullable));
        }
        Ok(Schema::new(fields))
    }

    fn read_rows(&mut self) -> Result<Vec<Vec<Value>>> {
        let count = self.read_u64()?;
        let count = usize::try_from(count)
            .map_err(|_| Error::Internal("persisted row count is too large".to_string()))?;
        // Each row requires at least a 4-byte column count prefix.
        if count > self.remaining() / 4 {
            return Err(Error::Internal(
                "persisted row count exceeds remaining data".to_string(),
            ));
        }
        let mut rows = Vec::with_capacity(count.min(MAX_PREALLOC));
        for _ in 0..count {
            let columns = self.read_u32()? as usize;
            if columns > self.remaining() {
                return Err(Error::Internal(
                    "persisted column count exceeds remaining data".to_string(),
                ));
            }
            let mut row = Vec::with_capacity(columns.min(MAX_PREALLOC));
            for _ in 0..columns {
                row.push(self.read_value()?);
            }
            rows.push(row);
        }
        Ok(rows)
    }

    fn read_value(&mut self) -> Result<Value> {
        match self.read_u8()? {
            0 => Ok(Value::Null),
            1 => match self.read_u8()? {
                0 => Ok(Value::Boolean(false)),
                1 => Ok(Value::Boolean(true)),
                _ => Err(Error::Internal("invalid persisted boolean".to_string())),
            },
            2 => Ok(Value::Int64(i64::from_le_bytes(
                self.read_u64()?.to_le_bytes(),
            ))),
            3 => Ok(Value::Float64(f64::from_bits(self.read_u64()?))),
            4 => Ok(Value::Utf8(self.read_str()?)),
            5 => {
                let mantissa = self.read_i128()?;
                let scale = self.read_u8()?;
                Decimal::new(mantissa, scale)
                    .map(Value::Decimal)
                    .map_err(|error| Error::Internal(format!("invalid persisted decimal: {error}")))
            }
            6 => {
                let days = i32::from_le_bytes(self.read_u32()?.to_le_bytes());
                Date::from_days(days)
                    .map(Value::Date)
                    .map_err(|error| Error::Internal(format!("invalid persisted date: {error}")))
            }
            7 => {
                let micros = i64::from_le_bytes(self.read_u64()?.to_le_bytes());
                Timestamp::from_micros(micros)
                    .map(Value::Timestamp)
                    .map_err(|error| {
                        Error::Internal(format!("invalid persisted timestamp: {error}"))
                    })
            }
            _ => Err(Error::Internal("unknown persisted value tag".to_string())),
        }
    }
}

fn checksum(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn hex_encode(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut text = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        text.push(char::from(DIGITS[usize::from(byte >> 4)]));
        text.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
    }
    text
}

fn hex_decode(text: &str) -> Option<Vec<u8>> {
    if text.len() % 2 != 0 {
        return None;
    }
    let bytes = text.as_bytes();
    let mut output = Vec::with_capacity(bytes.len() / 2);
    let mut index = 0;
    while index < bytes.len() {
        let high = hex_digit(*bytes.get(index)?)?;
        let low = hex_digit(*bytes.get(index + 1)?)?;
        output.push((high << 4) | low);
        index += 2;
    }
    Some(output)
}

fn hex_digit(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_corrupt_v2_checksum_and_unbounded_counts() {
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let rows = [vec![Value::Int64(42)]];
        let mut encoded = encode_table_file("t", 1, &schema, 1, rows.iter()).unwrap();
        assert!(decode_table_file(&encoded).is_ok());

        // Flip a payload byte and verify checksum detection.
        let last = encoded.len() - 1;
        encoded[last] ^= 0x01;
        let err = decode_table_file(&encoded).unwrap_err();
        assert!(err.contains("checksum mismatch"), "{err}");

        // Craft a V1 header declaring an impossible row count; must reject without OOM.
        let mut forged = Vec::new();
        forged.extend_from_slice(TABLE_MAGIC_V1);
        forged.extend_from_slice(&1u64.to_le_bytes());
        push_str(&mut forged, "t").unwrap();
        push_schema(&mut forged, &schema).unwrap();
        forged.extend_from_slice(&(1u64 << 40).to_le_bytes());
        let err = decode_table_file(&forged).unwrap_err();
        assert!(err.contains("exceeds remaining"), "{err}");
    }
}
