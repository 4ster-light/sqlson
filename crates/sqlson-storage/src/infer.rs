//! Schema inference from a CSV sample.

use std::path::Path;

use sqlson_types::{DataType, Decimal, Error, Field, Result, Schema};

use crate::CsvOptions;
use crate::csv::{RecordReader, decode_field};

/// Infers the schema of a CSV file from its header and first
/// [`CsvOptions::sample_rows`] records.
///
/// Only the sampled rows participate in inference. Later rows are not scanned
/// here; if they contain values that cannot be decoded as the inferred type,
/// the scan reports a CSV error at that row. Use [`CsvOptions::overrides`]
/// when a column is known to need a wider type than the sample suggests.
///
/// Header names must be non-empty and unique.
///
/// Type inference classifies each non-empty field as `boolean` (`true`/
/// `false`), `int64`, `decimal` (decimal notation with a decimal point and no
/// exponent that fits the decimal precision/scale limits), `float64`
/// (including exponent notation) or `utf8`. Columns promote with
/// [`DataType::common`]: `int64` mixed with `decimal` becomes `decimal`,
/// numeric values mixed with `float64` become `float64`, and any mixture with
/// `utf8` becomes `utf8`.
pub(crate) fn infer_schema(
    path: &Path,
    table: &str,
    data: &[u8],
    options: &CsvOptions,
) -> Result<Schema> {
    let mut reader = RecordReader::new(data, options.delimiter, path);
    let mut fields = Vec::new();

    if !reader.next_record(&mut fields)? {
        return Err(Error::csv(
            path,
            1,
            "file is empty; a header row is required",
        ));
    }
    let header_line = reader.record_line();
    let names: Vec<String> = fields
        .iter()
        .map(|field| {
            decode_field(data, *field)
                .map(|text| text.trim_start_matches('\u{feff}').to_string())
                .map_err(|message| Error::csv(path, header_line, message))
        })
        .collect::<Result<_>>()?;

    let mut seen = std::collections::HashSet::new();
    for name in &names {
        if name.is_empty() {
            return Err(Error::csv(
                path,
                header_line,
                "column names must not be empty",
            ));
        }
        if !seen.insert(name.clone()) {
            return Err(Error::csv(
                path,
                header_line,
                format!("duplicate column name '{name}'"),
            ));
        }
    }

    let mut types = vec![DataType::Null; names.len()];
    let mut sampled = 0;
    while sampled < options.sample_rows && reader.next_record(&mut fields)? {
        let line = reader.record_line();
        if fields.len() != names.len() {
            return Err(Error::csv(
                path,
                line,
                format!(
                    "expected {} fields from header, found {}",
                    names.len(),
                    fields.len()
                ),
            ));
        }
        for (index, field) in fields.iter().enumerate() {
            let text =
                decode_field(data, *field).map_err(|message| Error::csv(path, line, message))?;
            if text.is_empty() {
                continue;
            }
            let observed = detect_type(&text);
            types[index] = DataType::common(types[index], observed).unwrap_or(DataType::Utf8);
        }
        sampled += 1;
    }

    for (column, data_type) in options.overrides.for_table(table) {
        let index = names
            .iter()
            .position(|name| name == column)
            .ok_or_else(|| {
                Error::semantic(format!(
                    "type override for unknown column '{table}.{column}'; available columns: {}",
                    names.join(", ")
                ))
            })?;
        // Rejecting an override of a column with no matching CSV column above
        // keeps typos visible instead of silently ignored.
        if let Some(slot) = types.get_mut(index) {
            *slot = data_type;
        }
    }

    let fields = names
        .into_iter()
        .zip(types)
        .map(|(name, data_type)| {
            let data_type = if data_type == DataType::Null {
                // A column that is empty in every sampled row stays queryable
                // as text; later rows may still carry values.
                DataType::Utf8
            } else {
                data_type
            };
            Field::qualified(table, name, data_type, true)
        })
        .collect();

    Ok(Schema::new(fields))
}

fn detect_type(text: &str) -> DataType {
    let trimmed = text.trim();
    if trimmed.eq_ignore_ascii_case("true") || trimmed.eq_ignore_ascii_case("false") {
        return DataType::Boolean;
    }
    if trimmed.parse::<i64>().is_ok() {
        return DataType::Int64;
    }
    if trimmed.contains('.') && !trimmed.contains(['e', 'E']) && Decimal::parse(trimmed).is_ok() {
        return DataType::Decimal;
    }
    if trimmed.parse::<f64>().is_ok() {
        return DataType::Float64;
    }
    DataType::Utf8
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn detects_scalar_types() {
        assert_eq!(detect_type("42"), DataType::Int64);
        assert_eq!(detect_type("-1.5"), DataType::Decimal);
        assert_eq!(detect_type("1e3"), DataType::Float64);
        assert_eq!(detect_type("TRUE"), DataType::Boolean);
        assert_eq!(detect_type("2024-01-01"), DataType::Utf8);
        assert_eq!(detect_type("1.2.3"), DataType::Utf8);
    }

    #[test]
    fn promotes_mixed_columns_using_the_common_type() {
        let data = b"a,b,c\n1,x,1.5\n2.5,y,1e3\n";
        let schema = infer_schema(Path::new("t.csv"), "t", data, &CsvOptions::default()).unwrap();
        assert_eq!(
            schema.field(0).map(|f| f.data_type),
            Some(DataType::Decimal)
        );
        assert_eq!(schema.field(1).map(|f| f.data_type), Some(DataType::Utf8));
        assert_eq!(
            schema.field(2).map(|f| f.data_type),
            Some(DataType::Float64)
        );
    }

    #[test]
    fn applies_overrides() {
        let mut options = CsvOptions::default();
        options.overrides.insert("t", "a", DataType::Utf8);
        let schema = infer_schema(Path::new("t.csv"), "t", b"a\n1\n", &options).unwrap();
        assert_eq!(schema.field(0).map(|f| f.data_type), Some(DataType::Utf8));
    }

    #[test]
    fn rejects_duplicate_and_empty_header_names() {
        let duplicate = infer_schema(
            Path::new("t.csv"),
            "t",
            b"a,a\n1,2\n",
            &CsvOptions::default(),
        )
        .unwrap_err();
        assert!(
            duplicate.to_string().contains("duplicate column name 'a'"),
            "{duplicate}"
        );

        let empty = infer_schema(
            Path::new("t.csv"),
            "t",
            b"a,\n1,2\n",
            &CsvOptions::default(),
        )
        .unwrap_err();
        assert!(
            empty.to_string().contains("column names must not be empty"),
            "{empty}"
        );
    }

    #[test]
    fn reports_sampled_row_width_mismatches_clearly() {
        let error =
            infer_schema(Path::new("t.csv"), "t", b"a,b\n1\n", &CsvOptions::default()).unwrap_err();
        let message = error.to_string();
        assert!(
            message.contains("expected 2 fields from header, found 1"),
            "{message}"
        );
        assert!(message.contains("line 2"), "{message}");
    }

    #[test]
    fn sampling_stops_at_the_configured_row_limit() {
        // The later text row is outside the sample; inference stays int64 and
        // the scan will surface the mismatch when it reaches that row.
        let options = CsvOptions::default().with_sample_rows(1);
        let schema =
            infer_schema(Path::new("t.csv"), "t", b"a\n1\nnot-an-int\n", &options).unwrap();
        assert_eq!(schema.field(0).map(|f| f.data_type), Some(DataType::Int64));
    }
}
