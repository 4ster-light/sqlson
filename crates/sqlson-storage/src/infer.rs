//! Schema inference from a CSV sample.

use std::collections::HashSet;
use std::path::Path;

use sqlson_types::{DataType, Date, Decimal, Error, Field, Result, Schema, Timestamp};

use crate::CsvOptions;
use crate::csv::{RecordReader, decode_field, is_null_marker};

/// One CSV input part participating in schema inference.
pub(crate) struct PartSource<'a> {
    pub(crate) path: &'a Path,
    pub(crate) data: &'a [u8],
}

/// Where the first data record starts in one part.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PartStart {
    pub(crate) offset: usize,
    pub(crate) line: usize,
}

/// Schema plus the starting position of every part's data records.
pub(crate) struct InferredSchema {
    pub(crate) schema: Schema,
    pub(crate) starts: Vec<PartStart>,
}

/// Infers the schema of a single CSV file from its header and first
/// [`CsvOptions::sample_rows`] records.
///
/// Only the sampled rows participate in inference. Later rows are not scanned
/// here; if they contain values that cannot be decoded as the inferred type,
/// the scan reports a CSV error at that row. Use [`CsvOptions::overrides`]
/// when a column is known to need a wider type than the sample suggests.
///
/// Header names must be non-empty and unique. Null markers are skipped during
/// inference.
///
/// Type inference classifies each non-null field as `boolean` (`true`/
/// `false`), `int64`, `decimal` (decimal notation with a decimal point and no
/// exponent that fits the decimal precision/scale limits), `float64`
/// (including exponent notation) or `utf8`. Columns promote with
/// [`DataType::common`]: `int64` mixed with `decimal` becomes `decimal`,
/// numeric values mixed with `float64` become `float64`, and any mixture with
/// `utf8` becomes `utf8`.
///
/// Used by unit tests; production opens go through [`infer_schema_parts`].
#[cfg(test)]
pub(crate) fn infer_schema(
    path: &Path,
    table: &str,
    data: &[u8],
    options: &CsvOptions,
) -> Result<Schema> {
    let sources = [PartSource { path, data }];
    Ok(infer_schema_parts(table, &sources, options)?.schema)
}

/// Infers one schema across one or more CSV parts.
///
/// Header records (when enabled) must match across all parts, and up to
/// [`CsvOptions::sample_rows`] data records are sampled in part order. Every
/// part's header is validated even when the sample is satisfied before that
/// part is reached.
pub(crate) fn infer_schema_parts(
    table: &str,
    parts: &[PartSource<'_>],
    options: &CsvOptions,
) -> Result<InferredSchema> {
    let mut names: Option<Vec<String>> = None;
    let mut starts = Vec::with_capacity(parts.len());

    if options.has_header {
        for part in parts {
            let mut reader = RecordReader::new(part.data, options.delimiter, part.path);
            let mut fields = Vec::new();
            if !reader.next_record(&mut fields)? {
                return Err(Error::csv(
                    part.path,
                    1,
                    "file is empty; a header row is required",
                ));
            }
            let header_line = reader.record_line();
            let header: Vec<String> = fields
                .iter()
                .enumerate()
                .map(|(index, field)| {
                    decode_field(part.data, *field)
                        .map(|text| {
                            if index == 0 {
                                text.trim_start_matches('\u{feff}').to_string()
                            } else {
                                text.into_owned()
                            }
                        })
                        .map_err(|message| Error::csv_at(part.path, field.line, index + 1, message))
                })
                .collect::<Result<_>>()?;
            validate_header(part.path, header_line, &header)?;
            starts.push(PartStart {
                offset: reader.position(),
                line: reader.line(),
            });
            match &names {
                None => names = Some(header),
                Some(expected) if expected == &header => {}
                Some(expected) => {
                    let first_path = parts.first().map_or(part.path, |first| first.path);
                    return Err(Error::csv(
                        part.path,
                        header_line,
                        format!(
                            "header does not match '{}': expected [{}], found [{}]",
                            first_path.display(),
                            expected.join(", "),
                            header.join(", ")
                        ),
                    ));
                }
            }
        }
    } else {
        starts.resize(parts.len(), PartStart { offset: 0, line: 1 });
    }

    let mut types: Vec<DataType> = names
        .as_ref()
        .map(|names| vec![DataType::Null; names.len()])
        .unwrap_or_default();
    let mut sampled = 0usize;

    'parts: for (index, part) in parts.iter().enumerate() {
        if sampled >= options.sample_rows {
            break;
        }
        let start = starts
            .get(index)
            .copied()
            .unwrap_or(PartStart { offset: 0, line: 1 });
        let mut reader = RecordReader::at(
            part.data,
            start.offset,
            options.delimiter,
            part.path,
            start.line,
        );
        let mut fields = Vec::new();
        while sampled < options.sample_rows {
            if !reader.next_record(&mut fields)? {
                continue 'parts;
            }
            let line = reader.record_line();
            if names.is_none() {
                let width = fields.len();
                names = Some(
                    (1..=width)
                        .map(|column| format!("column{column}"))
                        .collect(),
                );
                types = vec![DataType::Null; width];
            }
            let Some(names_ref) = names.as_ref() else {
                return Err(Error::Internal(
                    "schema inference did not establish column names".to_string(),
                ));
            };
            if fields.len() != names_ref.len() {
                let expected_from = if options.has_header {
                    "header"
                } else {
                    "first record"
                };
                let column = if fields.len() < names_ref.len() {
                    fields.len() + 1
                } else {
                    names_ref.len() + 1
                };
                return Err(Error::csv_at(
                    part.path,
                    line,
                    column,
                    format!(
                        "expected {} fields from {expected_from}, found {}",
                        names_ref.len(),
                        fields.len()
                    ),
                ));
            }
            for (column, field) in fields.iter().enumerate() {
                let text = decode_field(part.data, *field)
                    .map_err(|message| Error::csv_at(part.path, field.line, column + 1, message))?;
                if is_null_marker(&options.null_markers, text.as_ref()) {
                    continue;
                }
                let observed = detect_type(&text);
                if let Some(slot) = types.get_mut(column) {
                    *slot = DataType::common(*slot, observed).unwrap_or(DataType::Utf8);
                }
            }
            sampled += 1;
        }
    }

    let names = names.ok_or_else(|| {
        let path = parts
            .first()
            .map_or_else(|| Path::new(""), |part| part.path);
        Error::csv(
            path,
            1,
            "file is empty; a headerless CSV requires at least one record",
        )
    })?;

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

    Ok(InferredSchema {
        schema: Schema::new(fields),
        starts,
    })
}

pub(crate) fn validate_header(path: &Path, line: usize, names: &[String]) -> Result<()> {
    let mut seen = HashSet::new();
    for (index, name) in names.iter().enumerate() {
        if name.is_empty() {
            return Err(Error::csv_at(
                path,
                line,
                index + 1,
                "column names must not be empty",
            ));
        }
        if !seen.insert(name.as_str()) {
            return Err(Error::csv_at(
                path,
                line,
                index + 1,
                format!("duplicate column name '{name}'"),
            ));
        }
    }
    Ok(())
}

pub(crate) fn detect_type(text: &str) -> DataType {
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
    if Date::parse(trimmed).is_ok() {
        return DataType::Date;
    }
    if Timestamp::parse_strict(trimmed).is_ok() {
        return DataType::Timestamp;
    }
    DataType::Utf8
}

#[cfg(test)]
mod tests {

    use super::*;

    #[test]
    fn detects_scalar_types() {
        assert_eq!(detect_type("42"), DataType::Int64);
        assert_eq!(detect_type("-1.5"), DataType::Decimal);
        assert_eq!(detect_type("1e3"), DataType::Float64);
        assert_eq!(detect_type("TRUE"), DataType::Boolean);
        assert_eq!(detect_type("2024-01-01"), DataType::Date);
        assert_eq!(detect_type("2024-01-01T12:34:56Z"), DataType::Timestamp);
        assert_eq!(detect_type("2024-01-01 12:34:56.123"), DataType::Timestamp);
        assert_eq!(detect_type("2024-02-30"), DataType::Utf8);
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
        assert!(message.contains("t.csv:2:2:"), "{message}");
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

    #[test]
    fn headerless_columns_are_named_by_position() {
        let options = CsvOptions::default().with_header(false);
        let schema = infer_schema(
            Path::new("t.csv"),
            "t",
            b"1,north,true\n2,south,false\n",
            &options,
        )
        .unwrap();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, vec!["column1", "column2", "column3"]);
        let types: Vec<DataType> = schema.fields().iter().map(|f| f.data_type).collect();
        assert_eq!(
            types,
            vec![DataType::Int64, DataType::Utf8, DataType::Boolean]
        );
    }

    #[test]
    fn headerless_errors_clearly_on_empty_input_and_width_mismatch() {
        let options = CsvOptions::default().with_header(false);
        let empty = infer_schema(Path::new("t.csv"), "t", b"", &options).unwrap_err();
        assert!(
            empty
                .to_string()
                .contains("headerless CSV requires at least one record"),
            "{empty}"
        );

        let mismatch = infer_schema(Path::new("t.csv"), "t", b"1,2\n3\n", &options).unwrap_err();
        let message = mismatch.to_string();
        assert!(
            message.contains("expected 2 fields from first record, found 1"),
            "{message}"
        );
        assert!(message.contains("t.csv:2:2:"), "{message}");
    }

    #[test]
    fn null_markers_are_skipped_during_inference() {
        let options = CsvOptions::default().with_null_marker("NULL");
        let schema =
            infer_schema(Path::new("t.csv"), "t", b"a,b\n1,NULL\n2,3\n", &options).unwrap();
        assert_eq!(schema.field(0).map(|f| f.data_type), Some(DataType::Int64));
        assert_eq!(schema.field(1).map(|f| f.data_type), Some(DataType::Int64));

        let options = CsvOptions::default().with_null_marker("NULL");
        let schema = infer_schema(
            Path::new("t.csv"),
            "t",
            b"a,b\nNULL,NULL\nNULL,NULL\n",
            &options,
        )
        .unwrap();
        assert_eq!(schema.field(0).map(|f| f.data_type), Some(DataType::Utf8));
    }

    #[test]
    fn multi_part_inference_samples_across_parts_and_checks_headers() {
        let options = CsvOptions::default().with_sample_rows(2);
        let first = PartSource {
            path: Path::new("part-1.csv"),
            data: b"a,b\n1,x\n",
        };
        let second = PartSource {
            path: Path::new("part-2.csv"),
            data: b"a,b\n2.5,y\n3,z\n",
        };
        let inferred = infer_schema_parts("t", &[first, second], &options).unwrap();
        assert_eq!(
            inferred.schema.field(0).map(|f| f.data_type),
            Some(DataType::Decimal)
        );
        assert_eq!(inferred.starts.len(), 2);
        assert!(inferred.starts[0].offset > 0);

        let bad = PartSource {
            path: Path::new("part-2.csv"),
            data: b"a,c\n2,y\n",
        };
        let error = infer_schema_parts(
            "t",
            &[
                PartSource {
                    path: Path::new("part-1.csv"),
                    data: b"a,b\n1,x\n",
                },
                bad,
            ],
            &options,
        )
        .err()
        .unwrap();
        let message = error.to_string();
        assert!(message.contains("header does not match"), "{message}");
        assert!(message.contains("part-2.csv"), "{message}");
    }
}
