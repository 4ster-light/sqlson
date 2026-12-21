//! Scalar values, SQL data types and the hashable keys used for grouping.
//!
//! Numeric coercion follows one set of rules across the engine:
//!
//! - `Int64` and `Float64` compare exactly via [`compare_values`], including
//!   mixed comparisons beyond `2^53`; a mixed comparison with `NaN` yields no
//!   ordering, and `NULL` yields no ordering without being a type error.
//! - Widening `Int64` to `Float64` uses [`int64_to_float64`], which rounds to
//!   the nearest representable value outside the exactly representable
//!   `±2^53` range. Mixed numeric arithmetic and float columns use the same
//!   widening helper.
//! - `CAST` uses [`Value::cast_to`], which may fail for out-of-range float to
//!   integer conversions; see its documentation for the full conversion matrix.

use std::cmp::Ordering;
use std::fmt;

use crate::error::{Error, Result};

/// The set of data types supported by sqlson.
///
/// CSV has no type information of its own, so columns are inferred as one of
/// these types and can be overridden per column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum DataType {
    /// The type of a column that only contains nulls, or of a `NULL` literal.
    Null,
    /// `true` / `false`.
    Boolean,
    /// 64 bit signed integer.
    Int64,
    /// 64 bit IEEE 754 floating point.
    Float64,
    /// UTF-8 text.
    Utf8,
}

impl DataType {
    /// Lowercase canonical name, also accepted by [`DataType::parse`].
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Boolean => "boolean",
            Self::Int64 => "int64",
            Self::Float64 => "float64",
            Self::Utf8 => "utf8",
        }
    }

    /// Parses a type name, accepting a few common aliases.
    ///
    /// ```
    /// use sqlson_types::DataType;
    /// assert_eq!(DataType::parse("int").unwrap(), DataType::Int64);
    /// assert_eq!(DataType::parse("double").unwrap(), DataType::Float64);
    /// assert!(DataType::parse("uuid").is_none());
    /// ```
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        match name.trim().to_ascii_lowercase().as_str() {
            "null" => Some(Self::Null),
            "bool" | "boolean" => Some(Self::Boolean),
            "int" | "int64" | "integer" | "bigint" | "long" => Some(Self::Int64),
            "float" | "float64" | "double" | "real" => Some(Self::Float64),
            "text" | "utf8" | "string" | "varchar" => Some(Self::Utf8),
            _ => None,
        }
    }

    /// Returns true for integer and floating point types.
    #[must_use]
    pub fn is_numeric(self) -> bool {
        matches!(self, Self::Int64 | Self::Float64)
    }

    /// The smallest type that can represent values of both inputs.
    #[must_use]
    pub fn common(self, other: Self) -> Option<Self> {
        match (self, other) {
            (Self::Null, other) | (other, Self::Null) => Some(other),
            (Self::Utf8, _) | (_, Self::Utf8) => Some(Self::Utf8),
            (Self::Int64, Self::Float64) | (Self::Float64, Self::Int64) => Some(Self::Float64),
            (a, b) if a == b => Some(a),
            _ => None,
        }
    }
}

impl fmt::Display for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// A single SQL value.
///
/// Nulls are represented explicitly rather than with `Option<Value>` so that
/// columnar storage stays regular.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// SQL `NULL`.
    Null,
    /// Boolean value.
    Boolean(bool),
    /// 64 bit signed integer.
    Int64(i64),
    /// 64 bit floating point value.
    Float64(f64),
    /// UTF-8 text.
    Utf8(String),
}

impl Value {
    /// The type of this value.
    #[must_use]
    pub fn data_type(&self) -> DataType {
        match self {
            Self::Null => DataType::Null,
            Self::Boolean(_) => DataType::Boolean,
            Self::Int64(_) => DataType::Int64,
            Self::Float64(_) => DataType::Float64,
            Self::Utf8(_) => DataType::Utf8,
        }
    }

    /// True for [`Value::Null`].
    #[must_use]
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    /// Borrows the text of a [`Value::Utf8`].
    #[must_use]
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Utf8(text) => Some(text),
            _ => None,
        }
    }

    /// Compares two values through the shared [`compare_values`] rules.
    ///
    /// Returns `None` when either side is null, when a mixed integer/float
    /// comparison involves `NaN`, or when the types are not comparable. Use
    /// [`compare_values`] directly to distinguish null from a type mismatch.
    #[must_use]
    pub fn compare(&self, other: &Self) -> Option<Ordering> {
        compare_values(ValueRef::from(self), ValueRef::from(other))
            .ok()
            .flatten()
    }

    /// Parses a scalar from CSV text according to `data_type`.
    ///
    /// Empty text is parsed as a null value. For [`DataType::Utf8`] the text is
    /// kept verbatim, including leading and trailing whitespace, so CSV text
    /// values are never altered. Numeric, boolean and null parsing ignores
    /// surrounding whitespace and treats whitespace-only text as null.
    pub fn parse_scalar(text: &str, data_type: DataType) -> Result<Self> {
        if text.is_empty() {
            return Ok(Self::Null);
        }
        match data_type {
            DataType::Utf8 => Ok(Self::Utf8(text.to_string())),
            DataType::Null => Ok(Self::Null),
            DataType::Boolean => {
                let trimmed = text.trim();
                if trimmed.is_empty() {
                    return Ok(Self::Null);
                }
                match trimmed.to_ascii_lowercase().as_str() {
                    "true" | "t" | "1" | "yes" => Ok(Self::Boolean(true)),
                    "false" | "f" | "0" | "no" => Ok(Self::Boolean(false)),
                    other => Err(Error::type_error(format!(
                        "'{other}' is not a boolean value"
                    ))),
                }
            }
            DataType::Int64 => {
                let trimmed = text.trim();
                if trimmed.is_empty() {
                    return Ok(Self::Null);
                }
                trimmed
                    .parse::<i64>()
                    .map(Self::Int64)
                    .map_err(|_| Error::type_error(format!("'{trimmed}' is not an int64 value")))
            }
            DataType::Float64 => {
                let trimmed = text.trim();
                if trimmed.is_empty() {
                    return Ok(Self::Null);
                }
                trimmed
                    .parse::<f64>()
                    .map(Self::Float64)
                    .map_err(|_| Error::type_error(format!("'{trimmed}' is not a float64 value")))
            }
        }
    }

    /// Converts this value to `target`, returning a type error when the
    /// conversion is not defined.
    ///
    /// This is the single implementation of scalar cast semantics shared by
    /// the embedded API and the executor:
    ///
    /// - `NULL` casts to `NULL` for every target.
    /// - Same-type casts are identities.
    /// - `int64` widens to `float64`; integers outside the exactly
    ///   representable `±2^53` range are rounded to the nearest `f64`.
    /// - `float64` casts to `int64` by truncating toward zero and fails for
    ///   `NaN` or values outside `[i64::MIN, 2^63)`.
    /// - Numbers and booleans format as `utf8`.
    /// - `utf8` parses as the target scalar with [`Value::parse_scalar`].
    /// - Boolean/number conversions are rejected; cast through `utf8` instead.
    pub fn cast_to(&self, target: DataType) -> Result<Self> {
        match (self, target) {
            (Self::Null, _) | (_, DataType::Null) => Ok(Self::Null),
            (Self::Boolean(value), DataType::Boolean) => Ok(Self::Boolean(*value)),
            (Self::Boolean(value), DataType::Utf8) => Ok(Self::Utf8(value.to_string())),
            (Self::Boolean(_), DataType::Int64 | DataType::Float64) => Err(Error::type_error(
                format!("cannot cast {} to {target}", self.data_type()),
            )),
            (Self::Int64(value), DataType::Int64) => Ok(Self::Int64(*value)),
            (Self::Int64(value), DataType::Float64) => Ok(Self::Float64(int64_to_float64(*value))),
            (Self::Int64(value), DataType::Utf8) => Ok(Self::Utf8(value.to_string())),
            (Self::Int64(_), DataType::Boolean) => Err(Error::type_error(format!(
                "cannot cast {} to {target}",
                self.data_type()
            ))),
            (Self::Float64(value), DataType::Float64) => Ok(Self::Float64(*value)),
            (Self::Float64(value), DataType::Int64) => {
                let truncated = value.trunc();
                // Exactly -2^63 stays valid because it is i64::MIN; anything
                // beyond the i64 range on either side is rejected.
                let limit = 2f64.powi(63);
                if truncated.is_nan() || truncated >= limit || truncated < -limit {
                    return Err(Error::type_error(
                        "float value is out of range for int64".to_string(),
                    ));
                }
                Ok(Self::Int64(truncated as i64))
            }
            (Self::Float64(value), DataType::Utf8) => Ok(Self::Utf8(value.to_string())),
            (Self::Float64(_), DataType::Boolean) => Err(Error::type_error(format!(
                "cannot cast {} to {target}",
                self.data_type()
            ))),
            (Self::Utf8(text), DataType::Utf8) => Ok(Self::Utf8(text.clone())),
            (Self::Utf8(text), other) => Self::parse_scalar(text, other),
        }
    }

    /// A hashable representation used as a grouping and join key.
    ///
    /// Floating point values are canonicalised so that `0.0` and `-0.0` share
    /// a key and all NaN bit patterns collapse to one key.
    #[must_use]
    pub fn to_key(&self) -> Key {
        match self {
            Self::Null => Key::Null,
            Self::Boolean(value) => Key::Boolean(*value),
            Self::Int64(value) => Key::Int64(*value),
            Self::Float64(value) => Key::Float64(canonical_float_bits(*value)),
            Self::Utf8(value) => Key::Utf8(value.as_str().into()),
        }
    }
}

/// A borrowed scalar value used for comparison without cloning text.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ValueRef<'a> {
    /// SQL `NULL`.
    Null,
    /// Boolean value.
    Boolean(bool),
    /// 64 bit signed integer.
    Int64(i64),
    /// 64 bit floating point value.
    Float64(f64),
    /// UTF-8 text.
    Utf8(&'a str),
}

impl ValueRef<'_> {
    /// The type of this borrowed value.
    #[must_use]
    pub fn data_type(self) -> DataType {
        match self {
            Self::Null => DataType::Null,
            Self::Boolean(_) => DataType::Boolean,
            Self::Int64(_) => DataType::Int64,
            Self::Float64(_) => DataType::Float64,
            Self::Utf8(_) => DataType::Utf8,
        }
    }
}

impl<'a> From<&'a Value> for ValueRef<'a> {
    fn from(value: &'a Value) -> Self {
        match value {
            Value::Null => Self::Null,
            Value::Boolean(value) => Self::Boolean(*value),
            Value::Int64(value) => Self::Int64(*value),
            Value::Float64(value) => Self::Float64(*value),
            Value::Utf8(value) => Self::Utf8(value.as_str()),
        }
    }
}

/// Widens an `int64` to `float64`, rounding to nearest when the integer is
/// outside the exactly representable `±2^53` range.
#[must_use]
pub fn int64_to_float64(value: i64) -> f64 {
    value as f64
}

/// Compares two scalar values using the engine's shared coercion rules.
///
/// Returns `Ok(None)` when either side is `NULL` (or a mixed int/float
/// comparison involves `NaN`), `Ok(Some(ordering))` when the values are
/// comparable, and a type error when their types cannot be compared. Mixed
/// integer/float comparisons are exact: integers are never rounded to `f64`.
pub fn compare_values(left: ValueRef<'_>, right: ValueRef<'_>) -> Result<Option<Ordering>> {
    match (left, right) {
        (ValueRef::Null, _) | (_, ValueRef::Null) => Ok(None),
        (ValueRef::Boolean(left), ValueRef::Boolean(right)) => Ok(Some(left.cmp(&right))),
        (ValueRef::Int64(left), ValueRef::Int64(right)) => Ok(Some(left.cmp(&right))),
        (ValueRef::Float64(left), ValueRef::Float64(right)) => Ok(Some(left.total_cmp(&right))),
        (ValueRef::Int64(left), ValueRef::Float64(right)) => Ok(compare_int_float(left, right)),
        (ValueRef::Float64(left), ValueRef::Int64(right)) => {
            Ok(compare_int_float(right, left).map(Ordering::reverse))
        }
        (ValueRef::Utf8(left), ValueRef::Utf8(right)) => Ok(Some(left.cmp(right))),
        (left, right) => Err(Error::type_error(format!(
            "cannot compare {} with {}",
            left.data_type(),
            right.data_type()
        ))),
    }
}

fn compare_int_float(integer: i64, float: f64) -> Option<Ordering> {
    if float.is_nan() {
        return None;
    }
    // -2^63 and 2^63 are both exactly representable as f64.
    const I64_MIN_F64: f64 = -9_223_372_036_854_775_808.0;
    const I64_MAX_PLUS_ONE_F64: f64 = 9_223_372_036_854_775_808.0;
    if float >= I64_MAX_PLUS_ONE_F64 {
        return Some(Ordering::Less);
    }
    if float < I64_MIN_F64 {
        return Some(Ordering::Greater);
    }
    // Now `float` lies in [i64::MIN, 2^63), so truncation and conversion are
    // in range and exact for the integral part.
    let truncated = float.trunc();
    let integral = truncated as i64;
    match integer.cmp(&integral) {
        Ordering::Equal if float > truncated => Some(Ordering::Less),
        Ordering::Equal if float < truncated => Some(Ordering::Greater),
        ordering => Some(ordering),
    }
}

fn canonical_float_bits(value: f64) -> u64 {
    if value.is_nan() {
        f64::NAN.to_bits()
    } else if value.to_bits() == (-0.0f64).to_bits() {
        0.0f64.to_bits()
    } else {
        value.to_bits()
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("NULL"),
            Self::Boolean(true) => f.write_str("true"),
            Self::Boolean(false) => f.write_str("false"),
            Self::Int64(value) => write!(f, "{value}"),
            Self::Float64(value) => write!(f, "{value}"),
            Self::Utf8(value) => f.write_str(value),
        }
    }
}

/// Hashable, comparable form of a [`Value`].
///
/// Grouping and hash joins need `Eq + Hash`, which SQL values deliberately do
/// not implement because of floating point NaN. Keys canonicalise floats.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Key {
    /// A null key. Null group keys are grouped together, like any other value.
    Null,
    /// Boolean key.
    Boolean(bool),
    /// Integer key.
    Int64(i64),
    /// Float key stored as canonical bits.
    Float64(u64),
    /// Text key.
    Utf8(Box<str>),
}

impl Key {
    /// Builds a key from one value.
    #[must_use]
    pub fn new(value: &Value) -> Self {
        value.to_key()
    }

    /// Builds a composite key from a row of values.
    #[must_use]
    pub fn from_values(values: &[Value]) -> Vec<Self> {
        values.iter().map(Value::to_key).collect()
    }

    /// The type this key compares as.
    #[must_use]
    pub fn data_type(&self) -> DataType {
        match self {
            Self::Null => DataType::Null,
            Self::Boolean(_) => DataType::Boolean,
            Self::Int64(_) => DataType::Int64,
            Self::Float64(_) => DataType::Float64,
            Self::Utf8(_) => DataType::Utf8,
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn parse_scalar_preserves_utf8_text_verbatim() {
        assert_eq!(
            Value::parse_scalar("  padded text  ", DataType::Utf8).unwrap(),
            Value::Utf8("  padded text  ".to_string())
        );
        assert_eq!(
            Value::parse_scalar("   ", DataType::Utf8).unwrap(),
            Value::Utf8("   ".to_string())
        );
        assert_eq!(
            Value::parse_scalar("", DataType::Utf8).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn parse_scalar_trims_typed_values_and_handles_blanks() {
        assert_eq!(
            Value::parse_scalar(" 42 ", DataType::Int64).unwrap(),
            Value::Int64(42)
        );
        assert_eq!(
            Value::parse_scalar(" 1.5 ", DataType::Float64).unwrap(),
            Value::Float64(1.5)
        );
        assert_eq!(
            Value::parse_scalar(" TRUE ", DataType::Boolean).unwrap(),
            Value::Boolean(true)
        );
        assert_eq!(
            Value::parse_scalar("   ", DataType::Int64).unwrap(),
            Value::Null
        );
        assert_eq!(
            Value::parse_scalar("anything", DataType::Null).unwrap(),
            Value::Null
        );
        assert!(
            Value::parse_scalar("not-a-number", DataType::Int64)
                .unwrap_err()
                .to_string()
                .contains("not an int64 value")
        );
    }

    #[test]
    fn cast_int_to_float_rounds_beyond_the_exact_range() {
        // 2^53 + 1 is not exactly representable as f64 and rounds to 2^53.
        assert_eq!(
            Value::Int64(9_007_199_254_740_993)
                .cast_to(DataType::Float64)
                .unwrap(),
            Value::Float64(9_007_199_254_740_992.0)
        );
        assert_eq!(
            Value::Int64(i64::MAX).cast_to(DataType::Float64).unwrap(),
            Value::Float64(9_223_372_036_854_775_808.0)
        );
    }

    #[test]
    fn cast_float_to_int_truncates_and_checks_range() {
        assert_eq!(
            Value::Float64(1.9).cast_to(DataType::Int64).unwrap(),
            Value::Int64(1)
        );
        assert_eq!(
            Value::Float64(-1.9).cast_to(DataType::Int64).unwrap(),
            Value::Int64(-1)
        );
        assert_eq!(
            Value::Float64(-(2f64.powi(63)))
                .cast_to(DataType::Int64)
                .unwrap(),
            Value::Int64(i64::MIN)
        );
        assert!(
            Value::Float64(2f64.powi(63))
                .cast_to(DataType::Int64)
                .is_err()
        );
        assert!(Value::Float64(f64::NAN).cast_to(DataType::Int64).is_err());
    }

    #[test]
    fn compare_values_compares_mixed_numbers_exactly() {
        assert_eq!(
            compare_values(
                ValueRef::Int64(9_007_199_254_740_993),
                ValueRef::Float64(9_007_199_254_740_992.0)
            )
            .unwrap(),
            Some(Ordering::Greater)
        );
        assert_eq!(
            compare_values(
                ValueRef::Int64(i64::MAX),
                ValueRef::Float64(9_223_372_036_854_775_808.0)
            )
            .unwrap(),
            Some(Ordering::Less)
        );
        assert_eq!(
            compare_values(
                ValueRef::Int64(i64::MIN),
                ValueRef::Float64(-9_223_372_036_854_775_808.0)
            )
            .unwrap(),
            Some(Ordering::Equal)
        );
        assert_eq!(
            compare_values(ValueRef::Int64(2), ValueRef::Float64(2.5)).unwrap(),
            Some(Ordering::Less)
        );
        assert_eq!(
            compare_values(ValueRef::Int64(-2), ValueRef::Float64(-2.5)).unwrap(),
            Some(Ordering::Greater)
        );
        assert_eq!(
            compare_values(ValueRef::Int64(1), ValueRef::Float64(f64::NAN)).unwrap(),
            None
        );
        assert_eq!(
            compare_values(ValueRef::Int64(1), ValueRef::Null).unwrap(),
            None
        );
        assert!(
            compare_values(ValueRef::Int64(1), ValueRef::Utf8("1"))
                .unwrap_err()
                .to_string()
                .contains("cannot compare")
        );
    }

    #[test]
    fn cast_supports_text_and_rejects_boolean_number_crossings() {
        assert_eq!(
            Value::Boolean(true).cast_to(DataType::Utf8).unwrap(),
            Value::Utf8("true".to_string())
        );
        assert_eq!(
            Value::Utf8(" 7 ".to_string())
                .cast_to(DataType::Int64)
                .unwrap(),
            Value::Int64(7)
        );
        assert_eq!(
            Value::Utf8("  keep  ".to_string())
                .cast_to(DataType::Utf8)
                .unwrap(),
            Value::Utf8("  keep  ".to_string())
        );
        assert!(Value::Boolean(true).cast_to(DataType::Int64).is_err());
        assert!(Value::Int64(1).cast_to(DataType::Boolean).is_err());
        assert!(Value::Null.cast_to(DataType::Int64).unwrap().is_null());
    }
}
