//! Scalar values, SQL data types and the hashable keys used for grouping.
//!
//! Numeric coercion follows one set of rules across the engine:
//!
//! - `Int64` and `Float64` compare exactly via [`compare_values`], including
//!   mixed comparisons beyond `2^53`; a mixed comparison with `NaN` yields no
//!   ordering, and `NULL` yields no ordering without being a type error.
//! - Hashable [`Key`]s use the same exact equality for mixed `Int64`,
//!   `Float64` and `Decimal` values, so hash joins, grouping and distinct do
//!   not round integers or decimals beyond `2^53`; decimal keys are
//!   canonicalised across scales.
//! - Widening `Int64` to `Float64` uses [`int64_to_float64`], which rounds to
//!   the nearest representable value outside the exactly representable
//!   `±2^53` range. Mixed numeric arithmetic and float columns use the same
//!   widening helper.
//! - `Decimal` values are exact fixed-precision numbers (see [`Decimal`]):
//!   comparisons between `int64`, `decimal` and `float64` are exact, including
//!   mixed decimal/float comparisons, while arithmetic uses the common numeric
//!   type (`int64` -> `decimal` -> `float64`).
//! - `CAST` uses [`Value::cast_to`], which may fail for out-of-range float to
//!   integer conversions; see its documentation for the full conversion matrix.

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};

use crate::decimal::Decimal;
use crate::error::{Error, Result};
use crate::temporal::{Date, MICROS_PER_DAY, Timestamp};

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
    /// Exact fixed-precision decimal (up to 38 significant digits and 18
    /// fractional digits).
    Decimal,
    /// Calendar date stored as days since `1970-01-01`.
    Date,
    /// Naive/UTC timestamp stored as microseconds since `1970-01-01 00:00:00`.
    Timestamp,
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
            Self::Decimal => "decimal",
            Self::Date => "date",
            Self::Timestamp => "timestamp",
            Self::Utf8 => "utf8",
        }
    }

    /// Parses a type name, accepting a few common aliases.
    ///
    /// ```
    /// use sqlson_types::DataType;
    /// assert_eq!(DataType::parse("int").unwrap(), DataType::Int64);
    /// assert_eq!(DataType::parse("double").unwrap(), DataType::Float64);
    /// assert_eq!(DataType::parse("decimal").unwrap(), DataType::Decimal);
    /// assert!(DataType::parse("uuid").is_none());
    /// ```
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        match name.trim().to_ascii_lowercase().as_str() {
            "null" => Some(Self::Null),
            "bool" | "boolean" => Some(Self::Boolean),
            "int" | "int64" | "integer" | "bigint" | "long" => Some(Self::Int64),
            "float" | "float64" | "double" | "real" => Some(Self::Float64),
            "decimal" | "dec" | "numeric" => Some(Self::Decimal),
            "date" => Some(Self::Date),
            "timestamp" | "datetime" => Some(Self::Timestamp),
            "text" | "utf8" | "string" | "varchar" => Some(Self::Utf8),
            _ => None,
        }
    }

    /// Returns true for integer, decimal and floating point types.
    #[must_use]
    pub fn is_numeric(self) -> bool {
        matches!(self, Self::Int64 | Self::Float64 | Self::Decimal)
    }

    /// Returns true for `date` and `timestamp`.
    #[must_use]
    pub fn is_temporal(self) -> bool {
        matches!(self, Self::Date | Self::Timestamp)
    }

    /// The smallest type that can represent values of both inputs.
    #[must_use]
    pub fn common(self, other: Self) -> Option<Self> {
        match (self, other) {
            (Self::Null, other) | (other, Self::Null) => Some(other),
            (Self::Utf8, _) | (_, Self::Utf8) => Some(Self::Utf8),
            (Self::Int64, Self::Decimal) | (Self::Decimal, Self::Int64) => Some(Self::Decimal),
            (Self::Int64, Self::Float64)
            | (Self::Float64, Self::Int64)
            | (Self::Decimal, Self::Float64)
            | (Self::Float64, Self::Decimal) => Some(Self::Float64),
            (Self::Date, Self::Timestamp) | (Self::Timestamp, Self::Date) => Some(Self::Timestamp),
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
    /// Exact fixed-precision decimal value.
    Decimal(Decimal),
    /// Calendar date value.
    Date(Date),
    /// Naive/UTC timestamp value.
    Timestamp(Timestamp),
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
            Self::Decimal(_) => DataType::Decimal,
            Self::Date(_) => DataType::Date,
            Self::Timestamp(_) => DataType::Timestamp,
            Self::Utf8(_) => DataType::Utf8,
        }
    }

    /// True for [`Value::Null`].
    #[must_use]
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    /// Estimated memory bytes held by this value, including heap text bytes.
    #[must_use]
    pub fn estimated_memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>().saturating_add(match self {
            Self::Utf8(text) => text.len(),
            _ => 0,
        })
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
            DataType::Decimal => {
                let trimmed = text.trim();
                if trimmed.is_empty() {
                    return Ok(Self::Null);
                }
                Decimal::parse(trimmed)
                    .map(Self::Decimal)
                    .map_err(|_| Error::type_error(format!("'{trimmed}' is not a decimal value")))
            }
            DataType::Date => {
                let trimmed = text.trim();
                if trimmed.is_empty() {
                    return Ok(Self::Null);
                }
                Date::parse(trimmed).map(Self::Date)
            }
            DataType::Timestamp => {
                let trimmed = text.trim();
                if trimmed.is_empty() {
                    return Ok(Self::Null);
                }
                Timestamp::parse(trimmed).map(Self::Timestamp)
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
    /// - `int64` converts exactly to `decimal`.
    /// - `float64` casts to `decimal` using its shortest round-tripping
    ///   decimal representation and fails for `NaN`, infinities or values
    ///   outside the decimal precision/scale bounds.
    /// - `float64` casts to `int64` by truncating toward zero and fails for
    ///   `NaN` or values outside `[i64::MIN, 2^63)`.
    /// - `decimal` casts to `float64` by rounding to the nearest `f64`, and to
    ///   `int64` by truncating toward zero, failing when the result is outside
    ///   the `int64` range.
    /// - Numbers and booleans format as `utf8`.
    /// - `utf8` parses as the target scalar with [`Value::parse_scalar`].
    /// - Boolean/number conversions are rejected; cast through `utf8` instead.
    pub fn cast_to(&self, target: DataType) -> Result<Self> {
        match (self, target) {
            (Self::Null, _) | (_, DataType::Null) => Ok(Self::Null),
            (Self::Boolean(value), DataType::Boolean) => Ok(Self::Boolean(*value)),
            (Self::Boolean(value), DataType::Utf8) => Ok(Self::Utf8(value.to_string())),
            (
                Self::Boolean(_),
                DataType::Int64
                | DataType::Float64
                | DataType::Decimal
                | DataType::Date
                | DataType::Timestamp,
            ) => Err(Error::type_error(format!(
                "cannot cast {} to {target}",
                self.data_type()
            ))),
            (Self::Int64(value), DataType::Int64) => Ok(Self::Int64(*value)),
            (Self::Int64(value), DataType::Float64) => Ok(Self::Float64(int64_to_float64(*value))),
            (Self::Int64(value), DataType::Decimal) => Ok(Self::Decimal(Decimal::from_i64(*value))),
            (Self::Int64(value), DataType::Utf8) => Ok(Self::Utf8(value.to_string())),
            (Self::Int64(_), DataType::Boolean | DataType::Date | DataType::Timestamp) => Err(
                Error::type_error(format!("cannot cast {} to {target}", self.data_type())),
            ),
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
            (Self::Float64(value), DataType::Decimal) => {
                Ok(Self::Decimal(Decimal::from_f64(*value)?))
            }
            (Self::Float64(value), DataType::Utf8) => Ok(Self::Utf8(value.to_string())),
            (Self::Float64(_), DataType::Boolean | DataType::Date | DataType::Timestamp) => Err(
                Error::type_error(format!("cannot cast {} to {target}", self.data_type())),
            ),
            (Self::Decimal(value), DataType::Decimal) => Ok(Self::Decimal(*value)),
            (Self::Decimal(value), DataType::Int64) => Ok(Self::Int64(value.to_i64()?)),
            (Self::Decimal(value), DataType::Float64) => Ok(Self::Float64(value.to_f64())),
            (Self::Decimal(value), DataType::Utf8) => Ok(Self::Utf8(value.to_string())),
            (Self::Decimal(_), DataType::Boolean | DataType::Date | DataType::Timestamp) => Err(
                Error::type_error(format!("cannot cast {} to {target}", self.data_type())),
            ),
            (Self::Date(value), DataType::Date) => Ok(Self::Date(*value)),
            (Self::Date(value), DataType::Timestamp) => Ok(Self::Timestamp(value.to_timestamp())),
            (Self::Date(value), DataType::Utf8) => Ok(Self::Utf8(value.to_string())),
            (
                Self::Date(_),
                DataType::Boolean | DataType::Int64 | DataType::Float64 | DataType::Decimal,
            ) => Err(Error::type_error(format!(
                "cannot cast {} to {target}",
                self.data_type()
            ))),
            (Self::Timestamp(value), DataType::Timestamp) => Ok(Self::Timestamp(*value)),
            (Self::Timestamp(value), DataType::Date) => Ok(Self::Date(value.date())),
            (Self::Timestamp(value), DataType::Utf8) => Ok(Self::Utf8(value.to_string())),
            (
                Self::Timestamp(_),
                DataType::Boolean | DataType::Int64 | DataType::Float64 | DataType::Decimal,
            ) => Err(Error::type_error(format!(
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
    /// a key and all NaN bit patterns collapse to one key. Numeric keys
    /// (`Int64`, `Float64` and `Decimal`) are equal only when they represent
    /// the same numeric value exactly, and decimal keys ignore trailing
    /// fractional zeros. Integers and decimals outside the exactly
    /// representable `±2^53` range are never rounded to match a float key.
    #[must_use]
    pub fn to_key(&self) -> Key {
        ValueRef::from(self).to_key()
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
    /// Exact fixed-precision decimal value.
    Decimal(Decimal),
    /// Calendar date value.
    Date(Date),
    /// Naive/UTC timestamp value.
    Timestamp(Timestamp),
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
            Self::Decimal(_) => DataType::Decimal,
            Self::Date(_) => DataType::Date,
            Self::Timestamp(_) => DataType::Timestamp,
            Self::Utf8(_) => DataType::Utf8,
        }
    }

    /// A hashable representation of this borrowed value.
    #[must_use]
    pub fn to_key(self) -> Key {
        match self {
            Self::Null => Key::Null,
            Self::Boolean(value) => Key::Boolean(value),
            Self::Int64(value) => Key::Int64(value),
            Self::Float64(value) => Key::Float64(canonical_float_bits(value)),
            Self::Decimal(value) => {
                let (mantissa, scale) = value.canonical_parts();
                Key::Decimal { mantissa, scale }
            }
            Self::Date(value) => Key::Date(value.days()),
            Self::Timestamp(value) => Key::Timestamp(value.micros()),
            Self::Utf8(value) => Key::Utf8(value.into()),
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
            Value::Decimal(value) => Self::Decimal(*value),
            Value::Date(value) => Self::Date(*value),
            Value::Timestamp(value) => Self::Timestamp(*value),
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
        (ValueRef::Decimal(left), ValueRef::Decimal(right)) => Ok(Some(left.cmp(&right))),
        (ValueRef::Decimal(left), ValueRef::Int64(right)) => {
            Ok(Some(left.cmp(&Decimal::from_i64(right))))
        }
        (ValueRef::Int64(left), ValueRef::Decimal(right)) => {
            Ok(Some(Decimal::from_i64(left).cmp(&right)))
        }
        (ValueRef::Decimal(left), ValueRef::Float64(right)) => Ok(left.compare_to_f64(right)),
        (ValueRef::Float64(left), ValueRef::Decimal(right)) => {
            Ok(right.compare_to_f64(left).map(Ordering::reverse))
        }
        (ValueRef::Date(left), ValueRef::Date(right)) => Ok(Some(left.cmp(&right))),
        (ValueRef::Timestamp(left), ValueRef::Timestamp(right)) => Ok(Some(left.cmp(&right))),
        (ValueRef::Date(left), ValueRef::Timestamp(right)) => {
            Ok(Some(left.to_timestamp().cmp(&right)))
        }
        (ValueRef::Timestamp(left), ValueRef::Date(right)) => {
            Ok(Some(left.cmp(&right.to_timestamp())))
        }
        (ValueRef::Utf8(left), ValueRef::Utf8(right)) => Ok(Some(left.cmp(right))),
        (left, right) => Err(Error::type_error(format!(
            "cannot compare {} with {}",
            left.data_type(),
            right.data_type()
        ))),
    }
}

// -2^63 and 2^63 are both exactly representable as f64.
const I64_MIN_F64: f64 = -9_223_372_036_854_775_808.0;
const I64_MAX_PLUS_ONE_F64: f64 = 9_223_372_036_854_775_808.0;

fn compare_int_float(integer: i64, float: f64) -> Option<Ordering> {
    if float.is_nan() {
        return None;
    }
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

/// Returns `value` as an `i64` when it is an integral number in range.
///
/// This is the canonical integer class used for mixed numeric key equality;
/// `-0.0` maps to `0` while `NaN`, infinities, fractions and values outside
/// the `i64` range return `None`.
fn exact_int64(value: f64) -> Option<i64> {
    if !value.is_finite() {
        return None;
    }
    let truncated = value.trunc();
    if truncated != value {
        return None;
    }
    if truncated < I64_MIN_F64 || truncated >= I64_MAX_PLUS_ONE_F64 {
        return None;
    }
    let integer = truncated as i64;
    (int64_to_float64(integer) == truncated).then_some(integer)
}

/// Returns `value` as an `i64` when the decimal is an exact integer in range.
fn decimal_exact_int64(value: Decimal) -> Option<i64> {
    let integer = value.to_i64().ok()?;
    (value.cmp(&Decimal::from_i64(integer)) == Ordering::Equal).then_some(integer)
}

/// Returns the exact `f64` equal to `value`, if one exists.
fn decimal_exact_float64(value: Decimal) -> Option<f64> {
    let candidate = value.to_f64();
    (value.compare_to_f64(candidate) == Some(Ordering::Equal)).then_some(candidate)
}

fn key_decimal(mantissa: i128, scale: u8) -> Option<Decimal> {
    Decimal::new(mantissa, scale).ok()
}

/// Canonical bit pattern used when hashing or comparing floating point keys.
///
/// `-0.0` collapses to `0.0` and every NaN bit pattern collapses to the
/// canonical quiet NaN, matching [`Value::to_key`] semantics.
#[must_use]
pub fn canonical_float_bits(value: f64) -> u64 {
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
            Self::Decimal(value) => write!(f, "{value}"),
            Self::Date(value) => write!(f, "{value}"),
            Self::Timestamp(value) => write!(f, "{value}"),
            Self::Utf8(value) => f.write_str(value),
        }
    }
}

/// Hashable, comparable form of a [`Value`].
///
/// Grouping and hash joins need `Eq + Hash`, which SQL values deliberately do
/// not implement because of floating point NaN. Keys canonicalise floats and
/// decimal scales; numeric keys across `Int64`, `Float64` and `Decimal`
/// compare equal only when they represent the same numeric value exactly,
/// matching [`compare_values`] equality for mixed numeric values.
#[derive(Debug, Clone)]
pub enum Key {
    /// A null key. Null group keys are grouped together, like any other value.
    Null,
    /// Boolean key.
    Boolean(bool),
    /// Integer key, including integer values paired with an exact float key.
    Int64(i64),
    /// Float key stored as canonical bits.
    Float64(u64),
    /// Decimal key stored as canonical (scale-reduced) mantissa and scale.
    Decimal {
        /// Canonical signed mantissa.
        mantissa: i128,
        /// Canonical scale with trailing fractional zeros removed.
        scale: u8,
    },
    /// Calendar date key stored as days since `1970-01-01`.
    Date(i32),
    /// Timestamp key stored as microseconds since `1970-01-01 00:00:00`.
    Timestamp(i64),
    /// Text key.
    Utf8(Box<str>),
}

impl PartialEq for Key {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Null, Self::Null) => true,
            (Self::Boolean(left), Self::Boolean(right)) => left == right,
            (Self::Utf8(left), Self::Utf8(right)) => left == right,
            (Self::Int64(left), Self::Int64(right)) => left == right,
            (Self::Date(left), Self::Date(right)) => left == right,
            (Self::Timestamp(left), Self::Timestamp(right)) => left == right,
            (Self::Date(date), Self::Timestamp(ts)) | (Self::Timestamp(ts), Self::Date(date)) => {
                i64::from(*date) * MICROS_PER_DAY == *ts
            }
            (Self::Float64(left), Self::Float64(right)) => {
                canonical_float_bits(f64::from_bits(*left))
                    == canonical_float_bits(f64::from_bits(*right))
            }
            (Self::Int64(integer), Self::Float64(bits))
            | (Self::Float64(bits), Self::Int64(integer)) => {
                exact_int64(f64::from_bits(*bits)) == Some(*integer)
            }
            (
                Self::Decimal {
                    mantissa: left_mantissa,
                    scale: left_scale,
                },
                Self::Decimal {
                    mantissa: right_mantissa,
                    scale: right_scale,
                },
            ) => match (
                key_decimal(*left_mantissa, *left_scale),
                key_decimal(*right_mantissa, *right_scale),
            ) {
                (Some(left), Some(right)) => left == right,
                _ => left_mantissa == right_mantissa && left_scale == right_scale,
            },
            (Self::Decimal { mantissa, scale }, Self::Int64(integer))
            | (Self::Int64(integer), Self::Decimal { mantissa, scale }) => {
                key_decimal(*mantissa, *scale).is_some_and(|decimal| {
                    decimal.cmp(&Decimal::from_i64(*integer)) == Ordering::Equal
                })
            }
            (Self::Decimal { mantissa, scale }, Self::Float64(bits))
            | (Self::Float64(bits), Self::Decimal { mantissa, scale }) => {
                key_decimal(*mantissa, *scale).is_some_and(|decimal| {
                    decimal.compare_to_f64(f64::from_bits(*bits)) == Some(Ordering::Equal)
                })
            }
            _ => false,
        }
    }
}

impl Eq for Key {}

impl Hash for Key {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Self::Null => 0u8.hash(state),
            Self::Boolean(value) => {
                1u8.hash(state);
                value.hash(state);
            }
            Self::Int64(value) => {
                2u8.hash(state);
                value.hash(state);
            }
            Self::Float64(bits) => {
                let value = f64::from_bits(*bits);
                if let Some(integer) = exact_int64(value) {
                    // Hash an exact integral float in the same class as int64.
                    2u8.hash(state);
                    integer.hash(state);
                } else {
                    3u8.hash(state);
                    canonical_float_bits(value).hash(state);
                }
            }
            Self::Decimal { mantissa, scale } => {
                if let Some(decimal) = key_decimal(*mantissa, *scale) {
                    if let Some(integer) = decimal_exact_int64(decimal) {
                        // Integral decimals share the int64 class.
                        2u8.hash(state);
                        integer.hash(state);
                    } else if let Some(float) = decimal_exact_float64(decimal) {
                        // Decimals equal to an exact float share the float class.
                        3u8.hash(state);
                        canonical_float_bits(float).hash(state);
                    } else {
                        5u8.hash(state);
                        let (mantissa, scale) = decimal.canonical_parts();
                        mantissa.hash(state);
                        scale.hash(state);
                    }
                } else {
                    5u8.hash(state);
                    mantissa.hash(state);
                    scale.hash(state);
                }
            }
            Self::Date(days) => {
                // Share tag 6 and microsecond representation with Timestamp so
                // equal midnight Date/Timestamp keys hash identically.
                6u8.hash(state);
                (i64::from(*days) * MICROS_PER_DAY).hash(state);
            }
            Self::Timestamp(micros) => {
                6u8.hash(state);
                micros.hash(state);
            }
            Self::Utf8(value) => {
                4u8.hash(state);
                value.hash(state);
            }
        }
    }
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
            Self::Decimal { .. } => DataType::Decimal,
            Self::Date(_) => DataType::Date,
            Self::Timestamp(_) => DataType::Timestamp,
            Self::Utf8(_) => DataType::Utf8,
        }
    }

    /// Estimated memory bytes held by this key, including heap text bytes.
    #[must_use]
    pub fn estimated_memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>().saturating_add(match self {
            Self::Utf8(text) => text.len(),
            _ => 0,
        })
    }
}

#[cfg(test)]
mod tests {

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
    fn hash_key(key: &Key) -> u64 {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        hasher.finish()
    }

    #[test]
    fn numeric_keys_match_compare_values_for_mixed_numbers() {
        let integers = [
            i64::MIN,
            -9_007_199_254_740_994,
            -9_007_199_254_740_993,
            -9_007_199_254_740_992,
            -1,
            0,
            1,
            9_007_199_254_740_992,
            9_007_199_254_740_993,
            9_007_199_254_740_994,
            i64::MAX,
        ];
        let floats = [
            f64::NEG_INFINITY,
            -9_223_372_036_854_775_808.0,
            -9_007_199_254_740_994.0,
            -9_007_199_254_740_992.0,
            -2.5,
            -1.0,
            -0.0,
            0.0,
            1.0,
            1.5,
            9_007_199_254_740_992.0,
            9_007_199_254_740_994.0,
            9_223_372_036_854_775_808.0,
            f64::INFINITY,
            f64::NAN,
        ];
        for integer in integers {
            for float in floats {
                let int_key = Key::new(&Value::Int64(integer));
                let float_key = Key::new(&Value::Float64(float));
                let compare_equal =
                    compare_values(ValueRef::Int64(integer), ValueRef::Float64(float)).unwrap()
                        == Some(Ordering::Equal);
                assert_eq!(
                    int_key == float_key,
                    compare_equal,
                    "key equality mismatch for {integer} and {float}"
                );
                if compare_equal {
                    assert_eq!(
                        hash_key(&int_key),
                        hash_key(&float_key),
                        "equal keys must hash alike: {integer} and {float}"
                    );
                }
            }
        }
    }

    #[test]
    fn numeric_keys_keep_exact_int_and_float_pairs_in_hash_maps() {
        use std::collections::HashMap;

        let pairs = [
            (0, -0.0),
            (9_007_199_254_740_992, 9_007_199_254_740_992.0),
            (9_007_199_254_740_994, 9_007_199_254_740_994.0),
            (i64::MIN, -9_223_372_036_854_775_808.0),
        ];
        let mut map = HashMap::new();
        for (index, (integer, float)) in pairs.into_iter().enumerate() {
            let int_key = Value::Int64(integer).to_key();
            let float_key = Value::Float64(float).to_key();
            assert_eq!(int_key, float_key);
            assert_eq!(hash_key(&int_key), hash_key(&float_key));
            map.insert(int_key, index);
            assert_eq!(map.get(&float_key), Some(&index));
        }
        assert_ne!(
            Value::Int64(9_007_199_254_740_993).to_key(),
            Value::Float64(9_007_199_254_740_992.0).to_key()
        );
        assert_ne!(
            Value::Int64(i64::MAX).to_key(),
            Value::Float64(9_223_372_036_854_775_808.0).to_key()
        );
        assert_ne!(Value::Int64(0).to_key(), Value::Float64(f64::NAN).to_key());
        assert_eq!(Value::Float64(-0.0).to_key(), Value::Float64(0.0).to_key());
        assert_eq!(
            Value::Float64(f64::NAN).to_key(),
            Value::Float64(f64::from_bits(0x7ff8_0000_0000_0001)).to_key()
        );
    }

    #[test]
    fn decimal_type_names_and_common_coercions() {
        assert_eq!(DataType::parse("decimal"), Some(DataType::Decimal));
        assert_eq!(DataType::parse("numeric"), Some(DataType::Decimal));
        assert_eq!(DataType::parse("dec"), Some(DataType::Decimal));
        assert_eq!(DataType::Decimal.name(), "decimal");
        assert!(DataType::Decimal.is_numeric());
        assert_eq!(
            DataType::common(DataType::Int64, DataType::Decimal),
            Some(DataType::Decimal)
        );
        assert_eq!(
            DataType::common(DataType::Decimal, DataType::Float64),
            Some(DataType::Float64)
        );
        assert_eq!(
            DataType::common(DataType::Decimal, DataType::Utf8),
            Some(DataType::Utf8)
        );
        assert_eq!(
            DataType::common(DataType::Decimal, DataType::Null),
            Some(DataType::Decimal)
        );
    }

    #[test]
    fn parse_scalar_handles_decimals() {
        let parsed = Value::parse_scalar(" 12.50 ", DataType::Decimal).unwrap();
        assert_eq!(parsed.to_string(), "12.50");
        assert_eq!(
            Value::parse_scalar("   ", DataType::Decimal).unwrap(),
            Value::Null
        );
        assert_eq!(
            Value::parse_scalar("", DataType::Decimal).unwrap(),
            Value::Null
        );
        let error = Value::parse_scalar("not-a-decimal", DataType::Decimal).unwrap_err();
        assert!(error.to_string().contains("not a decimal value"), "{error}");
        let error = Value::parse_scalar("0.0000000000000000001", DataType::Decimal).unwrap_err();
        assert!(error.to_string().contains("not a decimal value"), "{error}");
    }

    #[test]
    fn casts_decimals_across_the_numeric_types() {
        let one_point_five = Value::Decimal(Decimal::parse("1.5").unwrap());
        assert_eq!(
            one_point_five.cast_to(DataType::Int64).unwrap(),
            Value::Int64(1)
        );
        assert_eq!(
            one_point_five.cast_to(DataType::Float64).unwrap(),
            Value::Float64(1.5)
        );
        assert_eq!(
            Value::Decimal(Decimal::parse("12.30").unwrap())
                .cast_to(DataType::Utf8)
                .unwrap(),
            Value::Utf8("12.30".to_string())
        );
        assert_eq!(
            Value::Int64(42).cast_to(DataType::Decimal).unwrap(),
            Value::Decimal(Decimal::parse("42").unwrap())
        );
        assert_eq!(
            Value::Float64(1.25).cast_to(DataType::Decimal).unwrap(),
            Value::Decimal(Decimal::parse("1.25").unwrap())
        );
        assert_eq!(
            Value::Utf8(" 12.50 ".to_string())
                .cast_to(DataType::Decimal)
                .unwrap(),
            Value::Decimal(Decimal::parse("12.50").unwrap())
        );
        assert!(Value::Float64(f64::NAN).cast_to(DataType::Decimal).is_err());
        assert!(
            Value::Float64(f64::INFINITY)
                .cast_to(DataType::Decimal)
                .is_err()
        );
        assert!(
            Value::Decimal(Decimal::parse("1.0").unwrap())
                .cast_to(DataType::Boolean)
                .is_err()
        );
        assert!(Value::Boolean(true).cast_to(DataType::Decimal).is_err());
        assert_eq!(
            Value::Decimal(Decimal::parse("1.0").unwrap())
                .cast_to(DataType::Null)
                .unwrap(),
            Value::Null
        );
    }

    #[test]
    fn compares_decimals_with_other_numeric_types() {
        let one_five = Decimal::parse("1.5").unwrap();
        assert_eq!(
            compare_values(
                ValueRef::Decimal(one_five),
                ValueRef::Decimal(Decimal::parse("1.50").unwrap())
            )
            .unwrap(),
            Some(Ordering::Equal)
        );
        assert_eq!(
            compare_values(
                ValueRef::Decimal(Decimal::parse("9007199254740993").unwrap()),
                ValueRef::Int64(9_007_199_254_740_992)
            )
            .unwrap(),
            Some(Ordering::Greater)
        );
        assert_eq!(
            compare_values(
                ValueRef::Decimal(Decimal::parse("0.5").unwrap()),
                ValueRef::Float64(0.5)
            )
            .unwrap(),
            Some(Ordering::Equal)
        );
        assert_eq!(
            compare_values(
                ValueRef::Decimal(Decimal::parse("0.1").unwrap()),
                ValueRef::Float64(0.1)
            )
            .unwrap(),
            Some(Ordering::Less)
        );
        assert_eq!(
            compare_values(
                ValueRef::Decimal(Decimal::parse("1").unwrap()),
                ValueRef::Float64(f64::NAN)
            )
            .unwrap(),
            None
        );
        assert!(
            compare_values(ValueRef::Decimal(one_five), ValueRef::Utf8("1.5"))
                .unwrap_err()
                .to_string()
                .contains("cannot compare")
        );
    }

    #[test]
    fn decimal_keys_are_canonical_across_scales() {
        let left = Value::Decimal(Decimal::parse("1.50").unwrap());
        let right = Value::Decimal(Decimal::parse("1.5").unwrap());
        assert_eq!(left.to_key(), right.to_key());
        assert_eq!(left.to_key().data_type(), DataType::Decimal);
        assert_eq!(
            Value::Decimal(Decimal::parse("0.00").unwrap()).to_key(),
            Value::Decimal(Decimal::parse("0").unwrap()).to_key()
        );
        assert_ne!(
            left.to_key(),
            Value::Decimal(Decimal::parse("1.51").unwrap()).to_key()
        );
        assert_eq!(
            hash_key(&left.to_key()),
            hash_key(&right.to_key()),
            "canonical decimal keys must hash alike across scales"
        );
    }

    #[test]
    fn decimal_keys_match_compare_values_across_numeric_types() {
        let decimals = [
            "-9223372036854775808",
            "-1.25",
            "0",
            "0.00",
            "0.1",
            "0.5",
            "1",
            "1.00",
            "1.5",
            "9007199254740992",
            "9007199254740993",
            "9007199254740994",
            "9223372036854775807",
            "9223372036854775808",
            "9223372036854775808.0",
        ];
        let integers = [
            i64::MIN,
            -1,
            0,
            1,
            9_007_199_254_740_992,
            9_007_199_254_740_993,
            9_007_199_254_740_994,
            i64::MAX,
        ];
        let floats = [
            f64::NEG_INFINITY,
            -9_223_372_036_854_775_808.0,
            -9_007_199_254_740_992.0,
            -1.25,
            -0.0,
            0.0,
            0.1,
            0.5,
            1.0,
            1.5,
            9_007_199_254_740_992.0,
            9_007_199_254_740_994.0,
            9_223_372_036_854_775_808.0,
            f64::INFINITY,
            f64::NAN,
        ];
        for text in decimals {
            let decimal = Decimal::parse(text).unwrap();
            let decimal_key = Key::new(&Value::Decimal(decimal));
            for integer in integers {
                let int_key = Key::new(&Value::Int64(integer));
                let compare_equal =
                    compare_values(ValueRef::Decimal(decimal), ValueRef::Int64(integer)).unwrap()
                        == Some(Ordering::Equal);
                assert_eq!(
                    decimal_key == int_key,
                    compare_equal,
                    "decimal/int key equality mismatch for {text} and {integer}"
                );
                if compare_equal {
                    assert_eq!(hash_key(&decimal_key), hash_key(&int_key));
                }
            }
            for float in floats {
                let float_key = Key::new(&Value::Float64(float));
                let compare_equal =
                    compare_values(ValueRef::Decimal(decimal), ValueRef::Float64(float)).unwrap()
                        == Some(Ordering::Equal);
                assert_eq!(
                    decimal_key == float_key,
                    compare_equal,
                    "decimal/float key equality mismatch for {text} and {float}"
                );
                if compare_equal {
                    assert_eq!(hash_key(&decimal_key), hash_key(&float_key));
                }
            }
        }
    }

    #[test]
    fn date_and_timestamp_midnight_keys_match_and_hash_identically() {
        let date = Date::parse("2024-02-29").unwrap();
        let midnight = Timestamp::parse_strict("2024-02-29 00:00:00").unwrap();
        let later = Timestamp::parse_strict("2024-02-29 00:00:00.000001").unwrap();

        let date_key = Key::new(&Value::Date(date));
        let ts_key = Key::new(&Value::Timestamp(midnight));
        let later_key = Key::new(&Value::Timestamp(later));

        assert_eq!(date_key, ts_key);
        assert_eq!(hash_key(&date_key), hash_key(&ts_key));
        assert_ne!(date_key, later_key);
        assert_eq!(
            compare_values(ValueRef::Date(date), ValueRef::Timestamp(midnight)).unwrap(),
            Some(Ordering::Equal)
        );
        assert_eq!(
            compare_values(ValueRef::Date(date), ValueRef::Timestamp(later)).unwrap(),
            Some(Ordering::Less)
        );
        assert_eq!(
            DataType::common(DataType::Date, DataType::Timestamp),
            Some(DataType::Timestamp)
        );
    }
}
