//! Scalar values, SQL data types and the hashable keys used for grouping.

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

    /// Compares two values, applying numeric coercion between integers and
    /// floats. Returns `None` when either side is null, or when the types are
    /// not comparable.
    #[must_use]
    pub fn compare(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Self::Null, _) | (_, Self::Null) => None,
            (Self::Boolean(a), Self::Boolean(b)) => Some(a.cmp(b)),
            (Self::Int64(a), Self::Int64(b)) => Some(a.cmp(b)),
            (Self::Float64(a), Self::Float64(b)) => Some(a.total_cmp(b)),
            (Self::Int64(a), Self::Float64(b)) => (*a as f64).partial_cmp(b),
            (Self::Float64(a), Self::Int64(b)) => a.partial_cmp(&(*b as f64)),
            (Self::Utf8(a), Self::Utf8(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }

    /// Parses a scalar from CSV text according to `data_type`.
    ///
    /// Empty text is parsed as a null value. Text columns keep the value
    /// verbatim otherwise.
    pub fn parse_scalar(text: &str, data_type: DataType) -> Result<Self> {
        let trimmed = text.trim();
        if trimmed.is_empty() {
            return Ok(Self::Null);
        }
        match data_type {
            DataType::Null => Ok(Self::Null),
            DataType::Boolean => match trimmed.to_ascii_lowercase().as_str() {
                "true" | "t" | "1" | "yes" => Ok(Self::Boolean(true)),
                "false" | "f" | "0" | "no" => Ok(Self::Boolean(false)),
                other => Err(Error::type_error(format!(
                    "'{other}' is not a boolean value"
                ))),
            },
            DataType::Int64 => trimmed
                .parse::<i64>()
                .map(Self::Int64)
                .map_err(|_| Error::type_error(format!("'{trimmed}' is not an int64 value"))),
            DataType::Float64 => trimmed
                .parse::<f64>()
                .map(Self::Float64)
                .map_err(|_| Error::type_error(format!("'{trimmed}' is not a float64 value"))),
            DataType::Utf8 => Ok(Self::Utf8(trimmed.to_string())),
        }
    }

    /// Converts this value to `target`, returning a type error when the
    /// conversion is not defined.
    pub fn cast_to(&self, target: DataType) -> Result<Self> {
        match (self, target) {
            (Self::Null, _) | (_, DataType::Null) => Ok(Self::Null),
            (value, DataType::Boolean) if value.data_type() == DataType::Boolean => {
                Ok(value.clone())
            }
            (value, DataType::Int64) if value.data_type() == DataType::Int64 => Ok(value.clone()),
            (value, DataType::Float64) if value.data_type() == DataType::Float64 => {
                Ok(value.clone())
            }
            (Self::Int64(number), DataType::Float64) => Ok(Self::Float64(*number as f64)),
            (value, DataType::Utf8) if value.data_type() == DataType::Utf8 => Ok(value.clone()),
            _ => Err(Error::type_error(format!(
                "cannot cast {} to {target}",
                self.data_type()
            ))),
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
