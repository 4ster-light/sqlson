//! Fixed-precision decimal values backed by a scaled `i128` mantissa.
//!
//! A [`Decimal`] represents `mantissa * 10^-scale` with at most
//! [`DECIMAL_MAX_PRECISION`] significant digits and at most
//! [`DECIMAL_MAX_SCALE`] fractional digits. Values keep the scale they were
//! parsed with (so `12.50` displays as `12.50`), while equality, ordering and
//! hash keys compare the represented number, not its spelling.
//!
//! Arithmetic is checked: any operation whose result cannot be represented
//! within the precision and scale bounds fails with a type error instead of
//! silently rounding or wrapping. Division is the exception: it rounds half
//! away from zero to at most [`DECIMAL_MAX_SCALE`] fractional digits, then
//! strips trailing fractional zeros.

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};

use crate::error::{Error, Result};

/// Maximum number of significant decimal digits in a [`Decimal`].
pub const DECIMAL_MAX_PRECISION: u32 = 38;

/// Maximum number of fractional digits in a [`Decimal`].
pub const DECIMAL_MAX_SCALE: u8 = 18;

const fn pow10_const(power: u8) -> u128 {
    let mut value = 1u128;
    let mut index = 0u8;
    while index < power {
        value *= 10;
        index += 1;
    }
    value
}

const MAX_MANTISSA: u128 = pow10_const(DECIMAL_MAX_PRECISION as u8) - 1;

fn pow10(power: u8) -> u128 {
    pow10_const(power)
}

/// A fixed-precision decimal number.
///
/// The value is `mantissa / 10^scale`. Invariants are enforced on
/// construction: `scale <= DECIMAL_MAX_SCALE` and
/// `|mantissa| <= 10^DECIMAL_MAX_PRECISION - 1`.
#[derive(Debug, Clone, Copy)]
pub struct Decimal {
    mantissa: i128,
    scale: u8,
}

impl Decimal {
    /// Builds a decimal from a raw mantissa and scale.
    ///
    /// Returns a type error when `scale` exceeds [`DECIMAL_MAX_SCALE`] or the
    /// mantissa needs more than [`DECIMAL_MAX_PRECISION`] digits.
    pub fn new(mantissa: i128, scale: u8) -> Result<Self> {
        if scale > DECIMAL_MAX_SCALE {
            return Err(Error::type_error(format!(
                "decimal scale {scale} exceeds maximum {DECIMAL_MAX_SCALE}"
            )));
        }
        if mantissa.unsigned_abs() > MAX_MANTISSA {
            return Err(Error::type_error(format!(
                "decimal value exceeds maximum precision of {DECIMAL_MAX_PRECISION} digits"
            )));
        }
        Ok(Self { mantissa, scale })
    }

    /// Builds an exact decimal from an `int64`.
    #[must_use]
    pub fn from_i64(value: i64) -> Self {
        Self {
            mantissa: i128::from(value),
            scale: 0,
        }
    }

    /// Parses decimal text such as `-12.50` or `1.5e3`.
    ///
    /// Surrounding whitespace is ignored. The parser accepts an optional
    /// sign, an optional decimal point, and an optional base-10 exponent.
    /// Values outside the decimal precision and scale bounds are rejected
    /// with a type error.
    pub fn parse(text: &str) -> Result<Self> {
        let trimmed = text.trim();
        if trimmed.is_empty() {
            return Err(Error::type_error("empty decimal value"));
        }
        let bytes = trimmed.as_bytes();
        let mut index = 0usize;
        let negative = match bytes.first() {
            Some(b'-') => {
                index += 1;
                true
            }
            Some(b'+') => {
                index += 1;
                false
            }
            _ => false,
        };

        let mut digits: Vec<u8> = Vec::new();
        let mut fraction_digits: i64 = 0;
        let mut seen_dot = false;
        let mut seen_digit = false;
        while index < bytes.len() {
            match bytes[index] {
                b'0'..=b'9' => {
                    seen_digit = true;
                    digits.push(bytes[index] - b'0');
                    if seen_dot {
                        fraction_digits = fraction_digits
                            .checked_add(1)
                            .ok_or_else(decimal_out_of_range)?;
                    }
                    index += 1;
                }
                b'.' if !seen_dot => {
                    seen_dot = true;
                    index += 1;
                }
                b'e' | b'E' => break,
                _ => {
                    return Err(Error::type_error(format!(
                        "'{trimmed}' is not a decimal value"
                    )));
                }
            }
        }
        if !seen_digit {
            return Err(Error::type_error(format!(
                "'{trimmed}' is not a decimal value"
            )));
        }

        let mut exponent: i64 = 0;
        if index < bytes.len() {
            // The loop above only stops at `e`/`E` or end of input.
            index += 1;
            let mut exponent_negative = false;
            if let Some(&sign) = bytes.get(index) {
                if sign == b'+' {
                    index += 1;
                } else if sign == b'-' {
                    exponent_negative = true;
                    index += 1;
                }
            }
            let mut exponent_digits = false;
            let mut magnitude: i64 = 0;
            while let Some(&byte) = bytes.get(index) {
                if !byte.is_ascii_digit() {
                    return Err(Error::type_error(format!(
                        "'{trimmed}' is not a decimal value"
                    )));
                }
                exponent_digits = true;
                magnitude = magnitude
                    .checked_mul(10)
                    .and_then(|value| value.checked_add(i64::from(byte - b'0')))
                    .ok_or_else(decimal_out_of_range)?;
                index += 1;
            }
            if !exponent_digits {
                return Err(Error::type_error(format!(
                    "'{trimmed}' is not a decimal value"
                )));
            }
            exponent = if exponent_negative {
                magnitude.checked_neg().ok_or_else(decimal_out_of_range)?
            } else {
                magnitude
            };
        }

        let first_nonzero = digits.iter().position(|digit| *digit != 0);
        let Some(first_nonzero) = first_nonzero else {
            let scale = fraction_digits
                .checked_sub(exponent)
                .ok_or_else(decimal_out_of_range)?;
            let scale = if (0..=i64::from(DECIMAL_MAX_SCALE)).contains(&scale) {
                scale as u8
            } else {
                0
            };
            return Ok(Self { mantissa: 0, scale });
        };
        digits.drain(..first_nonzero);

        let mut scale = fraction_digits
            .checked_sub(exponent)
            .ok_or_else(decimal_out_of_range)?;
        if scale < 0 {
            let zeros = scale
                .checked_neg()
                .and_then(|value| usize::try_from(value).ok())
                .ok_or_else(decimal_out_of_range)?;
            if digits.len().saturating_add(zeros) > DECIMAL_MAX_PRECISION as usize {
                return Err(decimal_out_of_range());
            }
            digits.resize(digits.len() + zeros, 0);
            scale = 0;
        }

        while (digits.len() > DECIMAL_MAX_PRECISION as usize
            || scale > i64::from(DECIMAL_MAX_SCALE))
            && scale > 0
            && digits.last() == Some(&0)
        {
            digits.pop();
            scale -= 1;
        }
        if digits.len() > DECIMAL_MAX_PRECISION as usize || scale > i64::from(DECIMAL_MAX_SCALE) {
            return Err(decimal_out_of_range());
        }

        let mut magnitude = 0u128;
        for digit in digits {
            magnitude = magnitude * 10 + u128::from(digit);
        }
        if magnitude > MAX_MANTISSA {
            return Err(decimal_out_of_range());
        }
        let mantissa = i128::try_from(magnitude).map_err(|_| decimal_out_of_range())?;
        let mantissa = if negative { -mantissa } else { mantissa };
        Ok(Self {
            mantissa,
            scale: scale as u8,
        })
    }

    /// Converts a finite `float64` to a decimal using its shortest
    /// round-tripping decimal representation.
    ///
    /// `NaN`, infinities and values outside the decimal range are rejected.
    pub fn from_f64(value: f64) -> Result<Self> {
        if !value.is_finite() {
            return Err(Error::type_error(format!(
                "cannot convert {value} to decimal"
            )));
        }
        Self::parse(&format!("{value:e}"))
            .map_err(|_| Error::type_error("float value is out of range for decimal".to_string()))
    }

    /// The signed unscaled integer mantissa.
    #[must_use]
    pub fn mantissa(self) -> i128 {
        self.mantissa
    }

    /// Number of fractional decimal digits.
    #[must_use]
    pub fn scale(self) -> u8 {
        self.scale
    }

    /// True when the value is zero regardless of scale.
    #[must_use]
    pub fn is_zero(self) -> bool {
        self.mantissa == 0
    }

    /// Converts to `float64`, rounding to the nearest representable value.
    #[must_use]
    pub fn to_f64(self) -> f64 {
        self.to_string().parse::<f64>().unwrap_or(f64::NAN)
    }

    /// Converts to `int64` by truncating toward zero.
    ///
    /// Fails when the truncated value lies outside the `int64` range.
    pub fn to_i64(self) -> Result<i64> {
        let divisor = pow10(self.scale) as i128;
        let truncated = self.mantissa / divisor;
        if truncated < i128::from(i64::MIN) || truncated > i128::from(i64::MAX) {
            return Err(Error::type_error(
                "decimal value is out of range for int64".to_string(),
            ));
        }
        Ok(truncated as i64)
    }

    /// Checked addition, aligning both operands to the larger scale.
    pub fn checked_add(self, other: Self) -> Result<Self> {
        let target = self.scale.max(other.scale);
        let left = self
            .aligned_mantissa(target)
            .ok_or_else(|| decimal_overflow("addition"))?;
        let right = other
            .aligned_mantissa(target)
            .ok_or_else(|| decimal_overflow("addition"))?;
        let sum = left
            .checked_add(right)
            .ok_or_else(|| decimal_overflow("addition"))?;
        Self::from_parts_reducing(sum, target).map_err(|_| decimal_overflow("addition"))
    }

    /// Checked subtraction, aligning both operands to the larger scale.
    pub fn checked_sub(self, other: Self) -> Result<Self> {
        let target = self.scale.max(other.scale);
        let left = self
            .aligned_mantissa(target)
            .ok_or_else(|| decimal_overflow("subtraction"))?;
        let right = other
            .aligned_mantissa(target)
            .ok_or_else(|| decimal_overflow("subtraction"))?;
        let difference = left
            .checked_sub(right)
            .ok_or_else(|| decimal_overflow("subtraction"))?;
        Self::from_parts_reducing(difference, target).map_err(|_| decimal_overflow("subtraction"))
    }

    /// Checked multiplication; the result scale is the sum of both scales.
    pub fn checked_mul(self, other: Self) -> Result<Self> {
        let product = self
            .mantissa
            .checked_mul(other.mantissa)
            .ok_or_else(|| decimal_overflow("multiplication"))?;
        let scale = self.scale.saturating_add(other.scale);
        Self::from_parts_reducing(product, scale).map_err(|_| decimal_overflow("multiplication"))
    }

    /// Decimal division, rounding half away from zero to at most
    /// [`DECIMAL_MAX_SCALE`] fractional digits and stripping trailing zeros.
    pub fn checked_div(self, other: Self) -> Result<Self> {
        if other.mantissa == 0 {
            return Err(Error::type_error("division by zero"));
        }
        if self.mantissa == 0 {
            return Ok(Self {
                mantissa: 0,
                scale: 0,
            });
        }
        let negative = (self.mantissa < 0) ^ (other.mantissa < 0);
        let numerator_magnitude = self.mantissa.unsigned_abs();
        let denominator_magnitude = other.mantissa.unsigned_abs();

        for target_scale in (0..=DECIMAL_MAX_SCALE).rev() {
            let numerator = BigNat::from_u128(numerator_magnitude)
                .mul_pow_small(10, u32::from(other.scale) + u32::from(target_scale));
            let denominator =
                BigNat::from_u128(denominator_magnitude).mul_pow_small(10, u32::from(self.scale));
            let (mut quotient, mut remainder) = numerator.div_mod(&denominator);
            remainder.mul_small(2);
            if remainder.cmp_nat(&denominator) != Ordering::Less {
                quotient.add_small(1);
            }
            let Some(magnitude) = quotient.to_u128() else {
                continue;
            };
            if magnitude > MAX_MANTISSA {
                continue;
            }
            let mantissa = i128::try_from(magnitude).map_err(|_| decimal_overflow("division"))?;
            let mantissa = if negative { -mantissa } else { mantissa };
            return Ok(Self {
                mantissa,
                scale: target_scale,
            }
            .strip_trailing_zeros());
        }
        Err(decimal_overflow("division"))
    }

    /// Checked remainder, aligning both operands to the larger scale.
    pub fn checked_rem(self, other: Self) -> Result<Self> {
        if other.mantissa == 0 {
            return Err(Error::type_error("division by zero"));
        }
        let target = self.scale.max(other.scale);
        let left = self
            .aligned_mantissa(target)
            .ok_or_else(|| decimal_overflow("remainder"))?;
        let right = other
            .aligned_mantissa(target)
            .ok_or_else(|| decimal_overflow("remainder"))?;
        let remainder = left
            .checked_rem(right)
            .ok_or_else(|| decimal_overflow("remainder"))?;
        Self::from_parts_reducing(remainder, target).map_err(|_| decimal_overflow("remainder"))
    }

    /// Checked negation, preserving scale.
    pub fn checked_neg(self) -> Result<Self> {
        let mantissa = self
            .mantissa
            .checked_neg()
            .ok_or_else(|| decimal_overflow("negation"))?;
        Ok(Self {
            mantissa,
            scale: self.scale,
        })
    }

    /// Checked absolute value, preserving scale.
    pub fn checked_abs(self) -> Result<Self> {
        let mantissa = self
            .mantissa
            .checked_abs()
            .ok_or_else(|| decimal_overflow("abs"))?;
        Ok(Self {
            mantissa,
            scale: self.scale,
        })
    }

    /// Rounds to an integer, with halves rounded away from zero.
    pub fn round(self) -> Result<Self> {
        self.to_integral(RoundingMode::Round)
    }

    /// Rounds toward negative infinity.
    pub fn floor(self) -> Result<Self> {
        self.to_integral(RoundingMode::Floor)
    }

    /// Rounds toward positive infinity.
    pub fn ceil(self) -> Result<Self> {
        self.to_integral(RoundingMode::Ceil)
    }

    /// Strips trailing fractional zeros, canonicalising zero to scale 0.
    fn strip_trailing_zeros(mut self) -> Self {
        if self.mantissa == 0 {
            return Self {
                mantissa: 0,
                scale: 0,
            };
        }
        while self.scale > 0 && self.mantissa % 10 == 0 {
            self.mantissa /= 10;
            self.scale -= 1;
        }
        self
    }

    pub(crate) fn canonical_parts(self) -> (i128, u8) {
        let stripped = self.strip_trailing_zeros();
        (stripped.mantissa, stripped.scale)
    }

    fn aligned_mantissa(self, target_scale: u8) -> Option<i128> {
        let factor = i128::try_from(pow10(target_scale - self.scale)).ok()?;
        self.mantissa.checked_mul(factor)
    }

    fn from_parts_reducing(mut mantissa: i128, mut scale: u8) -> Result<Self> {
        if mantissa == 0 {
            if scale > DECIMAL_MAX_SCALE {
                scale = 0;
            }
            return Ok(Self { mantissa: 0, scale });
        }
        while (scale > DECIMAL_MAX_SCALE || mantissa.unsigned_abs() > MAX_MANTISSA)
            && scale > 0
            && mantissa % 10 == 0
        {
            mantissa /= 10;
            scale -= 1;
        }
        Self::new(mantissa, scale)
    }

    fn to_integral(self, mode: RoundingMode) -> Result<Self> {
        if self.scale == 0 {
            return Ok(self);
        }
        let divisor = pow10(self.scale);
        let magnitude = self.mantissa.unsigned_abs();
        let quotient = magnitude / divisor;
        let remainder = magnitude % divisor;
        let adjust = match mode {
            RoundingMode::Round => remainder.saturating_mul(2) >= divisor,
            RoundingMode::Floor => self.mantissa < 0 && remainder != 0,
            RoundingMode::Ceil => self.mantissa > 0 && remainder != 0,
        };
        let rounded = if adjust {
            quotient
                .checked_add(1)
                .ok_or_else(|| decimal_overflow("rounding"))?
        } else {
            quotient
        };
        let magnitude = i128::try_from(rounded).map_err(|_| decimal_overflow("rounding"))?;
        let signed = if self.mantissa < 0 {
            magnitude
                .checked_neg()
                .ok_or_else(|| decimal_overflow("rounding"))?
        } else {
            magnitude
        };
        Self::new(signed, 0).map_err(|_| decimal_overflow("rounding"))
    }

    /// Compares this decimal with a finite or infinite `float64` using exact
    /// rational values. Returns `None` when `value` is `NaN`.
    pub(crate) fn compare_to_f64(self, value: f64) -> Option<Ordering> {
        if value.is_nan() {
            return None;
        }
        if value == 0.0 {
            return Some(self.mantissa.cmp(&0));
        }
        let approximate = self.to_f64();
        if approximate != value {
            // Rounding to `f64` is monotonic, so if the rounded decimal is not
            // equal to `value` it cannot have crossed `value`.
            return Some(approximate.total_cmp(&value));
        }
        let decimal_negative = self.mantissa < 0;
        let float_negative = value.is_sign_negative();
        if decimal_negative != float_negative {
            return Some(if decimal_negative {
                Ordering::Less
            } else {
                Ordering::Greater
            });
        }
        let ordering = self.exact_compare_magnitude_f64(value);
        Some(if decimal_negative {
            ordering.reverse()
        } else {
            ordering
        })
    }

    fn exact_compare_magnitude_f64(self, value: f64) -> Ordering {
        let decimal_magnitude = self.mantissa.unsigned_abs();
        let bits = value.to_bits();
        let exponent_bits = ((bits >> 52) & 0x7ff) as i32;
        let fraction = u128::from(bits & ((1u64 << 52) - 1));
        let (significand, exponent) = if exponent_bits == 0 {
            (fraction, -1074)
        } else {
            (fraction | (1u128 << 52), exponent_bits - 1023 - 52)
        };
        let decimal_denominator = pow10(self.scale);

        let float_factor = if exponent >= 0 {
            u32::try_from(exponent)
                .ok()
                .and_then(|shift| 1u128.checked_shl(shift))
        } else {
            u32::try_from(-exponent)
                .ok()
                .and_then(|shift| 1u128.checked_shl(shift))
        };
        if let Some(factor) = float_factor {
            if exponent >= 0 {
                if let Some(float_numerator) = significand.checked_mul(factor) {
                    if let Some(right) = float_numerator.checked_mul(decimal_denominator) {
                        return decimal_magnitude.cmp(&right);
                    }
                }
            } else {
                let float_denominator = factor;
                if let (Some(left), Some(right)) = (
                    decimal_magnitude.checked_mul(float_denominator),
                    significand.checked_mul(decimal_denominator),
                ) {
                    return left.cmp(&right);
                }
            }
        }

        let decimal_numerator = BigNat::from_u128(decimal_magnitude);
        let decimal_denominator = BigNat::from_u128(1).mul_pow_small(10, u32::from(self.scale));
        let (float_numerator, float_denominator) = if exponent >= 0 {
            (
                BigNat::from_u128(significand).mul_pow_small(2, exponent as u32),
                BigNat::from_u128(1),
            )
        } else {
            (
                BigNat::from_u128(significand),
                BigNat::from_u128(1).mul_pow_small(2, (-exponent) as u32),
            )
        };
        decimal_numerator
            .mul(&float_denominator)
            .cmp_nat(&float_numerator.mul(&decimal_denominator))
    }
}

fn decimal_out_of_range() -> Error {
    Error::type_error(format!(
        "decimal value is out of range (maximum precision {DECIMAL_MAX_PRECISION}, maximum scale {DECIMAL_MAX_SCALE})"
    ))
}

fn decimal_overflow(operation: &str) -> Error {
    Error::type_error(format!(
        "decimal overflow in {operation} (maximum precision {DECIMAL_MAX_PRECISION}, maximum scale {DECIMAL_MAX_SCALE})"
    ))
}

enum RoundingMode {
    Round,
    Floor,
    Ceil,
}

impl std::str::FromStr for Decimal {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self> {
        Self::parse(text)
    }
}

impl PartialEq for Decimal {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Decimal {}

impl Hash for Decimal {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.canonical_parts().hash(state);
    }
}

impl PartialOrd for Decimal {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Decimal {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self.mantissa < 0, other.mantissa < 0) {
            (true, false) => Ordering::Less,
            (false, true) => Ordering::Greater,
            (negative, _) => {
                let ordering = compare_magnitude(*self, *other);
                if negative {
                    ordering.reverse()
                } else {
                    ordering
                }
            }
        }
    }
}

fn compare_magnitude(left: Decimal, right: Decimal) -> Ordering {
    let (left_integer, left_fraction) = split_magnitude(left);
    let (right_integer, right_fraction) = split_magnitude(right);
    match left_integer.cmp(&right_integer) {
        Ordering::Equal => {
            let target = left.scale.max(right.scale);
            let left_fraction = left_fraction * pow10(target - left.scale);
            let right_fraction = right_fraction * pow10(target - right.scale);
            left_fraction.cmp(&right_fraction)
        }
        ordering => ordering,
    }
}

fn split_magnitude(decimal: Decimal) -> (u128, u128) {
    let magnitude = decimal.mantissa.unsigned_abs();
    let divisor = pow10(decimal.scale);
    (magnitude / divisor, magnitude % divisor)
}

impl fmt::Display for Decimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.scale == 0 {
            return write!(f, "{}", self.mantissa);
        }
        let magnitude = self.mantissa.unsigned_abs();
        let divisor = pow10(self.scale);
        let integer = magnitude / divisor;
        let fraction = magnitude % divisor;
        let sign = if self.mantissa < 0 { "-" } else { "" };
        write!(
            f,
            "{sign}{integer}.{fraction:0width$}",
            width = usize::from(self.scale)
        )
    }
}

/// Minimal unsigned big integer used internally for exact division and
/// exact decimal/float comparison.
#[derive(Debug, Clone, PartialEq, Eq)]
struct BigNat {
    limbs: Vec<u32>,
}

const BIG_BASE: u64 = 1_000_000_000;

impl BigNat {
    fn zero() -> Self {
        Self { limbs: Vec::new() }
    }

    fn from_u128(mut value: u128) -> Self {
        let mut limbs = Vec::new();
        while value > 0 {
            limbs.push((value % u128::from(BIG_BASE)) as u32);
            value /= u128::from(BIG_BASE);
        }
        Self { limbs }
    }

    fn from_decimal_digits(digits: &[u8]) -> Self {
        let mut value = Self::zero();
        for &digit in digits {
            value.mul_small(10);
            value.add_small(u32::from(digit));
        }
        value
    }

    fn is_zero(&self) -> bool {
        self.limbs.is_empty()
    }

    fn trim(&mut self) {
        while matches!(self.limbs.last(), Some(0)) {
            self.limbs.pop();
        }
    }

    fn mul_small(&mut self, factor: u32) {
        let mut carry = 0u64;
        let factor = u64::from(factor);
        for limb in &mut self.limbs {
            let product = u64::from(*limb) * factor + carry;
            *limb = (product % BIG_BASE) as u32;
            carry = product / BIG_BASE;
        }
        while carry > 0 {
            self.limbs.push((carry % BIG_BASE) as u32);
            carry /= BIG_BASE;
        }
        self.trim();
    }

    fn add_small(&mut self, value: u32) {
        let mut carry = u64::from(value);
        for limb in &mut self.limbs {
            if carry == 0 {
                break;
            }
            let sum = u64::from(*limb) + carry;
            *limb = (sum % BIG_BASE) as u32;
            carry = sum / BIG_BASE;
        }
        while carry > 0 {
            self.limbs.push((carry % BIG_BASE) as u32);
            carry /= BIG_BASE;
        }
        self.trim();
    }

    fn mul_pow_small(mut self, base: u32, exponent: u32) -> Self {
        for _ in 0..exponent {
            self.mul_small(base);
        }
        self
    }

    fn mul(&self, other: &Self) -> Self {
        if self.is_zero() || other.is_zero() {
            return Self::zero();
        }
        let mut wide = vec![0u128; self.limbs.len() + other.limbs.len()];
        for (left_index, &left) in self.limbs.iter().enumerate() {
            for (right_index, &right) in other.limbs.iter().enumerate() {
                wide[left_index + right_index] += u128::from(left) * u128::from(right);
            }
        }
        let mut limbs = Vec::with_capacity(wide.len() + 1);
        let mut carry = 0u128;
        for slot in wide {
            let current = slot + carry;
            limbs.push((current % u128::from(BIG_BASE)) as u32);
            carry = current / u128::from(BIG_BASE);
        }
        while carry > 0 {
            limbs.push((carry % u128::from(BIG_BASE)) as u32);
            carry /= u128::from(BIG_BASE);
        }
        let mut result = Self { limbs };
        result.trim();
        result
    }

    fn to_u128(&self) -> Option<u128> {
        let mut value = 0u128;
        for &limb in self.limbs.iter().rev() {
            value = value
                .checked_mul(u128::from(BIG_BASE))?
                .checked_add(u128::from(limb))?;
        }
        Some(value)
    }

    fn cmp_nat(&self, other: &Self) -> Ordering {
        match self.limbs.len().cmp(&other.limbs.len()) {
            Ordering::Equal => self.limbs.iter().rev().cmp(other.limbs.iter().rev()),
            ordering => ordering,
        }
    }

    fn to_decimal_digits(&self) -> Vec<u8> {
        if self.is_zero() {
            return Vec::new();
        }
        let mut text = String::new();
        for (index, &limb) in self.limbs.iter().rev().enumerate() {
            if index == 0 {
                text.push_str(&limb.to_string());
            } else {
                text.push_str(&format!("{limb:09}"));
            }
        }
        text.bytes().map(|byte| byte - b'0').collect()
    }

    fn div_mod(&self, divisor: &Self) -> (Self, Self) {
        let dividend = self.to_decimal_digits();
        let divisor_digits = divisor.to_decimal_digits();
        if divisor_digits.is_empty() {
            return (Self::zero(), Self::zero());
        }
        let mut quotient = Vec::with_capacity(dividend.len());
        let mut remainder: Vec<u8> = Vec::new();
        for &digit in &dividend {
            if !(remainder.is_empty() && digit == 0) {
                remainder.push(digit);
            }
            let mut quotient_digit = 0u8;
            for candidate in (0..=9).rev() {
                let product = mul_digits_small(&divisor_digits, candidate);
                if compare_digits(&product, &remainder) != Ordering::Greater {
                    sub_digits(&mut remainder, &product);
                    quotient_digit = candidate;
                    break;
                }
            }
            quotient.push(quotient_digit);
        }
        trim_digits(&mut quotient);
        (
            Self::from_decimal_digits(&quotient),
            Self::from_decimal_digits(&remainder),
        )
    }
}

fn trim_digits(digits: &mut Vec<u8>) {
    let first = digits
        .iter()
        .position(|digit| *digit != 0)
        .unwrap_or(digits.len());
    digits.drain(..first);
}

fn compare_digits(left: &[u8], right: &[u8]) -> Ordering {
    match left.len().cmp(&right.len()) {
        Ordering::Equal => left.cmp(right),
        ordering => ordering,
    }
}

fn mul_digits_small(digits: &[u8], factor: u8) -> Vec<u8> {
    if factor == 0 || digits.is_empty() {
        return Vec::new();
    }
    let mut result = vec![0u8; digits.len() + 1];
    let mut carry = 0u8;
    for index in (0..digits.len()).rev() {
        let product = digits[index] * factor + carry;
        result[index + 1] = product % 10;
        carry = product / 10;
    }
    result[0] = carry;
    trim_digits(&mut result);
    result
}

fn sub_digits(left: &mut Vec<u8>, right: &[u8]) {
    let left_len = left.len();
    let right_len = right.len();
    let mut borrow = 0i16;
    for offset in 0..left_len {
        let left_digit = i16::from(left[left_len - 1 - offset]);
        let right_digit = if offset < right_len {
            i16::from(right[right_len - 1 - offset])
        } else {
            0
        };
        let mut difference = left_digit - right_digit - borrow;
        if difference < 0 {
            difference += 10;
            borrow = 1;
        } else {
            borrow = 0;
        }
        left[left_len - 1 - offset] = difference as u8;
    }
    trim_digits(left);
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn dec(text: &str) -> Decimal {
        Decimal::parse(text).unwrap()
    }

    #[test]
    fn parses_and_displays_decimal_text() {
        assert_eq!(dec("123.4500").to_string(), "123.4500");
        assert_eq!(dec("-0.001").to_string(), "-0.001");
        assert_eq!(dec(".5").to_string(), "0.5");
        assert_eq!(dec("1.5e3").to_string(), "1500");
        assert_eq!(dec("1.2300e2").to_string(), "123.00");
        assert_eq!(dec("  +42.0  ").to_string(), "42.0");
        assert_eq!(dec("0.000").to_string(), "0.000");
        assert_eq!(dec("-0.0").to_string(), "0.0");
        assert!(Decimal::parse("").is_err());
        assert!(Decimal::parse(".").is_err());
        assert!(Decimal::parse("1e").is_err());
        assert!(Decimal::parse("1.2.3").is_err());
        assert!(Decimal::parse("abc").is_err());
    }

    #[test]
    fn enforces_precision_and_scale_bounds() {
        let max = "9".repeat(DECIMAL_MAX_PRECISION as usize);
        let parsed = Decimal::parse(&max).unwrap();
        assert_eq!(parsed.to_string(), max);
        assert_eq!(parsed.mantissa(), i128::try_from(MAX_MANTISSA).unwrap());

        let too_large = format!("{max}0");
        let error = Decimal::parse(&too_large).unwrap_err();
        assert!(error.to_string().contains("out of range"), "{error}");

        let max_scale = format!("0.{}1", "0".repeat(usize::from(DECIMAL_MAX_SCALE) - 1));
        let parsed = Decimal::parse(&max_scale).unwrap();
        assert_eq!(parsed.scale(), DECIMAL_MAX_SCALE);
        assert_eq!(parsed.to_string(), max_scale);

        let too_many_scale = format!("0.{}1", "0".repeat(usize::from(DECIMAL_MAX_SCALE)));
        let error = Decimal::parse(&too_many_scale).unwrap_err();
        assert!(error.to_string().contains("out of range"), "{error}");

        // Trailing fractional zeros can be dropped to fit the scale bound.
        let reducible = format!("0.{}", "0".repeat(usize::from(DECIMAL_MAX_SCALE) + 1));
        assert_eq!(Decimal::parse(&reducible).unwrap().to_string(), "0");

        let many_nines = format!("{max}.00");
        assert_eq!(Decimal::parse(&many_nines).unwrap().to_string(), max);

        assert!(Decimal::new(1, DECIMAL_MAX_SCALE + 1).is_err());
        assert!(Decimal::new(i128::try_from(MAX_MANTISSA).unwrap() + 1, 0).is_err());
    }

    #[test]
    fn converts_between_numbers_and_text() {
        assert_eq!(Decimal::from_i64(-42).to_string(), "-42");
        assert_eq!(Decimal::from_f64(1.25).unwrap().to_string(), "1.25");
        assert_eq!(Decimal::from_f64(-0.5).unwrap().to_string(), "-0.5");
        assert!(Decimal::from_f64(f64::NAN).is_err());
        assert!(Decimal::from_f64(f64::INFINITY).is_err());
        assert!(Decimal::from_f64(1e-20).is_err());
        assert!(Decimal::from_f64(f64::MAX).is_err());
        assert_eq!(dec("1.5").to_f64(), 1.5);
        assert_eq!(dec("1.9").to_i64().unwrap(), 1);
        assert_eq!(dec("-1.9").to_i64().unwrap(), -1);
        assert_eq!(dec("9223372036854775807.9").to_i64().unwrap(), i64::MAX);
        assert_eq!(dec("-9223372036854775808.9").to_i64().unwrap(), i64::MIN);
        assert!(dec("9223372036854775808").to_i64().is_err());
        assert!(dec("-9223372036854775809").to_i64().is_err());
    }

    #[test]
    fn arithmetic_preserves_scale_and_checks_overflow() {
        assert_eq!(
            dec("1.50").checked_add(dec("2.5")).unwrap().to_string(),
            "4.00"
        );
        assert_eq!(
            dec("1.00").checked_sub(dec("1.00")).unwrap().to_string(),
            "0.00"
        );
        assert_eq!(
            dec("1.20").checked_mul(dec("3.0")).unwrap().to_string(),
            "3.600"
        );
        assert_eq!(
            dec("0.10").checked_mul(dec("0.20")).unwrap().to_string(),
            "0.0200"
        );
        assert_eq!(dec("5.5").checked_rem(dec("2")).unwrap().to_string(), "1.5");
        assert_eq!(
            dec("-5.5").checked_rem(dec("2")).unwrap().to_string(),
            "-1.5"
        );
        assert!(dec("1").checked_rem(dec("0")).is_err());

        let max = dec(&"9".repeat(DECIMAL_MAX_PRECISION as usize));
        let error = max.checked_add(dec("1")).unwrap_err();
        assert!(error.to_string().contains("overflow"), "{error}");
        let error = max.checked_mul(dec("10")).unwrap_err();
        assert!(error.to_string().contains("overflow"), "{error}");

        // A result whose scale exceeds the maximum is rejected unless
        // trailing zeros reduce it back into range.
        let tiny = dec("0.0000000001");
        let error = tiny.checked_mul(tiny).unwrap_err();
        assert!(error.to_string().contains("overflow"), "{error}");
        let one_scaled = dec("1.0000000000");
        let product = one_scaled.checked_mul(one_scaled).unwrap();
        assert_eq!(product, dec("1"));
        assert_eq!(product.scale(), DECIMAL_MAX_SCALE);
    }

    #[test]
    fn division_rounds_half_away_from_zero_and_strips_zeros() {
        assert_eq!(dec("1").checked_div(dec("4")).unwrap().to_string(), "0.25");
        assert_eq!(dec("10").checked_div(dec("2")).unwrap().to_string(), "5");
        assert_eq!(dec("-1").checked_div(dec("2")).unwrap().to_string(), "-0.5");
        assert_eq!(dec("1").checked_div(dec("8")).unwrap().to_string(), "0.125");
        assert_eq!(
            dec("1").checked_div(dec("3")).unwrap().to_string(),
            "0.333333333333333333"
        );
        assert_eq!(
            dec("2").checked_div(dec("3")).unwrap().to_string(),
            "0.666666666666666667"
        );
        assert_eq!(
            dec("-2").checked_div(dec("3")).unwrap().to_string(),
            "-0.666666666666666667"
        );
        assert_eq!(dec("1").checked_div(dec("2.5")).unwrap().to_string(), "0.4");
        let error = dec("1").checked_div(dec("0")).unwrap_err();
        assert!(error.to_string().contains("division by zero"), "{error}");
    }

    #[test]
    fn round_floor_ceil_and_abs_are_exact() {
        assert_eq!(dec("1.5").round().unwrap().to_string(), "2");
        assert_eq!(dec("-1.5").round().unwrap().to_string(), "-2");
        assert_eq!(dec("1.4").round().unwrap().to_string(), "1");
        assert_eq!(dec("-1.4").round().unwrap().to_string(), "-1");
        assert_eq!(dec("1.9").floor().unwrap().to_string(), "1");
        assert_eq!(dec("-1.1").floor().unwrap().to_string(), "-2");
        assert_eq!(dec("1.1").ceil().unwrap().to_string(), "2");
        assert_eq!(dec("-1.1").ceil().unwrap().to_string(), "-1");
        assert_eq!(dec("-1.50").checked_abs().unwrap().to_string(), "1.50");
        assert_eq!(dec("1.50").checked_neg().unwrap().to_string(), "-1.50");
    }

    #[test]
    fn comparison_is_numeric_across_scales() {
        assert_eq!(dec("1.50"), dec("1.5"));
        assert_eq!(dec("1.50").cmp(&dec("1.5")), Ordering::Equal);
        assert!(dec("-1.5") < dec("-1.25"));
        assert!(dec("1.5") < dec("2"));
        assert!(dec("1.999") < dec("2"));
        assert!(dec("0.0001") > dec("0"));
        assert!(dec("-0.0001") < dec("0"));
        assert_eq!(dec("9007199254740993"), dec("9007199254740993.0"));
        assert!(dec("9007199254740993") > dec("9007199254740992"));
    }

    #[test]
    fn compares_exactly_against_float64() {
        assert_eq!(dec("0.5").compare_to_f64(0.5), Some(Ordering::Equal));
        assert_eq!(dec("-0.5").compare_to_f64(-0.5), Some(Ordering::Equal));
        // 0.1 is not exactly representable as a binary float, so the float is
        // slightly larger than the decimal value.
        assert_eq!(dec("0.1").compare_to_f64(0.1), Some(Ordering::Less));
        assert_eq!(dec("-0.1").compare_to_f64(-0.1), Some(Ordering::Greater));
        assert_eq!(
            dec("9007199254740993").compare_to_f64(9007199254740992.0),
            Some(Ordering::Greater)
        );
        assert_eq!(
            dec("9007199254740992").compare_to_f64(9007199254740992.0),
            Some(Ordering::Equal)
        );
        assert_eq!(dec("1").compare_to_f64(f64::INFINITY), Some(Ordering::Less));
        assert_eq!(
            dec("-1").compare_to_f64(f64::NEG_INFINITY),
            Some(Ordering::Greater)
        );
        assert_eq!(dec("1").compare_to_f64(f64::NAN), None);
        assert_eq!(dec("0.0").compare_to_f64(-0.0), Some(Ordering::Equal));
    }
}
