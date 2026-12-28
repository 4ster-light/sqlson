//! Zero-dependency proleptic Gregorian `DATE` and naive/UTC `TIMESTAMP` types.
//!
//! Calendar conversions use Howard Hinnant's exact civil-date algorithms with
//! `i64` intermediate arithmetic over the valid range `0001-01-01` through
//! `9999-12-31`.

use std::fmt;

use crate::error::{Error, Result};

/// Microseconds in one second.
pub const MICROS_PER_SECOND: i64 = 1_000_000;
/// Microseconds in one minute.
pub const MICROS_PER_MINUTE: i64 = 60 * MICROS_PER_SECOND;
/// Microseconds in one hour.
pub const MICROS_PER_HOUR: i64 = 60 * MICROS_PER_MINUTE;
/// Microseconds in one day (`86_400 * 1_000_000`).
pub const MICROS_PER_DAY: i64 = 86_400 * MICROS_PER_SECOND;

/// Smallest supported date: `0001-01-01`.
pub const MIN_DAYS: i32 = -719_162;
/// Largest supported date: `9999-12-31`.
pub const MAX_DAYS: i32 = 2_932_896;

/// Smallest supported timestamp: `0001-01-01 00:00:00`.
pub const MIN_MICROS: i64 = (MIN_DAYS as i64) * MICROS_PER_DAY;
/// Largest supported timestamp: `9999-12-31 23:59:59.999999`.
pub const MAX_MICROS: i64 = ((MAX_DAYS as i64) + 1) * MICROS_PER_DAY - 1;

const MIN_YEAR: i32 = 1;
const MAX_YEAR: i32 = 9999;

/// True when `year` is a leap year in the proleptic Gregorian calendar.
#[must_use]
pub const fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

/// Number of days in `(year, month)` for `month` in `1..=12`.
#[must_use]
pub const fn days_in_month(year: i32, month: u8) -> u8 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Converts a proleptic Gregorian date to days since `1970-01-01`.
fn days_from_civil(year: i32, month: u8, day: u8) -> i32 {
    let y = i64::from(year) - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y - era * 400; // [0, 399]
    let m = i64::from(month);
    let d = i64::from(day);
    let mp = if m > 2 { m - 3 } else { m + 9 };
    let doy = (153 * mp + 2) / 5 + d - 1; // [0, 365]
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy; // [0, 146096]
    (era * 146_097 + doe - 719_468) as i32
}

/// Converts days since `1970-01-01` to `(year, month, day)` in the proleptic
/// Gregorian calendar.
fn civil_from_days(days: i32) -> (i32, u8, u8) {
    let z = i64::from(days) + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365; // [0, 399]
    let mut y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    if m <= 2 {
        y += 1;
    }
    (y as i32, m as u8, d as u8)
}

/// A calendar date stored as days since the Unix epoch (`1970-01-01`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Date(i32);

impl Date {
    /// Constructs a date from days since `1970-01-01`, checking the supported
    /// `0001-01-01..=9999-12-31` range.
    pub fn from_days(days: i32) -> Result<Self> {
        if !(MIN_DAYS..=MAX_DAYS).contains(&days) {
            return Err(Error::type_error(format!(
                "date value is out of range ({MIN_DAYS}..={MAX_DAYS} days since 1970-01-01)"
            )));
        }
        Ok(Self(days))
    }

    /// Constructs a date from proleptic Gregorian `(year, month, day)`.
    pub fn from_ymd(year: i32, month: u8, day: u8) -> Result<Self> {
        if !(MIN_YEAR..=MAX_YEAR).contains(&year) {
            return Err(Error::type_error(format!(
                "date year {year} is out of range ({MIN_YEAR}..={MAX_YEAR})"
            )));
        }
        if !(1..=12).contains(&month) {
            return Err(Error::type_error(format!(
                "date month {month} is out of range (1..=12)"
            )));
        }
        let max_day = days_in_month(year, month);
        if day < 1 || day > max_day {
            return Err(Error::type_error(format!(
                "date {year:04}-{month:02}-{day:02} is invalid"
            )));
        }
        Ok(Self(days_from_civil(year, month, day)))
    }

    /// Days since `1970-01-01`.
    #[must_use]
    pub const fn days(self) -> i32 {
        self.0
    }

    /// Decomposes this date into `(year, month, day)`.
    #[must_use]
    pub fn ymd(self) -> (i32, u8, u8) {
        civil_from_days(self.0)
    }

    /// Year component (`1..=9999`).
    #[must_use]
    pub fn year(self) -> i32 {
        self.ymd().0
    }

    /// Month component (`1..=12`).
    #[must_use]
    pub fn month(self) -> u8 {
        self.ymd().1
    }

    /// Day-of-month component (`1..=31`).
    #[must_use]
    pub fn day(self) -> u8 {
        self.ymd().2
    }

    /// Quarter of the year (`1..=4`).
    #[must_use]
    pub fn quarter(self) -> u8 {
        (self.month() - 1) / 3 + 1
    }

    /// Day of the week (`0` = Sunday, ..., `6` = Saturday).
    #[must_use]
    pub fn day_of_week(self) -> u8 {
        (i64::from(self.0) + 4).rem_euclid(7) as u8
    }

    /// Day of the year (`1..=366`).
    #[must_use]
    pub fn day_of_year(self) -> u16 {
        let (year, _, _) = self.ymd();
        let jan1 = days_from_civil(year, 1, 1);
        (self.0 - jan1 + 1) as u16
    }

    /// Midnight UTC timestamp on this date.
    #[must_use]
    pub const fn to_timestamp(self) -> Timestamp {
        Timestamp((self.0 as i64) * MICROS_PER_DAY)
    }

    /// Adds `delta` days, checking range overflow.
    pub fn checked_add_days(self, delta: i64) -> Result<Self> {
        let total = i64::from(self.0)
            .checked_add(delta)
            .ok_or_else(|| Error::type_error("date arithmetic overflow"))?;
        let days =
            i32::try_from(total).map_err(|_| Error::type_error("date arithmetic out of range"))?;
        Self::from_days(days)
    }

    /// Subtracts `delta` days, checking range overflow.
    pub fn checked_sub_days(self, delta: i64) -> Result<Self> {
        let total = i64::from(self.0)
            .checked_sub(delta)
            .ok_or_else(|| Error::type_error("date arithmetic overflow"))?;
        let days =
            i32::try_from(total).map_err(|_| Error::type_error("date arithmetic out of range"))?;
        Self::from_days(days)
    }

    /// Signed day difference `self - other`.
    #[must_use]
    pub const fn diff_days(self, other: Self) -> i64 {
        (self.0 as i64) - (other.0 as i64)
    }

    /// Parses a strict ISO-8601 date (`YYYY-MM-DD`).
    pub fn parse(text: &str) -> Result<Self> {
        let bytes = text.as_bytes();
        if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
            return Err(Error::type_error(format!(
                "'{text}' is not a valid date (expected YYYY-MM-DD)"
            )));
        }
        let year = parse_ascii_digits(&bytes[0..4], text)? as i32;
        let month = parse_ascii_digits(&bytes[5..7], text)? as u8;
        let day = parse_ascii_digits(&bytes[8..10], text)? as u8;
        Self::from_ymd(year, month, day)
    }

    /// Truncates this date to the start of `unit` (`year`, `quarter`, `month`,
    /// `week`, or `day`). Weeks start on Monday.
    pub fn trunc(self, unit: &str) -> Result<Self> {
        match unit.to_ascii_lowercase().as_str() {
            "year" => Self::from_ymd(self.year(), 1, 1),
            "quarter" => {
                let start_month = (self.quarter() - 1) * 3 + 1;
                Self::from_ymd(self.year(), start_month, 1)
            }
            "month" => Self::from_ymd(self.year(), self.month(), 1),
            "week" => {
                // 1970-01-01 (day 0) was Thursday; Monday is day -3 / +4.
                let offset = (i64::from(self.0) + 3).rem_euclid(7);
                self.checked_sub_days(offset)
            }
            "day" => Ok(self),
            other => Err(Error::type_error(format!(
                "unsupported date_trunc unit '{other}'; use year, quarter, month, week, day, hour, minute or second"
            ))),
        }
    }

    /// Extracts a numeric field from this date.
    pub fn extract(self, field: &str) -> Result<i64> {
        match field.to_ascii_lowercase().as_str() {
            "year" => Ok(i64::from(self.year())),
            "quarter" => Ok(i64::from(self.quarter())),
            "month" => Ok(i64::from(self.month())),
            "day" => Ok(i64::from(self.day())),
            "dow" => Ok(i64::from(self.day_of_week())),
            "doy" => Ok(i64::from(self.day_of_year())),
            "hour" | "minute" | "second" => Ok(0),
            "epoch" => Ok(i64::from(self.0) * 86_400),
            other => Err(Error::type_error(format!(
                "unsupported extract field '{other}'; use year, quarter, month, day, dow, doy, hour, minute, second or epoch"
            ))),
        }
    }
}

impl fmt::Display for Date {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (year, month, day) = self.ymd();
        write!(f, "{year:04}-{month:02}-{day:02}")
    }
}

/// A naive/UTC timestamp stored as microseconds since `1970-01-01 00:00:00`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp(i64);

impl Timestamp {
    /// Constructs a timestamp from microseconds since the Unix epoch.
    pub fn from_micros(micros: i64) -> Result<Self> {
        if !(MIN_MICROS..=MAX_MICROS).contains(&micros) {
            return Err(Error::type_error(
                "timestamp value is out of range (0001-01-01..=9999-12-31)".to_string(),
            ));
        }
        Ok(Self(micros))
    }

    /// Constructs a timestamp from calendar and clock components.
    pub fn from_ymdhms_micros(
        year: i32,
        month: u8,
        day: u8,
        hour: u8,
        minute: u8,
        second: u8,
        micro: u32,
    ) -> Result<Self> {
        let date = Date::from_ymd(year, month, day)?;
        if hour >= 24 || minute >= 60 || second >= 60 || micro >= 1_000_000 {
            return Err(Error::type_error(format!(
                "invalid time component {hour:02}:{minute:02}:{second:02}.{micro:06}"
            )));
        }
        let time_micros = i64::from(hour) * MICROS_PER_HOUR
            + i64::from(minute) * MICROS_PER_MINUTE
            + i64::from(second) * MICROS_PER_SECOND
            + i64::from(micro);
        Self::from_micros(i64::from(date.days()) * MICROS_PER_DAY + time_micros)
    }

    /// Microseconds since `1970-01-01 00:00:00`.
    #[must_use]
    pub const fn micros(self) -> i64 {
        self.0
    }

    /// Calendar date portion, flooring properly for pre-1970 timestamps.
    #[must_use]
    pub const fn date(self) -> Date {
        Date(self.0.div_euclid(MICROS_PER_DAY) as i32)
    }

    /// Clock portion `(hour, minute, second, microsecond)`.
    #[must_use]
    pub const fn hms_micros(self) -> (u8, u8, u8, u32) {
        let tod = self.0.rem_euclid(MICROS_PER_DAY);
        let hour = (tod / MICROS_PER_HOUR) as u8;
        let rem = tod % MICROS_PER_HOUR;
        let minute = (rem / MICROS_PER_MINUTE) as u8;
        let rem = rem % MICROS_PER_MINUTE;
        let second = (rem / MICROS_PER_SECOND) as u8;
        let micro = (rem % MICROS_PER_SECOND) as u32;
        (hour, minute, second, micro)
    }

    /// Parses a strict ISO-8601 timestamp requiring a time component:
    /// `YYYY-MM-DD[T ]HH:MM:SS[.f{1..9}][Z]`.
    pub fn parse_strict(text: &str) -> Result<Self> {
        let bytes = text.as_bytes();
        if bytes.len() < 19 {
            return Err(Error::type_error(format!(
                "'{text}' is not a valid timestamp (expected YYYY-MM-DD HH:MM:SS[.ffffff][Z])"
            )));
        }
        let date_str = std::str::from_utf8(&bytes[0..10])
            .map_err(|_| Error::type_error(format!("'{text}' is not a valid timestamp")))?;
        let date = Date::parse(date_str)?;
        if !matches!(bytes[10], b' ' | b'T' | b't') {
            return Err(Error::type_error(format!(
                "'{text}' is not a valid timestamp (expected ' ' or 'T' separator)"
            )));
        }
        if bytes[13] != b':' || bytes[16] != b':' {
            return Err(Error::type_error(format!(
                "'{text}' is not a valid timestamp (expected HH:MM:SS)"
            )));
        }
        let hour = parse_ascii_digits(&bytes[11..13], text)? as u8;
        let minute = parse_ascii_digits(&bytes[14..16], text)? as u8;
        let second = parse_ascii_digits(&bytes[17..19], text)? as u8;

        let mut rest = &bytes[19..];
        let mut micro = 0u32;
        if let Some(after_dot) = rest.strip_prefix(b".") {
            let digits_len = after_dot
                .iter()
                .take_while(|byte| byte.is_ascii_digit())
                .count();
            if digits_len == 0 || digits_len > 9 {
                return Err(Error::type_error(format!(
                    "'{text}' has invalid fractional seconds (expected 1 to 9 digits)"
                )));
            }
            let frac_bytes = &after_dot[..digits_len];
            let mut scaled = 0u32;
            let mut scale = 100_000u32;
            for &byte in frac_bytes.iter().take(6) {
                scaled += u32::from(byte - b'0') * scale;
                scale /= 10;
            }
            micro = scaled;
            rest = &after_dot[digits_len..];
        }

        match rest {
            b"" | b"Z" | b"z" => {}
            other if matches!(other.first(), Some(b'+' | b'-')) => {
                return Err(Error::type_error(
                    "timezone offsets are not supported; use UTC (Z) or naive timestamps",
                ));
            }
            _ => {
                return Err(Error::type_error(format!(
                    "'{text}' is not a valid timestamp"
                )));
            }
        }

        let (year, month, day) = date.ymd();
        Self::from_ymdhms_micros(year, month, day, hour, minute, second, micro)
    }

    /// Parses either a full ISO-8601 timestamp or a bare `YYYY-MM-DD` date
    /// (interpreted as midnight `00:00:00`).
    pub fn parse(text: &str) -> Result<Self> {
        if text.len() == 10 {
            return Date::parse(text).map(Date::to_timestamp);
        }
        Self::parse_strict(text)
    }

    /// Truncates this timestamp to the start of `unit` (`year`, `quarter`,
    /// `month`, `week`, `day`, `hour`, `minute`, or `second`).
    pub fn trunc(self, unit: &str) -> Result<Self> {
        match unit.to_ascii_lowercase().as_str() {
            "year" | "quarter" | "month" | "week" | "day" => {
                Ok(self.date().trunc(unit)?.to_timestamp())
            }
            "hour" => Ok(Self(self.0 - self.0.rem_euclid(MICROS_PER_HOUR))),
            "minute" => Ok(Self(self.0 - self.0.rem_euclid(MICROS_PER_MINUTE))),
            "second" => Ok(Self(self.0 - self.0.rem_euclid(MICROS_PER_SECOND))),
            other => Err(Error::type_error(format!(
                "unsupported date_trunc unit '{other}'; use year, quarter, month, week, day, hour, minute or second"
            ))),
        }
    }

    /// Extracts a numeric field from this timestamp.
    pub fn extract(self, field: &str) -> Result<i64> {
        match field.to_ascii_lowercase().as_str() {
            "year" | "quarter" | "month" | "day" | "dow" | "doy" => self.date().extract(field),
            "hour" => Ok(i64::from(self.hms_micros().0)),
            "minute" => Ok(i64::from(self.hms_micros().1)),
            "second" => Ok(i64::from(self.hms_micros().2)),
            "epoch" => Ok(self.0.div_euclid(MICROS_PER_SECOND)),
            other => Err(Error::type_error(format!(
                "unsupported extract field '{other}'; use year, quarter, month, day, dow, doy, hour, minute, second or epoch"
            ))),
        }
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (year, month, day) = self.date().ymd();
        let (hour, minute, second, micro) = self.hms_micros();
        if micro == 0 {
            write!(
                f,
                "{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}"
            )
        } else {
            let mut frac = format!("{micro:06}");
            while frac.ends_with('0') {
                frac.pop();
            }
            write!(
                f,
                "{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}.{frac}"
            )
        }
    }
}

fn parse_ascii_digits(bytes: &[u8], full: &str) -> Result<u32> {
    let mut value = 0u32;
    for &byte in bytes {
        if !byte.is_ascii_digit() {
            return Err(Error::type_error(format!(
                "'{full}' is not a valid date/timestamp"
            )));
        }
        value = value * 10 + u32::from(byte - b'0');
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn epoch_leap_years_and_bounds_round_trip() {
        let epoch = Date::from_ymd(1970, 1, 1).unwrap();
        assert_eq!(epoch.days(), 0);
        assert_eq!(epoch.to_string(), "1970-01-01");
        assert_eq!(epoch.day_of_week(), 4); // Thursday

        let pre = Date::parse("1969-12-31").unwrap();
        assert_eq!(pre.days(), -1);
        assert_eq!(pre.to_string(), "1969-12-31");

        let min = Date::parse("0001-01-01").unwrap();
        assert_eq!(min.days(), MIN_DAYS);
        assert_eq!(min.to_string(), "0001-01-01");

        let max = Date::parse("9999-12-31").unwrap();
        assert_eq!(max.days(), MAX_DAYS);
        assert_eq!(max.to_string(), "9999-12-31");

        assert!(Date::parse("2000-02-29").is_ok());
        assert!(Date::parse("2024-02-29").is_ok());
        assert!(Date::parse("1900-02-29").is_err());
        assert!(Date::parse("2023-02-29").is_err());
    }

    #[test]
    fn pre_epoch_timestamps_use_euclidean_division() {
        let ts = Timestamp::parse_strict("1969-12-31T23:59:59.999999Z").unwrap();
        assert_eq!(ts.micros(), -1);
        assert_eq!(ts.date(), Date::parse("1969-12-31").unwrap());
        assert_eq!(ts.hms_micros(), (23, 59, 59, 999_999));
        assert_eq!(ts.to_string(), "1969-12-31 23:59:59.999999");

        let trunc_day = ts.trunc("day").unwrap();
        assert_eq!(trunc_day.to_string(), "1969-12-31 00:00:00");
        assert_eq!(ts.extract("epoch").unwrap(), -1);
    }

    #[test]
    fn trunc_extract_and_offsets() {
        let d = Date::parse("2024-05-15").unwrap(); // Wednesday
        assert_eq!(d.trunc("year").unwrap().to_string(), "2024-01-01");
        assert_eq!(d.trunc("quarter").unwrap().to_string(), "2024-04-01");
        assert_eq!(d.trunc("month").unwrap().to_string(), "2024-05-01");
        assert_eq!(d.trunc("week").unwrap().to_string(), "2024-05-13"); // Monday
        assert_eq!(d.extract("quarter").unwrap(), 2);
        assert_eq!(d.extract("doy").unwrap(), 136); // 2024 is leap year
        assert_eq!(d.checked_add_days(20).unwrap().to_string(), "2024-06-04");

        let ts = Timestamp::parse_strict("2024-05-15 14:35:42.500000").unwrap();
        assert_eq!(ts.to_string(), "2024-05-15 14:35:42.5");
        assert_eq!(ts.trunc("hour").unwrap().to_string(), "2024-05-15 14:00:00");
        assert_eq!(
            ts.trunc("minute").unwrap().to_string(),
            "2024-05-15 14:35:00"
        );
        assert_eq!(
            ts.trunc("second").unwrap().to_string(),
            "2024-05-15 14:35:42"
        );
        assert_eq!(ts.extract("hour").unwrap(), 14);
        assert_eq!(ts.extract("minute").unwrap(), 35);
        assert_eq!(ts.extract("second").unwrap(), 42);

        let err = Timestamp::parse_strict("2024-05-15T14:35:42+02:00").unwrap_err();
        assert!(err.to_string().contains("timezone offsets"), "{err}");

        // Nanoseconds truncate to microseconds.
        let nanos = Timestamp::parse_strict("2024-05-15T14:35:42.123456789Z").unwrap();
        assert_eq!(nanos.to_string(), "2024-05-15 14:35:42.123456");
    }
}
