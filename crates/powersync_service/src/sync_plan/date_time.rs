use std::fmt::{self, Display, Write};

use time::{
    Date, PrimitiveDateTime, Time, UtcDateTime, UtcOffset, format_description::BorrowedFormatItem,
    macros::format_description, parsing::Parsed,
};

use crate::sync_plan::{
    EvaluationError, Frame,
    SqliteValue::{Blob, Float, Integer, Null, Text},
    processor_group::Slot,
};

/// Formats an UTC date value like JavaScript (https://tc39.es/ecma262/multipage/numbers-and-dates.html#sec-date-time-string-format).
pub struct FormatDate {
    pub time: UtcDateTime,
    pub separator: char,
    pub include_millis: bool,
    pub utc_suffix: bool,
    pub expanded_negative_years: bool,
}

impl Display for FormatDate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let time = self.time;
        let year = time.year();
        if (0..=9999).contains(&year) {
            write!(f, "{:04}", year)?;
        } else if year < 0 && !self.expanded_negative_years {
            // Matches the JS implementation of datetime(), which strips leading zeroes from
            // negative expanded years.
            write!(f, "{year}")?;
        } else {
            // Expanded Years format, https://tc39.es/ecma262/multipage/numbers-and-dates.html#sec-expanded-years
            let sign = if year < 0 { '-' } else { '+' };
            write!(f, "{sign}{:06}", year.unsigned_abs())?;
        }

        let separator = self.separator;
        write!(
            f,
            "-{:02}-{:02}{separator}{:02}:{:02}:{:02}",
            u8::from(time.month()),
            time.day(),
            time.hour(),
            time.minute(),
            time.second(),
        )?;
        if self.include_millis {
            write!(f, ".{:03}", time.millisecond())?;
        }
        if self.utc_suffix {
            f.write_char('Z')?;
        }

        Ok(())
    }
}

/// Whether the given unix timestamp (in milliseconds) can be represented as a JavaScript `Date`.
pub fn is_valid_js_date_millis(millis: i128) -> bool {
    // The JavaScript implementation rejects values for which getTime() returns NaN, which is
    // the case above 8.64e15, https://tc39.es/ecma262/multipage/numbers-and-dates.html#sec-timeclip.
    const MAX_JS_DATE_MILLIS: i128 = 8_640_000_000_000_000;

    (-MAX_JS_DATE_MILLIS..=MAX_JS_DATE_MILLIS).contains(&millis)
}

pub struct ParsedDate {
    pub value: UtcDateTime,
    pub subsecond: bool,
}

pub fn parse_date<'a>(
    slots: &[Slot],
    frame: &Frame<'a>,
) -> Result<Option<ParsedDate>, EvaluationError<'a>> {
    let Some((time, modifiers)) = slots.split_first() else {
        return Ok(None);
    };
    let time = frame[*time];
    let mut unixepoch = false;
    let mut subsecond = false;

    for modifier in modifiers.iter().map(|s| frame[*s]) {
        match modifier {
            Text("unixepoch") => unixepoch = true,
            Text("subsec") | Text("subsecond") => subsecond = true,
            Null { is_undefined: _ } => continue,
            // Like the JS implementation, unsupported modifiers result in null.
            _ => return Ok(None),
        };
    }

    let time = match time {
        Null { is_undefined: _ } | Blob(_) => None,
        Text(text) => parse_date_text(text),
        Integer(value) => {
            if unixepoch {
                UtcDateTime::from_unix_timestamp(value).ok()
            } else {
                julian_day_to_datetime(value)
            }
        }
        Float(value) => {
            if unixepoch {
                unix_seconds_to_datetime(value)
            } else {
                julian_day_float_to_datetime(value)
            }
        }
    };
    let Some(time) = time else {
        return Ok(None);
    };
    if !is_valid_js_date_millis(time.unix_timestamp_nanos() / 1_000_000) {
        return Ok(None);
    }

    Ok(Some(ParsedDate {
        value: time,
        subsecond,
    }))
}

fn julian_day_to_datetime(day: i64) -> Option<UtcDateTime> {
    let date = Date::from_julian_day(i32::try_from(day).ok()?).ok()?;
    Some(UtcDateTime::new(date, Time::from_hms(12, 0, 0).unwrap()))
}

fn julian_day_float_to_datetime(day: f64) -> Option<UtcDateTime> {
    /// The Julian day number of the unix epoch (1970-01-01 00:00:00 UTC).
    const JULIAN_DAY_AT_UNIX_EPOCH: f64 = 2440587.5;
    const SECONDS_PER_DAY: f64 = 86400.0;

    unix_seconds_to_datetime((day - JULIAN_DAY_AT_UNIX_EPOCH) * SECONDS_PER_DAY)
}

fn unix_seconds_to_datetime(seconds: f64) -> Option<UtcDateTime> {
    if !seconds.is_finite() {
        return None;
    }

    // Like JS dates, we only use millisecond precision. Rounding to milliseconds avoids floating
    // point errors (e.g. 1687961520.567 becoming 1687961520.566999936).
    let millis = (seconds * 1e3).round() as i128;
    UtcDateTime::from_unix_timestamp_nanos(millis.checked_mul(1_000_000)?).ok()
}

/// Parses a date from text.
///
/// Supported are:
///
///  1. Julian day numbers (`2460000`, `2460000.5`).
///  2. ISO-8601 like dates: `YYYY-MM-DD`, optionally followed by a `T` or space and a time of the
///     form `HH:MM`, `HH:MM:SS` or `HH:MM:SS.SSS`, optionally followed by `Z` or a `+HH:MM` /
///     `-HH:MM` offset. Dates without an offset are interpreted as UTC.
fn parse_date_text(text: &str) -> Option<UtcDateTime> {
    const FORMAT: &[BorrowedFormatItem<'_>] = format_description!(
        version = 2,
        "[year]-[month]-[day]\
        [optional [[first [T][ ]][hour]:[minute][optional [:[second][optional [.[subsecond]]]]]]]\
        [optional [[first [Z][z][[offset_hour sign:mandatory]:[offset_minute]]]]]"
    );

    if is_julian_day_text(text) {
        return julian_day_float_to_datetime(text.parse().ok()?);
    }

    let mut parsed = Parsed::new();
    let remaining = parsed.parse_items(text.as_bytes(), FORMAT).ok()?;
    if !remaining.is_empty() {
        return None;
    }

    let date =
        Date::from_calendar_date(parsed.year()?, parsed.month()?, parsed.day()?.get()).ok()?;
    let time = Time::from_hms_nano(
        parsed.hour_24().unwrap_or(0),
        parsed.minute().unwrap_or(0),
        parsed.second().unwrap_or(0),
        parsed.subsecond().unwrap_or(0),
    )
    .ok()?;
    let offset = UtcOffset::from_hms(
        parsed.offset_hour().unwrap_or(0),
        parsed.offset_minute_signed().unwrap_or(0),
        0,
    )
    .ok()?;

    Some(
        PrimitiveDateTime::new(date, time)
            .assume_offset(offset)
            .to_utc(),
    )
}

/// Whether the text matches `^\d+(\.\d*)?$`.
fn is_julian_day_text(text: &str) -> bool {
    let (integral, fractional) = match text.split_once('.') {
        Some((integral, fractional)) => (integral, fractional),
        None => (text, ""),
    };

    !integral.is_empty()
        && integral.bytes().all(|b| b.is_ascii_digit())
        && fractional.bytes().all(|b| b.is_ascii_digit())
}
