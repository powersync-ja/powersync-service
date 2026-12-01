use std::{
    cell::Cell,
    fmt::{self, Display, Write},
    mem,
};

use bson::{
    RawBinaryRef, RawBsonRef, RawDbPointerRef, RawJavaScriptCodeWithScopeRef, RawRegexRef,
    error::Error, spec::BinarySubtype,
};
use bumpalo::{Bump, collections::Vec};
use serde::{
    Serialize, Serializer,
    ser::{SerializeMap, SerializeSeq},
};
use thiserror::Error;
use time::UtcDateTime;

use crate::sync_plan::{CompatibilityContext, SqliteValue, TimeValuePrecision, evaluation::Frame};

/// An error decoding a BSON source row.
#[derive(Error, Debug)]
pub enum BsonSourceError {
    #[error("Invalid BSON: {0}")]
    Bson(#[from] Error),
    #[error("Could not format inner element as JSON: {0}")]
    WritingJson(#[from] serde_json::Error),
    /// We couldn't read a DB pointer from its serialized form (see [db_pointer_parts]).
    #[error("Could not read BSON DBPointer")]
    InvalidDbPointer,
    /// A date outside of the range representable by JavaScript dates.
    ///
    /// We reject these for compatibility with `bufferToSqlite.ts`.
    #[error("BSON date out of supported range: {0}")]
    DateOutOfRange(i64),
    #[error("json nested object depth exceeds the limit of {NESTED_DEPTH_LIMIT}")]
    NestingTooDeep,
}

/// How to render BSON dates
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DateRenderMode {
    /// `2024-01-02 03:04:05.678Z`, note the space separator.
    LegacyMilliseconds,
    /// `2024-01-02T03:04:05.678Z`
    IsoMilliseconds,
    /// `2024-01-02T03:04:05Z`
    IsoSeconds,
}

impl From<&CompatibilityContext> for DateRenderMode {
    fn from(value: &CompatibilityContext) -> Self {
        if !value.timestamps_iso8601 {
            return Self::LegacyMilliseconds;
        }

        match value.max_time_value_precision {
            Some(TimeValuePrecision::Seconds) => Self::IsoSeconds,
            // MongoDB only supports millisecond precision, so higher precisions render milliseconds.
            _ => Self::IsoMilliseconds,
        }
    }
}

/// Rust port of `DirectSourceRowConverter`, using the bson crate.
#[derive(Clone, Copy)]
pub struct SqliteValueFromBson<'a> {
    arena: &'a Bump,
    date_mode: DateRenderMode,
    fixed_booleans: bool,
}

impl<'a> From<&Frame<'a>> for SqliteValueFromBson<'a> {
    fn from(value: &Frame<'a>) -> Self {
        Self::new(value.arena, value.compatibility)
    }
}

impl<'a> SqliteValueFromBson<'a> {
    pub fn new(arena: &'a Bump, options: &CompatibilityContext) -> Self {
        Self {
            arena,
            date_mode: options.into(),
            fixed_booleans: options.fixed_booleans_in_json,
        }
    }

    pub fn parse_top_level_value(
        &self,
        value: RawBsonRef<'a>,
    ) -> Result<SqliteValue<'a>, BsonSourceError> {
        Ok(match value {
            RawBsonRef::Double(d) => {
                // This matches bufferToSqlite: integral doubles are widened to integers. The
                // JavaScript implementation also wraps non-safe double to (larger than i64)
                // integers, we preserve those as doubles to match SQLite numeric types.
                if d.fract() == 0.0 && (i64::MIN as f64..i64::MAX as f64).contains(&d) {
                    SqliteValue::Integer(d as i64)
                } else {
                    SqliteValue::Float(d)
                }
            }
            RawBsonRef::Boolean(b) => b.into(),
            RawBsonRef::Int32(v) => SqliteValue::Integer(v as i64),
            RawBsonRef::Int64(v) => SqliteValue::Integer(v),
            RawBsonRef::String(v) | RawBsonRef::Symbol(v) => SqliteValue::Text(v),
            RawBsonRef::Null | RawBsonRef::Undefined | RawBsonRef::MaxKey | RawBsonRef::MinKey => {
                SqliteValue::Null {
                    is_undefined: false,
                }
            }
            RawBsonRef::ObjectId(oid) => SqliteValue::Text(self.display(Hex(&oid.bytes()))),
            RawBsonRef::Timestamp(ts) => timestamp(ts),
            RawBsonRef::DateTime(date) => {
                let date = FormatDate::from_bson(date, self.date_mode)?;
                SqliteValue::Text(self.display(date))
            }
            RawBsonRef::Binary(binary) => {
                // Only subtype 4 UUIDs are surfaced as strings, other subtypes stay as raw bytes.
                match Uuid::from_binary(&binary) {
                    Some(uuid) => SqliteValue::Text(self.display(uuid)),
                    None => SqliteValue::Blob(binary.bytes),
                }
            }

            RawBsonRef::Decimal128(d) => SqliteValue::Text(self.display(d)),

            RawBsonRef::Array(_)
            | RawBsonRef::Document(_)
            | RawBsonRef::RegularExpression(_)
            | RawBsonRef::JavaScriptCode(_)
            | RawBsonRef::DbPointer(_)
            | RawBsonRef::JavaScriptCodeWithScope(_) => {
                SqliteValue::Text(self.nested_json(value, 0)?)
            }
        })
    }

    /// Formats a value into a string allocated in the arena.
    fn display(&self, value: impl Display) -> &'a str {
        bumpalo::format!(in self.arena, "{}", value).into_bump_str()
    }

    fn nested_json(&self, value: RawBsonRef<'a>, depth: usize) -> Result<&'a str, BsonSourceError> {
        let context = NestedContext {
            options: self,
            error: Cell::new(None),
        };
        let mut serializer = serde_json::Serializer::new(Vec::new_in(self.arena));

        let result = SerializeNestedValue {
            value,
            context: &context,
            depth,
        }
        .serialize(&mut serializer);
        if let Err(e) = result {
            // Prefer the original error over the opaque serde_json error wrapping it.
            return Err(context
                .error
                .take()
                .unwrap_or(BsonSourceError::WritingJson(e)));
        }

        let bytes = serializer.into_inner().into_bump_slice();
        Ok(unsafe {
            // Safety: serde_json writes valid utf-8
            str::from_utf8_unchecked(bytes)
        })
    }
}

fn timestamp(ts: bson::Timestamp) -> SqliteValue<'static> {
    // Technically, the time and increment fields are independent and shouldn't be merged into a
    // single number. We roughly match `timestampToBigInt` here: Use an integer if we're in i64
    // range, a double otherwise. Bitcasting to i64 can result in negative timestamps, this
    // preserves the JS value in more cases.
    let value = ((ts.time as u64) << 32) | ts.increment as u64;
    if let Ok(int) = i64::try_from(value) {
        SqliteValue::Integer(int)
    } else {
        SqliteValue::Float(value as f64)
    }
}

const NESTED_DEPTH_LIMIT: usize = 20; // Matches `NESTED_DEPTH_LIMIT` in `bufferToSqlite.ts`.

/// Shared state while serializing a nested BSON value to JSON.
struct NestedContext<'s, 'a> {
    options: &'s SqliteValueFromBson<'a>,
    /// Serde errors are opaque, so we store the [BsonSourceError] that caused serialization to
    /// fail here. This allows callers to distinguish e.g. unsupported values from other
    /// [Serializer::Error]s.
    error: Cell<Option<BsonSourceError>>,
}

impl NestedContext<'_, '_> {
    fn fail<E: serde::ser::Error>(&self, error: impl Into<BsonSourceError>) -> E {
        let error = error.into();
        let serde_error = E::custom(&error);
        self.error.set(Some(error));
        serde_error
    }
}

/// Directly parses and serializes a complex BSON structures.
struct SerializeNestedValue<'c, 's, 'a> {
    value: RawBsonRef<'a>,
    context: &'c NestedContext<'s, 'a>,
    depth: usize,
}

impl<'c, 's, 'a> SerializeNestedValue<'c, 's, 'a> {
    /// Whether the value is represented in JSON.
    ///
    /// Undefined values are omitted from objects and written as `null` in arrays.
    fn is_defined(value: &RawBsonRef) -> bool {
        match value {
            RawBsonRef::Undefined => false,
            // Nested binary values are omitted from JSON unless they are subtype 4 UUIDs.
            RawBsonRef::Binary(binary) => Uuid::from_binary(binary).is_some(),
            _ => true,
        }
    }

    fn child(&self, value: RawBsonRef<'a>) -> Self {
        Self {
            value,
            context: self.context,
            depth: self.depth + 1,
        }
    }

    fn check_depth<E: serde::ser::Error>(&self) -> Result<(), E> {
        if self.depth > NESTED_DEPTH_LIMIT {
            Err(self.context.fail(BsonSourceError::NestingTooDeep))
        } else {
            Ok(())
        }
    }
}

impl Serialize for SerializeNestedValue<'_, '_, '_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let options = self.context.options;

        match self.value {
            RawBsonRef::Double(d) => {
                // This doesn't emit the same format as JS for whole and large numbers. We accept
                // that, if it's later extracted as a parameter then it would get normalized and
                // formatting differences related to JSON are otherwise accepted between Rust and
                // JS.
                serializer.serialize_f64(d)
            }
            RawBsonRef::String(s) | RawBsonRef::Symbol(s) => serializer.serialize_str(s),
            RawBsonRef::Boolean(b) => {
                if options.fixed_booleans {
                    serializer.serialize_bool(b)
                } else {
                    serializer.serialize_i32(if b { 1 } else { 0 })
                }
            }
            // Undefined is only reachable here inside arrays, where it's written as null.
            RawBsonRef::Null | RawBsonRef::Undefined | RawBsonRef::MinKey | RawBsonRef::MaxKey => {
                serializer.serialize_none()
            }
            RawBsonRef::Int32(i) => serializer.serialize_i32(i),
            RawBsonRef::Int64(i) => serializer.serialize_i64(i),
            RawBsonRef::Timestamp(ts) => {
                // Unlike [timestamp], this deliberately serializes a u64 which wouldn't be valid as
                // a SQLite value. If the value is extracted later, SqliteValueFromJson::visit_u64
                // converts it to a float if needed. This matches the JS decoder for nested values.
                let value = ((ts.time as u64) << 32) | ts.increment as u64;
                serializer.serialize_u64(value)
            }
            RawBsonRef::ObjectId(oid) => serializer.collect_str(&Hex(&oid.bytes())),
            RawBsonRef::DateTime(date) => {
                let date = FormatDate::from_bson(date, options.date_mode)
                    .map_err(|e| self.context.fail::<S::Error>(e))?;
                serializer.collect_str(&date)
            }
            RawBsonRef::Binary(binary) => match Uuid::from_binary(&binary) {
                Some(uuid) => serializer.collect_str(&uuid),
                // Only reachable inside arrays, where values that aren't defined become null.
                None => serializer.serialize_none(),
            },
            RawBsonRef::Array(array) => {
                self.check_depth()?;

                let mut seq = serializer.serialize_seq(None)?;
                for element in array {
                    let value = element.map_err(|e| self.context.fail::<S::Error>(e))?;
                    seq.serialize_element(&self.child(value))?;
                }
                seq.end()
            }
            RawBsonRef::Document(doc) => {
                self.check_depth()?;

                let mut map = serializer.serialize_map(None)?;
                for entry in doc {
                    let (key, value) = entry.map_err(|e| self.context.fail::<S::Error>(e))?;
                    if Self::is_defined(&value) {
                        map.serialize_entry(key.as_str(), &self.child(value))?;
                    }
                }
                map.end()
            }

            RawBsonRef::Decimal128(d) => serializer.collect_str(&d),
            RawBsonRef::RegularExpression(RawRegexRef { pattern, options }) => {
                // Matches writeRegexJson in JavaScript
                #[derive(Serialize)]
                struct RegexJson<'a> {
                    pattern: &'a str,
                    options: &'a str,
                }

                RegexJson {
                    pattern: pattern.as_str(),
                    options: options.as_str(),
                }
                .serialize(serializer)
            }
            RawBsonRef::JavaScriptCode(code) => CodeJson {
                code,
                scope: None::<&str>,
            }
            .serialize(serializer),
            RawBsonRef::JavaScriptCodeWithScope(RawJavaScriptCodeWithScopeRef { code, scope }) => {
                CodeJson {
                    code,
                    scope: Some(Self {
                        value: RawBsonRef::Document(scope),
                        context: self.context,
                        depth: self.depth + 1,
                    }),
                }
                .serialize(serializer)
            }
            RawBsonRef::DbPointer(pointer) => {
                let (namespace, oid) =
                    db_pointer_parts(&pointer).map_err(|e| self.context.fail::<S::Error>(e))?;
                // Like writeDbPointerJson, the namespace is split into database and collection
                // at the first dot.
                let (db, collection) = match namespace.split_once('.') {
                    Some((db, collection)) => (Some(db), collection),
                    None => (None, namespace.as_str()),
                };

                let mut map = serializer.serialize_map(None)?;
                map.serialize_entry("collection", collection)?;
                map.serialize_entry("oid", &oid)?;
                if let Some(db) = db {
                    map.serialize_entry("db", db)?;
                }
                map.serialize_entry("fields", &EmptyObject {})?;
                map.end()
            }
        }
    }
}

/// Serializes like `writeCodeJson` in JavaScript
#[derive(Serialize)]
struct CodeJson<'a, Scope: Serialize> {
    code: &'a str,
    scope: Option<Scope>,
}

#[derive(Serialize)]
struct EmptyObject {}

/// Extracts the namespace and the hex-encoded object id of a DBPointer.
///
/// The bson crate doesn't expose these fields, so we read them from its extended JSON serde
/// representation (`{"$dbPointer": {"$ref": namespace, "$id": {"$oid": hex}}}`). This is slow, but
/// DB pointers are rare.
///
/// We can optimize this after https://github.com/mongodb/bson-rust/pull/721 gives us access to the
/// raw bytes.
fn db_pointer_parts(pointer: &RawDbPointerRef) -> Result<(String, String), BsonSourceError> {
    let mut value = serde_json::to_value(pointer)?;
    let body = value
        .get_mut("$dbPointer")
        .ok_or(BsonSourceError::InvalidDbPointer)?;

    let take_string = |value: Option<&mut serde_json::Value>| match value.map(mem::take) {
        Some(serde_json::Value::String(s)) => Ok(s),
        _ => Err(BsonSourceError::InvalidDbPointer),
    };

    let namespace = take_string(body.get_mut("$ref"))?;
    let oid = take_string(body.get_mut("$id").and_then(|id| id.get_mut("$oid")))?;
    Ok((namespace, oid))
}

/// Lower-case hex representation of bytes.
struct Hex<'a>(&'a [u8]);

impl Display for Hex<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        for byte in self.0 {
            f.write_char(HEX[(byte >> 4) as usize] as char)?;
            f.write_char(HEX[(byte & 0xf) as usize] as char)?;
        }
        Ok(())
    }
}

/// Formats a UUID like `uuidToString` in `bufferToSqlite.ts`.
struct Uuid<'a>(&'a [u8; 16]);

impl<'a> Uuid<'a> {
    /// Returns the UUID for subtype 4 binaries of the right length.
    fn from_binary(binary: &RawBinaryRef<'a>) -> Option<Self> {
        if binary.subtype == BinarySubtype::Uuid {
            binary.bytes.try_into().ok().map(Self)
        } else {
            None
        }
    }
}

impl Display for Uuid<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let a = Hex(&self.0[0..4]);
        let b = Hex(&self.0[4..6]);
        let c = Hex(&self.0[6..8]);
        let d = Hex(&self.0[8..10]);
        let e = Hex(&self.0[10..16]);

        write!(f, "{}-{}-{}-{}-{}", a, b, c, d, e)
    }
}

/// Formats an UTC date value like JavaScript (https://tc39.es/ecma262/multipage/numbers-and-dates.html#sec-date-time-string-format).
struct FormatDate {
    time: UtcDateTime,
    mode: DateRenderMode,
}

impl FormatDate {
    fn from_bson(source: bson::DateTime, mode: DateRenderMode) -> Result<Self, BsonSourceError> {
        // The JavaScript implementation rejects values for which getTime() returns NaN, which is
        // the case above 8.64e15, https://tc39.es/ecma262/multipage/numbers-and-dates.html#sec-timeclip.
        const MAX_JS_DATE_MILLIS: i64 = 8_640_000_000_000_000;
        let millis = source.timestamp_millis();
        if !(-MAX_JS_DATE_MILLIS..=MAX_JS_DATE_MILLIS).contains(&millis) {
            return Err(BsonSourceError::DateOutOfRange(millis));
        }

        let nanos = (millis as i128) * 1_000_000;
        let Ok(time) = UtcDateTime::from_unix_timestamp_nanos(nanos) else {
            return Err(BsonSourceError::DateOutOfRange(millis));
        };

        Ok(Self { time, mode })
    }
}

impl Display for FormatDate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let year = self.time.year();
        if (0..=9999).contains(&year) {
            write!(f, "{:04}", year)?;
        } else {
            // Expanded Years format, https://tc39.es/ecma262/multipage/numbers-and-dates.html#sec-expanded-years
            let sign = if year < 0 { '-' } else { '+' };
            write!(f, "{sign}{:06}", year.unsigned_abs())?;
        }

        let separator = if self.mode == DateRenderMode::LegacyMilliseconds {
            ' '
        } else {
            'T'
        };

        write!(
            f,
            "-{:02}-{:02}{separator}{:02}:{:02}:{:02}",
            u8::from(self.time.month()),
            self.time.day(),
            self.time.hour(),
            self.time.minute(),
            self.time.second(),
        )?;
        if self.mode != DateRenderMode::IsoSeconds {
            write!(f, ".{:03}", self.time.millisecond())?;
        }
        f.write_char('Z')
    }
}
