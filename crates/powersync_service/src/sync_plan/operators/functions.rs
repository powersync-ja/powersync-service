use base64::{EncodeSliceError, Engine, engine::general_purpose};
use bumpalo::collections::String;
use geo_traits::{CoordTrait, GeometryTrait, GeometryType, PointTrait, to_geo::ToGeoGeometry};
use geojson::GeoJson;
use memchr::memmem;
use serde::{
    Deserializer, Serialize,
    de::{IgnoredAny, SeqAccess, Visitor},
};
use uuid::Uuid;
use wkb::reader::Wkb;
use wkt::to_wkt::write_geometry;

use super::cast::{cast_as_integer, cast_as_text};
use crate::sync_plan::{
    EvaluationError,
    SqliteValue::{self, Blob, Float, Integer, Null, Text},
    date_time::{FormatDate, ParsedDate, parse_date},
    evaluation::Frame,
    operators::{
        SQLITE_FALSE,
        cast::{cast_as_blob, hex_prefix},
        json::{FrameJsonValue, JsonExtractOperator, JsonPath},
    },
    processor_group::Slot,
    sources::json::{ScalarSqliteValueOrText, SqliteValueFromJson},
};

/// The implementation of a scalar function, evaluating it with arguments stored in the given slots.
pub type ScalarFunctionImpl = for<'a> fn(&[Slot], &Frame<'a>) -> ScalarFunctionResult<'a>;

pub type ScalarFunctionResult<'a> = Result<SqliteValue<'a>, EvaluationError<'a>>;

pub fn upper<'a>(slots: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
    let [value] = arguments("upper", slots, frame)?;
    let Some(text) = cast_as_text(value, frame.arena) else {
        return Ok(SqliteValue::null());
    };

    let mut result = String::new_in(frame.arena);
    for c in text.chars() {
        for c in c.to_uppercase() {
            result.push(c);
        }
    }

    Ok(Text(result.into_bump_str()))
}

pub fn lower<'a>(slots: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
    let [value] = arguments("lower", slots, frame)?;
    let Some(text) = cast_as_text(value, frame.arena) else {
        return Ok(SqliteValue::null());
    };

    let mut result = String::new_in(frame.arena);
    for c in text.chars() {
        if c == 'Σ' {
            // Lower-casing sigma depends on whether it appears at the end of a word. Fall back to
            // str::to_lowercase (which uses a global allocator we otherwise want to avoid) to
            // handle this.
            result.clear();
            result.push_str(&text.to_lowercase());
            break;
        }

        for c in c.to_lowercase() {
            result.push(c);
        }
    }

    Ok(Text(result.into_bump_str()))
}

pub fn length<'a>(slots: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
    let [value] = arguments("length", slots, frame)?;

    Ok(match value {
        Blob(bytes) => Integer(bytes.len() as i64),
        _ => cast_as_text(value, frame.arena)
            .map(|s| Integer(s.chars().count() as i64))
            .unwrap_or(SqliteValue::null()),
    })
}

pub fn fn_typeof<'a>(slots: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
    let [value] = arguments("typeof", slots, frame)?;

    Ok(Text(match value {
        Null { is_undefined: _ } => "null",
        Float(_) => "real",
        Integer(_) => "integer",
        Blob(_) => "blob",
        Text(_) => "text",
    }))
}

pub fn ps_json_contains<'a>(slots: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
    let [needle, array] = arguments("ps_json_contains", slots, frame)?;
    if needle.is_null() || array.is_null() {
        return Ok(SqliteValue::null());
    }

    let Text(json) = array else {
        return Err(EvaluationError::WrongType {
            name: "ps_json_contains",
            value: array,
        });
    };

    struct Contains<'a, 'f> {
        frame: &'f Frame<'a>,
        needle: SqliteValue<'a>,
    }

    impl<'a> Visitor<'a> for Contains<'a, '_> {
        type Value = bool;

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(formatter, "a JSON array")
        }

        fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
        where
            A: SeqAccess<'a>,
        {
            let mut found = false;
            // Keep parsing after a match, so that invalid JSON is always reported.
            while let Some(element) = seq.next_element_seed(ScalarSqliteValueOrText(
                SqliteValueFromJson::for_source_row(self.frame),
            ))? {
                found = found || element.compare(&self.needle).is_eq();
            }

            Ok(found)
        }
    }

    let mut deserializer = serde_json::Deserializer::from_str(json);
    let found = deserializer.deserialize_seq(Contains { frame, needle })?;
    deserializer.end()?;
    Ok(found.into())
}

pub fn json_valid<'a>(slots: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
    let Some(text) = slots
        .first()
        .and_then(|slot| cast_as_text(frame[*slot], frame.arena))
    else {
        return Ok(SQLITE_FALSE);
    };

    let is_valid = serde_json::de::from_str::<IgnoredAny>(text).is_ok();
    Ok(is_valid.into())
}

pub fn json_extract<'a>(slots: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
    JsonExtractOperator::Function.call(slots, frame)
}

pub fn operator_extract_json<'a>(slots: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
    JsonExtractOperator::ExtractJson.call(slots, frame)
}

pub fn operator_extract_sql<'a>(slots: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
    JsonExtractOperator::ExtractSql.call(slots, frame)
}

pub fn json_array_length<'a>(slots: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
    let (json, path) = match *slots {
        [json] => (json, None),
        [json, path] => (json, Some(path)),
        _ => {
            return Err(EvaluationError::ParameterCount {
                name: "json_array_length",
                expected: 2,
                actual: slots.len(),
            });
        }
    };

    let Some(json) = cast_as_text(frame[json], frame.arena) else {
        return Ok(SqliteValue::null());
    };
    let path = match path {
        Some(path) => match cast_as_text(frame[path], frame.arena) {
            Some(path) => Some(JsonPath::parse(
                path,
                frame.compatibility.fixed_json_extract,
            )),
            // When a path is given but not valid text, we return null instead of pretending the
            // path doesn't exist.
            None => return Ok(SqliteValue::null()),
        },
        None => None,
    };

    let mut parsed = frame.lookup_or_parse_json(json)?;
    if let Some(path) = path {
        // The JavaScript implementation evaluates json_extract(json, path) and then parses the
        // result as JSON. We mirror that without serializing values again.
        if matches!(parsed, FrameJsonValue::Null) {
            return Ok(SqliteValue::null());
        }

        parsed = match path.extract(parsed) {
            None => return Ok(SqliteValue::null()),
            Some(FrameJsonValue::Null) if frame.compatibility.fixed_json_extract => {
                return Ok(SqliteValue::null());
            }
            // This matches JavaScript, which parses string values again.
            Some(FrameJsonValue::String(inner)) => frame.lookup_or_parse_json(inner)?,
            Some(value) => value,
        };
    }

    Ok(SqliteValue::Integer(match parsed {
        FrameJsonValue::Array(array) => array.len() as i64,
        _ => 0,
    }))
}

pub fn json_keys<'a>(slots: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
    let Some(json) = slots
        .first()
        .map(|s| frame[*s])
        .and_then(|json| cast_as_text(json, frame.arena))
    else {
        return Ok(SqliteValue::null());
    };
    let json = frame.lookup_or_parse_json(json)?;

    match json {
        FrameJsonValue::Object(entries) => {
            struct SerializeKeys<'a>(&'a [(&'a str, FrameJsonValue<'a>)]);

            impl<'a> Serialize for SerializeKeys<'a> {
                fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
                where
                    S: serde::Serializer,
                {
                    serializer.collect_seq(self.0.iter().map(|(k, _)| k))
                }
            }

            Ok(SqliteValue::json_text(frame.arena, SerializeKeys(entries))?)
        }
        FrameJsonValue::Array(_) => {
            Err(EvaluationError::Other("Cannot call json_keys on an array"))
        }
        _ => Err(EvaluationError::Other("Cannot call json_keys on a scalar")),
    }
}

/// `substring(value, start, length?)`.
///
/// Like in SQLite, indices refer to Unicode code points. Note that this differs from the
/// JavaScript implementation in `sql_functions.ts`, which uses UTF-16 code units.
pub fn substring<'a>(inputs: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
    if inputs.len() < 2 || inputs.len() > 3 {
        return Err(EvaluationError::ParameterCount {
            name: "substring",
            expected: 3, // not exactly, but close enough for the error message
            actual: inputs.len(),
        });
    }

    let arena = frame.arena;
    let Some(input) = cast_as_text(frame[inputs[0]], arena) else {
        return Ok(SqliteValue::null());
    };
    let Some(start) = cast_as_integer(frame[inputs[1]]) else {
        return Ok(SqliteValue::null());
    };
    let length = match inputs.get(2).map(|s| frame[*s]) {
        // An explicit NULL length is different from an omitted one, matching SQLite.
        Some(SqliteValue::Null { is_undefined: _ }) => return Ok(SqliteValue::null()),
        Some(length) => cast_as_integer(length),
        None => None,
    };

    let is_ascii = input.is_ascii();
    let text_length = if is_ascii {
        input.len()
    } else {
        input.chars().count()
    } as i64;

    // Without a length, take the remainder (+1 to account for the start = 0 special case).
    let mut length = length.unwrap_or(text_length + 1);

    let real_start = if start < 0 {
        (text_length + start).max(0)
    } else if start == 0 {
        // Weird special case. Saturating since length might be i64::MIN.
        length = length.saturating_sub(1);
        0
    } else {
        start - 1
    };

    // Saturating since both values might be large (or length might be i64::MIN after the
    // decrement above). That's fine because the indices are clamped to the string afterwards.
    let end = real_start.saturating_add(length);
    let (from, to) = if length < 0 {
        // Negative length means we return that many characters _before_ the start index.
        (end, real_start)
    } else {
        (real_start, end)
    };

    // Clamp both indices to the string and swap them if necessary (like String.prototype.substring
    // in the JavaScript implementation).
    let from = from.clamp(0, text_length) as usize;
    let to = to.clamp(0, text_length) as usize;
    let (from, to) = if from > to { (to, from) } else { (from, to) };

    if is_ascii {
        // Code points and bytes are the same for ASCII strings.
        return Ok(Text(&input[from..to]));
    }

    // Translate code point indices into byte offsets.
    let mut byte_offsets = input
        .char_indices()
        .map(|(offset, _)| offset)
        .chain(std::iter::once(input.len()));
    let from_byte = byte_offsets.nth(from).unwrap();
    let to_byte = if to == from {
        from_byte
    } else {
        byte_offsets.nth(to - from - 1).unwrap()
    };

    Ok(Text(&input[from_byte..to_byte]))
}

pub fn hex<'a>(slots: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
    let [value] = arguments("hex", slots, frame)?;
    let Some(blob) = cast_as_blob(value, frame.arena) else {
        return Ok(Text(""));
    };

    let mut str = String::with_capacity_in(blob.len() * 2, frame.arena);
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    for byte in blob {
        str.push(HEX[(byte >> 4) as usize] as char);
        str.push(HEX[(byte & 0xf) as usize] as char);
    }

    Ok(Text(str.into_bump_str()))
}

pub fn base64<'a>(slots: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
    let [value] = arguments("base64", slots, frame)?;
    let Some(blob) = cast_as_blob(value, frame.arena) else {
        return Ok(Text(""));
    };

    let engine = &general_purpose::STANDARD;
    let Some(encoded_len) = base64::encoded_len(blob.len(), true) else {
        return Err(EvaluationError::Other("Input to base64 too large"));
    };
    let buffer = frame.arena.alloc_slice_fill_default(encoded_len);
    let buffer = match engine.encode_slice(blob, buffer) {
        Ok(length) => &buffer[..length],
        // We've allocated an appropriately-sized buffer
        Err(EncodeSliceError::OutputSliceTooSmall) => unreachable!(),
    };

    let text = unsafe {
        // SAFETY: We just filled the buffer with base64 text, which is utf8
        str::from_utf8_unchecked(buffer)
    };
    Ok(Text(text))
}

pub fn uuid_blob<'a>(slots: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
    let [value] = arguments("uuid_blob", slots, frame)?;
    let Some(value) = cast_as_text(value, frame.arena) else {
        return Ok(SqliteValue::null());
    };

    let uuid = Uuid::try_parse(value)?;
    Ok(SqliteValue::Blob(
        frame.arena.alloc_slice_clone(uuid.as_bytes()),
    ))
}

pub fn coalesce<'a>(slots: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
    for slot in slots {
        let value = frame[*slot];
        if !value.is_null() {
            return Ok(value);
        }
    }

    Ok(SqliteValue::null())
}

pub fn iif<'a>(slots: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
    let (pairs, or_else) = slots.as_chunks::<2>();
    for [condition, value] in pairs {
        if frame[*condition].is_truthy() {
            return Ok(frame[*value]);
        }
    }

    Ok(or_else
        .first()
        .map(|s| frame[*s])
        .unwrap_or(SqliteValue::null()))
}

pub fn instr<'a>(slots: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
    let [haystack, needle] = arguments("instr", slots, frame)?;
    if needle.is_null() || haystack.is_null() {
        return Ok(SqliteValue::null());
    }

    let position =
        if let (SqliteValue::Blob(needle), SqliteValue::Blob(haystack)) = (needle, haystack) {
            // Both BLOBs: byte-level search
            memmem::find(haystack, needle)
        } else {
            let needle = cast_as_text(needle, frame.arena).unwrap_or_default();
            let haystack = cast_as_text(haystack, frame.arena).unwrap_or_default();
            haystack
                .find(needle)
                .map(|pos| haystack[..pos].chars().count())
        };

    Ok(Integer(position.map(|pos| pos + 1).unwrap_or(0) as i64))
}

pub fn datetime<'a>(slots: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
    let Some(ParsedDate { value, subsecond }) = parse_date(slots, frame)? else {
        return Ok(SqliteValue::null());
    };

    let text = bumpalo::format!(in frame.arena, "{}", FormatDate { time: value, separator: ' ', include_millis: subsecond, utc_suffix: false, expanded_negative_years: false });
    Ok(SqliteValue::Text(text.into_bump_str()))
}

pub fn unixepoch<'a>(slots: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
    let Some(ParsedDate { value, subsecond }) = parse_date(slots, frame)? else {
        return Ok(SqliteValue::null());
    };

    let seconds_since_epoch = value.unix_timestamp();
    Ok(if subsecond {
        let fraction = value.nanosecond() as f64 / 1e9;
        SqliteValue::Float((seconds_since_epoch as f64) + fraction)
    } else {
        SqliteValue::Integer(seconds_since_epoch)
    })
}

pub fn st_as_geo_json<'a>(slots: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
    let [raw] = arguments("ST_AsGeoJSON", slots, frame)?;
    let Some(geometry) = parse_geometry(raw, frame)?.and_then(|w| w.try_to_geometry()) else {
        return Ok(SqliteValue::null());
    };

    let json = GeoJson::from(&geometry);
    Ok(SqliteValue::json_text(frame.arena, json)?)
}

pub fn st_astext<'a>(slots: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
    let [raw] = arguments("st_astext", slots, frame)?;
    let Some(wkb) = parse_geometry(raw, frame)? else {
        return Ok(SqliteValue::null());
    };

    let mut buffer = String::new_in(frame.arena);
    write_geometry(&mut buffer, &wkb)?;
    Ok(SqliteValue::Text(buffer.into_bump_str()))
}

pub fn st_x<'a>(slots: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
    let [raw] = arguments("st_x", slots, frame)?;
    let Some(wkb) = parse_geometry(raw, frame)? else {
        return Ok(SqliteValue::null());
    };

    Ok(
        if let GeometryType::Point(p) = wkb.as_type()
            && let Some(c) = p.coord()
        {
            SqliteValue::Float(c.x())
        } else {
            SqliteValue::null()
        },
    )
}

pub fn st_y<'a>(slots: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
    let [raw] = arguments("st_y", slots, frame)?;
    let Some(wkb) = parse_geometry(raw, frame)? else {
        return Ok(SqliteValue::null());
    };

    Ok(
        if let GeometryType::Point(p) = wkb.as_type()
            && let Some(c) = p.coord()
        {
            SqliteValue::Float(c.y())
        } else {
            SqliteValue::null()
        },
    )
}

fn parse_geometry<'a>(
    value: SqliteValue<'a>,
    frame: &Frame<'a>,
) -> Result<Option<Wkb<'a>>, EvaluationError<'a>> {
    let bytes = match value {
        SqliteValue::Blob(bytes) => bytes,
        SqliteValue::Text(src) => hex_prefix(src, frame.arena),
        _ => return Ok(None),
    };

    Ok(Some(Wkb::try_new(bytes)?))
}

/// Reads the values of `N` argument slots, or fails if the function was called with a different
/// amount of arguments.
pub(super) fn arguments<'a, const N: usize>(
    name: &'static str,
    slots: &[Slot],
    frame: &Frame<'a>,
) -> Result<[SqliteValue<'a>; N], EvaluationError<'a>> {
    let slots: &[Slot; N] = slots
        .try_into()
        .map_err(|_| EvaluationError::ParameterCount {
            name,
            expected: N,
            actual: slots.len(),
        })?;

    Ok(slots.map(|slot| frame[slot]))
}

#[cfg(test)]
mod test {
    use bumpalo::Bump;

    use super::upper;
    use crate::sync_plan::{
        CompatibilityContext, EvaluationError, evaluation::Frame, processor_group::Slot,
    };

    #[test]
    fn checks_argument_count() {
        let arena = Bump::new();
        let compatibility = CompatibilityContext::default();
        let frame = Frame::new(&arena, &compatibility, 2, 0);

        let error = upper(&[Slot::Input(0), Slot::Input(1)], &frame).unwrap_err();
        assert!(matches!(
            error,
            EvaluationError::ParameterCount {
                name: "upper",
                expected: 1,
                actual: 2
            }
        ));
    }
}
