use arraydeque::{ArrayDeque, Wrapping};
use bumpalo::collections::Vec;
use serde::{
    Deserializer, Serialize,
    de::{DeserializeSeed, MapAccess, SeqAccess, Visitor},
    ser::SerializeMap,
};

use super::{
    cast::cast_as_text,
    functions::{ScalarFunctionResult, arguments},
};
use crate::sync_plan::{
    EvaluationError, SqliteValue, evaluation::Frame, processor_group::Slot,
    sources::json::ScalarSqliteValueOrText,
};

/// A [serde_json::Value] allocated in an evaluation [Frame].
#[derive(Debug, Clone, Copy)]
pub enum FrameJsonValue<'a> {
    Null,
    Bool(bool),
    Integer(i64),
    Float(f64),
    String(&'a str),
    Array(&'a [FrameJsonValue<'a>]),
    /// An object, as a list of key-value pairs.
    Object(&'a [(&'a str, FrameJsonValue<'a>)]),
}

#[derive(Clone, Copy)]
pub struct DeserializeFrameJson<'a, 'r>(&'r Frame<'a>);

impl<'a> DeserializeSeed<'a> for DeserializeFrameJson<'a, '_> {
    type Value = FrameJsonValue<'a>;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'a>,
    {
        deserializer.deserialize_any(self)
    }
}

// Copied from https://docs.rs/serde_json/latest/src/serde_json/value/de.rs.html#22-153
impl<'a> Visitor<'a> for DeserializeFrameJson<'a, '_> {
    type Value = FrameJsonValue<'a>;

    fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
        formatter.write_str("any valid JSON value")
    }

    fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E> {
        Ok(FrameJsonValue::Bool(value))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
        Ok(FrameJsonValue::Integer(value))
    }

    fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
        Ok(match i64::try_from(value) {
            Ok(v) => FrameJsonValue::Integer(v),
            Err(_) => FrameJsonValue::Float(value as f64),
        })
    }

    fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E> {
        Ok(FrameJsonValue::Float(value))
    }

    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(FrameJsonValue::String(self.0.arena.alloc_str(value)))
    }

    fn visit_borrowed_str<E>(self, v: &'a str) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(FrameJsonValue::String(v))
    }

    fn visit_none<E>(self) -> Result<Self::Value, E> {
        Ok(FrameJsonValue::Null)
    }

    fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: serde::Deserializer<'a>,
    {
        self.deserialize(deserializer)
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(FrameJsonValue::Null)
    }

    fn visit_seq<V>(self, mut visitor: V) -> Result<Self::Value, V::Error>
    where
        V: SeqAccess<'a>,
    {
        let mut vec = Vec::new_in(self.0.arena);

        while let Some(elem) = visitor.next_element_seed(self)? {
            vec.push(elem);
        }

        Ok(FrameJsonValue::Array(vec.into_bump_slice()))
    }

    fn visit_map<V>(self, mut visitor: V) -> Result<Self::Value, V::Error>
    where
        V: MapAccess<'a>,
    {
        let mut entries = Vec::new_in(self.0.arena);

        while let Some(key) = visitor.next_key_seed(ScalarSqliteValueOrText(self.0.into()))? {
            let key = match key {
                SqliteValue::Text(k) => k,
                _ => "", // Unreachable for JSON deserializers, keys are strings.
            };

            let value = visitor.next_value_seed(self)?;
            entries.push((key, value));
        }

        // Match the key order of JavaScript objects. The sort is stable, so other keys keep their
        // document order.
        entries.sort_by_key(|(key, _)| parse_array_index(key).unwrap_or(usize::MAX));
        Ok(FrameJsonValue::Object(entries.into_bump_slice()))
    }
}

impl<'a> Serialize for FrameJsonValue<'a> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            FrameJsonValue::Null => serializer.serialize_none(),
            FrameJsonValue::Bool(b) => serializer.serialize_bool(*b),
            FrameJsonValue::Float(f) => serializer.serialize_f64(*f),
            FrameJsonValue::Integer(i) => serializer.serialize_i64(*i),
            FrameJsonValue::String(s) => serializer.serialize_str(s),
            FrameJsonValue::Array(values) => serializer.collect_seq(values.iter()),
            FrameJsonValue::Object(entries) => {
                let mut obj = serializer.serialize_map(Some(entries.len()))?;
                for (key, value) in entries.iter() {
                    obj.serialize_entry(key, value)?;
                }

                obj.end()
            }
        }
    }
}

/// Caches recently parsed JSON values, to avoid parsing them multiple times when a Sync Stream
/// extracts multiple values.
#[derive(Default)]
pub struct JsonCache<'a, const SIZE: usize> {
    entries: ArrayDeque<(&'a str, &'a FrameJsonValue<'a>), SIZE, Wrapping>,
}

impl<'a, const SIZE: usize> JsonCache<'a, SIZE> {
    pub fn lookup_json(
        &mut self,
        json: &'a str,
        frame: &Frame<'a>,
    ) -> Result<&'a FrameJsonValue<'a>, serde_json::Error> {
        for (key, value) in self.entries.iter() {
            if json == *key {
                return Ok(value);
            }
        }

        let mut deserializer = serde_json::Deserializer::from_str(json);
        let parsed = frame
            .arena
            .alloc_try_with(|| DeserializeFrameJson(frame).deserialize(&mut deserializer))?;
        deserializer.end()?;

        self.entries.push_front((json, parsed));
        Ok(self.entries.front().unwrap().1)
    }
}

/// A path for `json_extract`, `->` and `->>`.
///
/// Like the JavaScript implementation, this does not implement SQLite's JSON path syntax exactly.
/// Instead, paths are split on `.` and each component is used as an object key (or array index, if
/// it is a valid index).
#[derive(Clone, Copy)]
pub struct JsonPath<'p> {
    /// Remaining path components, not yet split.
    remaining: Option<&'p str>,
    /// Whether `remaining` is a single component that must not be split on `.`.
    single_component: bool,
}

impl<'p> JsonPath<'p> {
    /// Parses a path.
    ///
    /// With `fixed_json_extract`, paths not starting with `$` are a single key. Otherwise, paths are
    /// always split on `.`. If the path starts with `$`, the first component is dropped in both
    /// cases (note that this includes paths like `$foo.bar`, which are treated like `$.bar`).
    pub fn parse(source: &'p str, fixed_json_extract: bool) -> Self {
        if source.starts_with('$') {
            Self {
                remaining: source.split_once('.').map(|(_, rest)| rest),
                single_component: false,
            }
        } else {
            Self {
                remaining: Some(source),
                single_component: fixed_json_extract,
            }
        }
    }

    fn next_component(self) -> Option<(&'p str, Self)> {
        let remaining = self.remaining?;
        let (component, rest) = if self.single_component {
            (remaining, None)
        } else {
            match remaining.split_once('.') {
                Some((component, rest)) => (component, Some(rest)),
                None => (remaining, None),
            }
        };

        Some((
            component,
            Self {
                remaining: rest,
                single_component: self.single_component,
            },
        ))
    }

    /// Resolves this path in the parsed JSON document.
    pub fn extract<'a>(self, value: &'a FrameJsonValue<'a>) -> Option<&'a FrameJsonValue<'a>> {
        let mut path = self;
        let mut value = value;

        while let Some((key, next_path)) = path.next_component() {
            path = next_path;

            value = match value {
                FrameJsonValue::Null => return Some(value),
                FrameJsonValue::Bool(_)
                | FrameJsonValue::Integer(_)
                | FrameJsonValue::Float(_)
                | FrameJsonValue::String(_) => return None,
                FrameJsonValue::Array(array) => {
                    let idx = parse_array_index(key)?;
                    array.get(idx)?
                }
                FrameJsonValue::Object(entries) => {
                    &entries
                        .iter()
                        .rev()
                        .find(|(field_key, _)| *field_key == key)?
                        .1
                }
            };
        }

        Some(value)
    }
}

/// Parses a string as a JavaScript array index (a canonical, non-negative integer below 2^32 - 1).
fn parse_array_index(key: &str) -> Option<usize> {
    if key.is_empty() || (key.len() > 1 && key.starts_with('0')) {
        return None;
    }
    if !key.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }

    let index: u32 = key.parse().ok()?;
    (index != u32::MAX).then_some(index as usize)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum JsonExtractOperator {
    /// `json_extract(json, path)`: Like `->>`, but the path must start with `$`.
    Function,
    /// `json -> path`, returning JSON text.
    ExtractJson,
    /// `json ->> path`, returning SQLite values.
    ExtractSql,
}

impl JsonExtractOperator {
    fn name(self) -> &'static str {
        match self {
            JsonExtractOperator::Function => "json_extract",
            JsonExtractOperator::ExtractJson => "->",
            JsonExtractOperator::ExtractSql => "->>",
        }
    }

    pub fn evaluate<'a>(
        self,
        json: SqliteValue<'a>,
        path: SqliteValue<'a>,
        frame: &Frame<'a>,
    ) -> ScalarFunctionResult<'a> {
        let arena = frame.arena;
        let (Some(json), Some(path)) = (cast_as_text(json, arena), cast_as_text(path, arena))
        else {
            return Ok(SqliteValue::null());
        };

        if self == JsonExtractOperator::Function && !path.starts_with('$') {
            return Err(EvaluationError::Other("JSON path must start with $."));
        }

        let fixed = frame.compatibility.fixed_json_extract;
        let return_json_text = matches!(self, JsonExtractOperator::ExtractJson);

        let document = frame.lookup_or_parse_json(json)?;
        if matches!(document, FrameJsonValue::Null) {
            // The JavaScript implementation returns NULL for null documents regardless of the path.
            return Ok(SqliteValue::null());
        }

        let Some(value) = JsonPath::parse(path, fixed).extract(document) else {
            return Ok(SqliteValue::null());
        };

        Ok(match value {
            FrameJsonValue::Null => {
                // -> returns JSON text and should represent null as "null". All others return a
                // scalar SQLite value and should return NULL. A previous TypeScript implementation
                // had it the other way around, we inherit that option.
                let stringify = match return_json_text {
                    true => fixed,
                    false => !fixed,
                };

                if stringify {
                    SqliteValue::Text("null")
                } else {
                    SqliteValue::null()
                }
            }
            FrameJsonValue::Bool(b) => {
                if return_json_text {
                    // Optimization for the general _ case below to avoid allocating
                    SqliteValue::Text(if *b { "true" } else { "false" })
                } else {
                    SqliteValue::from(*b)
                }
            }
            FrameJsonValue::Integer(number) if !return_json_text => SqliteValue::Integer(*number),
            FrameJsonValue::Float(f) if !return_json_text => SqliteValue::Float(*f),
            FrameJsonValue::String(s) if !return_json_text => SqliteValue::Text(s),
            _ => {
                // When returning JSON text, or for non-scalar values, we always serialize to JSON.
                SqliteValue::json_text(frame.arena, value)?
            }
        })
    }

    pub fn call<'a>(self, slots: &[Slot], frame: &Frame<'a>) -> ScalarFunctionResult<'a> {
        let [json, path] = arguments(self.name(), slots, frame)?;
        self.evaluate(json, path, frame)
    }
}
