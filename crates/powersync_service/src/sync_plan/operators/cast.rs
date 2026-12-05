use bumpalo::Bump;

use crate::sync_plan::SqliteValue;

/// Extracts and normalizes the ID column from a row (`idFromData` in TypeScript).
///
/// Rows without an `id` column (or with a `NULL` id) get an empty id. That results in a single
/// arbitrary row of the table being synced, which is better than not being able to sync anything.
pub fn id_from_data<'a>(id: SqliteValue<'a>, arena: &'a Bump) -> &'a str {
    cast_as_text(id, arena).unwrap_or("")
}

/// Converts a value to text (`castAsText` in TypeScript), returning [None] for `NULL`.
///
/// Numbers are formatted like JavaScript's `toString()`, so `1.0` is `"1"` and `1e21` is
/// `"1e+21"`. Blobs are decoded as UTF-8, replacing invalid sequences like a `TextDecoder`.
pub fn cast_as_text<'a>(value: SqliteValue<'a>, arena: &'a Bump) -> Option<&'a str> {
    Some(match value {
        SqliteValue::Null { is_undefined: _ } => return None,
        SqliteValue::Text(text) => text,
        SqliteValue::Integer(i) => bumpalo::format!(in arena, "{}", i).into_bump_str(),
        SqliteValue::Float(f) => {
            if f.is_nan() {
                "NaN"
            } else if f.is_infinite() {
                if f > 0.0 { "Infinity" } else { "-Infinity" }
            } else {
                arena.alloc_str(ryu_js::Buffer::new().format_finite(f))
            }
        }
        SqliteValue::Blob(blob) => match String::from_utf8_lossy(blob) {
            std::borrow::Cow::Borrowed(text) => text,
            std::borrow::Cow::Owned(text) => arena.alloc_str(&text),
        },
    })
}
