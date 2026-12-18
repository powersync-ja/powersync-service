use std::ptr;

use bumpalo::Bump;
use napi::{JsString, bindgen_prelude::*, sys};
use powersync_service::sync_plan::{Parameter, SqliteValue};

/// Converts a JavaScript `SqliteValue` into a [SqliteValue].
///
/// This is only used for testing, a real integration decodes directly from BSON in Rust.
pub fn js_to_sqlite_value<'a>(
    column: &str,
    value: Unknown<'_>,
    arena: &'a Bump,
) -> napi::Result<SqliteValue<'a>> {
    Ok(match value.get_type()? {
        ValueType::Null => SqliteValue::Null {
            is_undefined: false,
        },
        ValueType::String => {
            // Safety: We've checked the type.
            let string = unsafe { value.cast::<JsString>() }?.into_utf8()?;
            SqliteValue::Text(arena.alloc_str(string.as_str()?))
        }
        ValueType::Number => SqliteValue::Float(unsafe { value.cast::<f64>() }?),
        ValueType::BigInt => {
            let (value, lossless) = unsafe { value.cast::<BigInt>() }?.get_i64();
            if !lossless {
                panic!("bigint in column {column} doesn't fit into a 64-bit integer");
            }
            SqliteValue::Integer(value)
        }
        ValueType::Object if value.is_typedarray()? => {
            let bytes = unsafe { value.cast::<Uint8ArraySlice>() }?;
            SqliteValue::Blob(arena.alloc_slice_copy(&bytes))
        }
        other => panic!("Unsupported value of type {other} in column {column}"),
    })
}

/// Serializes a [SqliteValue] as a JavaScript value.
#[repr(transparent)]
pub struct SqliteValueToJs<'a>(pub SqliteValue<'a>);

impl<'a> ToNapiValue for SqliteValueToJs<'a> {
    unsafe fn to_napi_value(env: sys::napi_env, val: Self) -> napi::Result<sys::napi_value> {
        match val.0 {
            SqliteValue::Null { is_undefined: _ } => unsafe { Null::to_napi_value(env, Null) },
            SqliteValue::Blob(bytes) => {
                let value = Uint8Array::with_data_copied(bytes);
                unsafe { Uint8Array::to_napi_value(env, value) }
            }
            SqliteValue::Float(f) => unsafe { f64::to_napi_value(env, f) },
            SqliteValue::Integer(i) => {
                let mut raw_value = ptr::null_mut();
                check_status!(
                    unsafe { sys::napi_create_bigint_int64(env, i, &mut raw_value) },
                    "Failed to get reference value"
                )?;

                Ok(raw_value)
            }
            SqliteValue::Text(s) => unsafe { ToNapiValue::to_napi_value(env, s) },
        }
    }
}

#[derive(Debug)]
pub enum OwnedParameterValue {
    Integer(i64),
    Float(f64),
    Latin1(Latin1String),
    Utf16(Utf16String),
}

impl From<Parameter<'_>> for OwnedParameterValue {
    fn from(value: Parameter<'_>) -> Self {
        match value.as_ref() {
            SqliteValue::Null { is_undefined: _ } | SqliteValue::Blob(_) => {
                panic!("Not a valid parameter")
            }
            SqliteValue::Float(f) => Self::Float(*f),
            SqliteValue::Integer(i) => Self::Integer(*i),
            SqliteValue::Text(s) => {
                if s.is_ascii() {
                    Self::Latin1(s.to_string().into())
                } else {
                    Self::Utf16(s.encode_utf16().collect::<Vec<u16>>().into())
                }
            }
        }
    }
}

impl ToNapiValue for OwnedParameterValue {
    unsafe fn to_napi_value(env: sys::napi_env, val: Self) -> Result<sys::napi_value> {
        match val {
            Self::Integer(i) => {
                let mut raw_value = ptr::null_mut();
                check_status!(
                    unsafe { sys::napi_create_bigint_int64(env, i, &mut raw_value) },
                    "Failed to get reference value"
                )?;
                Ok(raw_value)
            }
            Self::Float(f) => unsafe { f64::to_napi_value(env, f) },
            Self::Latin1(s) => unsafe { Latin1String::to_napi_value(env, s) },
            Self::Utf16(s) => unsafe { Utf16String::to_napi_value(env, s) },
        }
    }
}
