use std::ptr;

use napi::{bindgen_prelude::*, sys};
use powersync_service::sync_plan::SqliteValue;

/// Serializes a [SqliteValue] as a JavaScript value.
#[repr(transparent)]
pub struct SqliteValueToJs<'a>(pub SqliteValue<'a>);

impl<'a> ToNapiValue for SqliteValueToJs<'a> {
    unsafe fn to_napi_value(env: sys::napi_env, val: Self) -> napi::Result<sys::napi_value> {
        match val.0 {
            SqliteValue::Null { is_undefined: _ } => unsafe {
                ToNapiValue::to_napi_value(env, Null)
            },
            SqliteValue::Blob(bytes) => {
                let value = Uint8Array::with_data_copied(bytes);
                unsafe { ToNapiValue::to_napi_value(env, value) }
            }
            SqliteValue::Float(f) => unsafe { ToNapiValue::to_napi_value(env, f) },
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
