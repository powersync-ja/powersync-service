use bson::RawDocument;
use napi::Result;
use napi::bindgen_prelude::*;
use napi_derive::napi;
use powersync_service::PowerSyncService;
use powersync_service::sync_plan::CompatibilityContext;
use powersync_service::sync_plan::TimeValuePrecision;
use powersync_service::sync_plan::sources::bson::{BsonSourceError, SqliteValueFromBson};

use crate::values::SqliteValueToJs;

pub mod evaluator;
mod log;
mod values;

#[napi(object)]
pub struct RustInitializationOptions<'a> {
    /// The winston logger object to use.
    pub logger: Object<'a>,
}

pub fn initialize(
    options: RustInitializationOptions,
    embedder_name: &str,
) -> Result<PowerSyncService> {
    log::configure_logger(options.logger)?;

    let service = PowerSyncService::init(embedder_name);
    Ok(service)
}

#[napi(catch_unwind)]
pub fn compatibility_options(
    timestamps_iso8601: bool,
    fixed_json_extract: bool,
    custom_postgres_types: bool,
    fixed_booleans_in_json: bool,
    time_value_precision: Option<String>,
) -> Result<External<CompatibilityContext>> {
    Ok(External::new(CompatibilityContext {
        max_time_value_precision: match time_value_precision.as_deref() {
            None => None,
            Some("seconds") => Some(TimeValuePrecision::Seconds),
            Some("milliseconds") => Some(TimeValuePrecision::Milliseconds),
            Some("microseconds") => Some(TimeValuePrecision::Microseconds),
            Some("nanoseconds") => Some(TimeValuePrecision::Nanoseconds),
            _ => return Err(Error::new(Status::InvalidArg, "Invalid time precision")),
        },
        timestamps_iso8601,
        fixed_json_extract,
        custom_postgres_types,
        fixed_booleans_in_json,
    }))
}

/// Decodes a BSON buffer into a JavaScript object.
///
/// This is only used to test the Rust BSON decoder by comparing it to our existing JavaScript
/// implementation.
#[napi(catch_unwind)]
pub fn test_decode_bson<'env>(
    env: &'env Env,
    buffer: &'env [u8],
    compatibility: &External<CompatibilityContext>,
) -> Result<Object<'env>> {
    fn bson_err(e: bson::error::Error) -> Error {
        Error::new(Status::InvalidArg, e)
    }
    fn value_err(e: BsonSourceError) -> Error {
        Error::new(Status::InvalidArg, e)
    }

    let bson = RawDocument::from_bytes(buffer).map_err(bson_err)?;

    let allocator = bumpalo::Bump::new();
    let decoder = SqliteValueFromBson::new(&allocator, compatibility);

    let mut obj = Object::new(env)?;
    for element in bson {
        let (key, value) = element.map_err(bson_err)?;
        let value = decoder.parse_top_level_value(value).map_err(value_err)?;

        obj.set_named_property(key.as_str(), SqliteValueToJs(value))?;
    }

    Ok(obj)
}
