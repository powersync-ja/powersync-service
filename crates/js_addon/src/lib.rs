use bson::RawDocument;
use napi::Result;
use napi::bindgen_prelude::*;
use napi_derive::napi;
use powersync_service::PowerSyncService;
use powersync_service::sync_plan::plan::{
    ColumnSource, RowProjection, StreamDataSource, TableProcessor,
};
use powersync_service::sync_plan::sources::bson::{BsonSourceError, SqliteValueFromBson};
use powersync_service::sync_plan::table_pattern::{NameMatcher, TablePattern};
use powersync_service::sync_plan::{
    CompatibilityContext, DeserializeSyncPlan, Frame, ProcessedGroupMember, ProcessorGroup,
    Program, ReplicationEmbedder, TimeValuePrecision,
};

use crate::values::SqliteValueToJs;
use crate::values::js_to_sqlite_value;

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

/// Evaluates a single scalar expression on a source row.
#[napi(catch_unwind)]
pub fn test_evaluate_scalar<'env>(
    env: &'env Env,
    compatibility: &External<CompatibilityContext>,
    expression: String,
    row: Object<'env>,
) -> Result<Unknown<'env>> {
    struct FakeEvaluator;
    impl ReplicationEmbedder for FakeEvaluator {
        type BucketId = ();
        type ParameterId = ();
    }

    // Embed the scalar expression in a bogus data source to evaluate it.
    let expr = DeserializeSyncPlan {
        default_schema: "testing",
    }
    .scalar_expression(&mut serde_json::Deserializer::from_str(&expression))
    .map_err(|e| Error::new(Status::InvalidArg, e))?;

    let source = StreamDataSource {
        processor: TableProcessor {
            source_table: TablePattern {
                connection_tag: String::new(),
                schema: NameMatcher::from_string(String::new()),
                table: NameMatcher::from_string(String::new()),
            },
            filters: vec![],
            parameters: vec![],
            table_valued_functions: vec![],
        },
        projection: RowProjection::Columns(vec![ColumnSource {
            alias: String::new(),
            expr,
        }]),
        output_table_name: None,
    };
    let mut group = ProcessorGroup::<FakeEvaluator>::default();
    group.include_data((), &source);
    let ProcessedGroupMember::Data(data) = &group.processors[0] else {
        panic!("Expected data source")
    };
    let first_output_slot = match &data.projection.columns {
        RowProjection::Columns(columns) => columns[0].slot,
        _ => panic!("Expected one output"),
    };

    // Set up a fake evaluator to be able to include binary outputs, which would be filtered when
    // evaluting to JSON.
    let allocator = bumpalo::Bump::new();
    let mut program = Program::new(
        Frame::new(
            &allocator,
            compatibility,
            group.num_input_slots,
            group.num_internal_slots,
        ),
        group.max_table_valued_functions,
    );
    program.start(&data.common.instructions);

    for (column_name, slot) in &group.input_columns {
        let key = group.interner.resolve(*column_name).unwrap();
        if let Some(value) = row.get::<Unknown<'env>>(key)? {
            let value = js_to_sqlite_value(key, value, &program.frame.arena)?;
            program.frame[*slot] = value;
        }
    }

    if program
        .next_match()
        .map_err(|e| Error::new(Status::Unknown, e))?
    {
        SqliteValueToJs(program.frame[first_output_slot]).into_unknown(env)
    } else {
        Null.into_unknown(env)
    }
}
