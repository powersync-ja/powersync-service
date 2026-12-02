use thiserror::Error;
use wkb::error::WkbError;

use crate::sync_plan::SqliteValue;

/// An error that occurs while evaluating rows (after decoding them).
#[derive(Error, Debug)]
pub enum EvaluationError<'a> {
    #[error("{name} expects {expected} arguments, got {actual}")]
    ParameterCount {
        name: &'static str,
        expected: usize,
        actual: usize,
    },
    #[error("Expected {name} to be called with a string, got {value}")]
    WrongType {
        name: &'static str,
        value: SqliteValue<'a>,
    },
    #[error("Error parsing JSON")]
    FromJson(#[from] serde_json::Error),

    #[error("Error parsing BSON")]
    FromBson(#[from] bson::error::Error),

    #[error("Invalid UUID")]
    InvalidUuid(#[from] uuid::Error),

    #[error("Invalid WKB format")]
    InvalidGeometry(#[from] WkbError),

    #[error("Could not write WKT: {0}")]
    CouldNotWriteWkt(#[from] wkt::error::Error),

    #[error("{0}")]
    Other(&'static str),
}
