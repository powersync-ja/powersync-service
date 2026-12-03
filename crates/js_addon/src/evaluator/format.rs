use std::sync::Arc;

use napi::{
    Error, Result, Status,
    bindgen_prelude::{ToNapiValue, TypeName, Uint8Array, Uint32Array},
};
use napi_derive::napi;

use crate::{evaluator::plan::ResolvedSourceTable, values::OwnedParameterValue};

/// A batch of rows to proces.
pub struct InputBatch {
    pub tables: Vec<Arc<ResolvedSourceTable>>,
    /// All JavaScript source buffers to process.
    ///
    /// Note that a buffer can hold more than a single row. Each document entry describes an index
    /// into the buffers vec _and_ a subarray slice of that document.
    pub buffers: Vec<Uint8Array>,
    pub documents: Uint32Array,
}

impl InputBatch {
    pub fn documents<'a>(&'a self) -> impl Iterator<Item = Result<InputDocument<'a>>> {
        let (documents, rest) = self.documents.as_chunks::<{ Self::SERIALIZED_WIDTH }>();
        assert!(rest.is_empty(), "Malformed input batch");

        documents.iter().map(|&[buffer, offset, length, table]| {
            let Some(table) = self.tables.get(table as usize) else {
                return Err(Error::new(
                    Status::InvalidArg,
                    "document references unknown table",
                ));
            };

            let buffer = self
                .buffers
                .get(buffer as usize)
                .ok_or_else(|| {
                    Error::new(Status::InvalidArg, "document references unknown buffer")
                })?
                .as_ref();
            let range = offset as usize..(offset as usize).saturating_add(length as usize);
            let Some(bson) = buffer.get(range) else {
                return Err(Error::new(Status::InvalidArg, "document is out of bounds"));
            };

            Ok(InputDocument { table, bson })
        })
    }

    /// The amount of u32 fields making up a document.
    ///
    /// Input documents are serialized as [bufferIndex, startOffset, length, tableIndex].
    pub const SERIALIZED_WIDTH: usize = 4;
}

#[derive(Clone, Copy)]
pub struct InputDocument<'a> {
    pub table: &'a ResolvedSourceTable,
    pub bson: &'a [u8],
}

#[napi(object, object_from_js = false)]
pub struct RowError {
    pub document: u32,
    pub element: Option<u32>,
    pub message: String,
}

// Note that parameter lookups are not currently considered critical for replication performance,
// we can investigate are more efficient representation later.
#[napi(object, object_from_js = false)]
pub struct EvaluatedLookup {
    pub document: u32,
    pub element: u32,
    /// Inputs to the lookup, serialized as a BSON object `{l: [...inputs]}`.
    pub inputs_start: u32,
    pub inputs_end: u32,
    /// Parameter outputs.
    ///
    /// An input row can emit multiple outputs when table-valued functions are involved. Each inner
    /// vec of values
    pub outputs: Vec<Vec<OwnedParameterValue>>,
}

#[derive(Default)]
pub struct SerializedOutputs {
    pub buffer: Vec<u8>,
    pub encoded_rows: Vec<u32>,
    pub lookups: Vec<EvaluatedLookup>,
    pub errors: Vec<RowError>,
}

impl SerializedOutputs {
    pub fn error(&mut self, document: u32, element: Option<u32>, message: String) {
        self.errors.push(RowError {
            document,
            element,
            message,
        });
    }

    pub fn offset(&self) -> u32 {
        u32::try_from(self.buffer.len()).expect("block outputs must not exceed 4GiB")
    }

    pub fn push_str(&mut self, value: &str) -> [u32; 2] {
        let start = self.offset();
        self.buffer.extend_from_slice(value.as_bytes());
        [start, self.offset()]
    }

    pub fn range(&self, range: [u32; 2]) -> &[u8] {
        &self.buffer[range[0] as usize..range[1] as usize]
    }
}

impl TypeName for SerializedOutputs {
    fn type_name() -> &'static str {
        "SerializedOutputs"
    }

    fn value_type() -> napi::ValueType {
        napi::ValueType::Object
    }
}

impl ToNapiValue for SerializedOutputs {
    unsafe fn to_napi_value(env: napi::sys::napi_env, val: Self) -> Result<napi::sys::napi_value> {
        #[napi(object, object_from_js = false)]
        pub struct JavaScriptOutputs {
            pub buffer: Uint8Array,
            pub encoded_rows: Uint32Array,
            pub lookups: Vec<EvaluatedLookup>,
            pub errors: Vec<RowError>,
        }

        unsafe {
            ToNapiValue::to_napi_value(
                env,
                JavaScriptOutputs {
                    buffer: Uint8Array::new(val.buffer),
                    encoded_rows: Uint32Array::new(val.encoded_rows),
                    lookups: val.lookups,
                    errors: val.errors,
                },
            )
        }
    }
}
