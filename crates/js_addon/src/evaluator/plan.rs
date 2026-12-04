use std::sync::Arc;

use napi::bindgen_prelude::*;
use napi_derive::napi;
use powersync_service::sync_plan::{
    DeserializeSyncPlan, ProcessorGroup, SourceTableRef,
    plan::{StreamDataSource, StreamParameterIndexLookupCreator},
};

use crate::evaluator::task::JavaScriptEmbedder;

/// A source table that documents of a block can belong to, along with the processors to evaluate
/// for rows in that table.
#[derive(Debug)]
pub struct ResolvedSourceTable {
    pub connection_tag: String,
    pub schema: String,
    pub name: String,
    /// The elements matching this table.
    ///
    /// Groups can be shared between tables (e.g. for tables matched by the same wildcard patterns).
    pub group: Arc<ProcessorGroup<JavaScriptEmbedder>>,
}

impl ResolvedSourceTable {
    pub fn as_ref(&self) -> SourceTableRef<'_> {
        SourceTableRef {
            connection_tag: &self.connection_tag,
            schema: &self.schema,
            name: &self.name,
        }
    }
}

/// Identification for a hydrated bucket.
#[derive(Debug)]
pub struct BucketElementId {
    /// The index of this element, used to identify it in outputs.
    pub index: u32,
    /// Bucket name prefixes of this source.
    ///
    /// A stream data source can be part of multiple streams, so it might replicate into multiple
    /// buckets. We emit an evaluated row per prefix, with [RowColumn::Prefix] being the index into
    /// this list.
    pub prefixes: Vec<String>,
}

/// Identification for a hydrated parameter scope.
#[derive(Debug)]
pub struct ParameterElementId {
    /// The index of this element, used to identify it in outputs.
    pub index: u32,
    /// The first value of serialized lookups (`ParameterLookupScope.lookupName` in TypeScript).
    pub lookup_name: String,
    /// The second value of serialized lookups (`ParameterLookupScope.queryId` in TypeScript).
    pub query_id: String,
}

#[napi]
pub enum RowProcessor {
    Data {
        prefixes: Vec<String>,
        index: u32,
        source: ExternalRef<StreamDataSource>,
    },
    Parameter {
        lookup_name: String,
        query_id: String,
        index: u32,
        source: ExternalRef<StreamParameterIndexLookupCreator>,
    },
}

#[napi]
pub fn prepare_processor_group(
    elements: Vec<RowProcessor>,
) -> Result<External<Arc<ProcessorGroup<JavaScriptEmbedder>>>> {
    let mut group = ProcessorGroup::default();

    for element in elements {
        match element {
            RowProcessor::Data {
                prefixes,
                index,
                source,
            } => group.include_data(BucketElementId { prefixes, index }, &source),
            RowProcessor::Parameter {
                lookup_name,
                query_id,
                index,
                source,
            } => group.include_parameter(
                ParameterElementId {
                    index,
                    lookup_name,
                    query_id,
                },
                &source,
            ),
        }
    }
    Ok(External::new(Arc::new(group)))
}

#[napi]
pub fn prepare_table(
    connection_tag: String,
    schema: String,
    name: String,
    group: &External<Arc<ProcessorGroup<JavaScriptEmbedder>>>,
) -> Result<External<Arc<ResolvedSourceTable>>> {
    Ok(External::new(Arc::new(ResolvedSourceTable {
        connection_tag,
        schema,
        name,
        group: Arc::clone(group),
    })))
}

#[napi]
pub fn deserialize_stream_data_source(
    default_schema: String,
    json: String,
) -> Result<External<StreamDataSource>> {
    let deserializer = DeserializeSyncPlan {
        default_schema: &default_schema,
    };
    let source = deserializer.data_source(&mut serde_json::Deserializer::from_str(&json))?;

    Ok(External::new(source))
}

#[napi]
pub fn deserialize_stream_parameter_lookup_creator(
    default_schema: String,
    json: String,
) -> Result<External<StreamParameterIndexLookupCreator>> {
    let deserializer = DeserializeSyncPlan {
        default_schema: &default_schema,
    };
    let source = deserializer.parameter_source(&mut serde_json::Deserializer::from_str(&json))?;

    Ok(External::new(source))
}
