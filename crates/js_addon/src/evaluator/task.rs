use std::sync::Arc;

use bson::serialize_to_buffer;
use napi::Result;
use powersync_service::sync_plan::{
    BucketDataIterator, CompatibilityContext, Evaluator, Parameter, ParameterLookupIterator,
    ProcessedGroupMember, ReplicationEmbedder, cast,
};
use serde::Serialize;
use sha2::{Digest, Sha256};
use smallvec::SmallVec;

use crate::{
    evaluator::{
        format::{EvaluatedLookup, InputBatch, InputDocument, SerializedOutputs},
        plan::{BucketElementId, ParameterElementId},
    },
    values::OwnedParameterValue,
};

#[derive(Debug)]
pub struct JavaScriptEmbedder {
    compatibility: Arc<CompatibilityContext>,
    max_row_size: usize,
    /// Scratch buffer for serialized bucket parameters of a row.
    bucket_parameters: Vec<u8>,
    /// Sizes of the last [SerializedOutputs] we've returned, used to pre-allocate buffers for the
    /// next batch.
    last_output_sizes: OutputSizeHint,
}

/// Lengths of the output vectors of a previous batch.
///
/// Since batches tend to have similar sizes, reserving these upfront avoids repeatedly growing
/// (and copying) the output buffers while serializing a batch.
#[derive(Debug, Default, Clone, Copy)]
struct OutputSizeHint {
    buffer: usize,
    encoded_rows: usize,
}

impl OutputSizeHint {
    /// The maximum amount of bytes we eagerly allocate based on previous batches.
    const MAX_EAGER_BYTES: usize = 8 * 1024 * 1024;

    fn of(outputs: &SerializedOutputs) -> Self {
        Self {
            buffer: outputs.buffer.len(),
            encoded_rows: outputs.encoded_rows.len(),
        }
    }

    fn allocate(self) -> SerializedOutputs {
        const ROW_SIZE: usize = size_of::<u32>();

        let mut buffer = self.buffer;
        let mut encoded_rows = self.encoded_rows;
        let total = buffer.saturating_add(encoded_rows.saturating_mul(ROW_SIZE));
        if total > Self::MAX_EAGER_BYTES {
            // Scale both down proportionally to stay within bounds.
            let scale = Self::MAX_EAGER_BYTES as f64 / total as f64;
            buffer = (buffer as f64 * scale) as usize;
            encoded_rows = (encoded_rows as f64 * scale) as usize;
        }

        SerializedOutputs {
            buffer: Vec::with_capacity(buffer),
            encoded_rows: Vec::with_capacity(encoded_rows),
            ..Default::default()
        }
    }
}

impl ReplicationEmbedder for JavaScriptEmbedder {
    type BucketId = BucketElementId;
    type ParameterId = ParameterElementId;
}

impl JavaScriptEmbedder {
    pub fn new(compatibility: Arc<CompatibilityContext>, max_row_size: usize) -> Self {
        Self {
            compatibility,
            max_row_size,
            bucket_parameters: Default::default(),
            last_output_sizes: Default::default(),
        }
    }

    pub fn process_batch(&mut self, batch: InputBatch) -> Result<SerializedOutputs> {
        let mut evaluator = Evaluator::new(self.compatibility.clone());
        let mut outputs = self.last_output_sizes.allocate();

        for (i, document) in batch.documents().enumerate() {
            let input_offset = i as u32;
            let InputDocument { table, bson } = document?;

            let mut eval = match evaluator
                .evaluate(table.as_ref(), &table.group)
                .push_bson(bson)
            {
                Ok(eval) => eval,
                Err(e) => {
                    outputs.error(input_offset, None, e.to_string());
                    continue;
                }
            };

            for member in eval.matching_members() {
                match member {
                    ProcessedGroupMember::Data(data) => {
                        self.process_data(&mut outputs, input_offset, eval.process_data(data));
                    }
                    ProcessedGroupMember::Parameter(parameter) => {
                        self.process_parameter(
                            &mut outputs,
                            input_offset,
                            eval.process_parameters(parameter),
                        );
                    }
                }
            }
        }

        self.last_output_sizes = OutputSizeHint::of(&outputs);
        Ok(outputs)
    }

    fn process_data(
        &mut self,
        outputs: &mut SerializedOutputs,
        document: u32,
        mut iterator: BucketDataIterator<'_, '_, Self>,
    ) {
        let element = iterator.source.id.index;
        let arena = iterator.arena();
        let output_table = iterator.table;
        // The output table is the same for all rows of this source, so we only write it once.
        let mut table_range: Option<[u32; 2]> = None;

        while let Some(result) = iterator.next() {
            let row = match result {
                Ok(row) => row,
                Err(e) => {
                    outputs.error(
                        document,
                        Some(element),
                        format!("Error evaluating data for Sync Stream: {e}"),
                    );
                    continue;
                }
            };

            let data_start = outputs.offset();
            let id = {
                let mut serializer = serde_json::Serializer::new(&mut outputs.buffer);
                match row.row.serialize_and_extract_id(&mut serializer) {
                    Ok((_, id)) => cast::id_from_data(id, arena),
                    Err(e) => {
                        outputs.buffer.truncate(data_start as usize);
                        outputs.error(
                            document,
                            Some(element),
                            format!("Error serializing row: {e}"),
                        );
                        continue;
                    }
                }
            };
            let data = [data_start, outputs.offset()];

            let data_size = (data[1] - data[0]) as usize;
            if data_size > self.max_row_size {
                outputs.buffer.truncate(data_start as usize);
                outputs.error(
                    document,
                    Some(element),
                    format!(
                        "Row too large: {data_size} bytes, the maximum size is {} bytes",
                        self.max_row_size
                    ),
                );
                continue;
            }

            let id_range = outputs.push_str(id);
            let table = *table_range.get_or_insert_with(|| outputs.push_str(output_table));

            let checksum = {
                // Must match hashData in service-core/src/util/utils.ts
                let mut hash = Sha256::new();
                hash.update(b"put.");
                hash.update(outputs.range(table));
                hash.update(b".");
                hash.update(id);
                hash.update(b".");
                hash.update(outputs.range(data));
                let digest = hash.finalize();
                u32::from_le_bytes(digest[..4].try_into().unwrap())
            };

            // Bucket parameters are the same for all prefixes, serialize them once.
            let parameters = &mut self.bucket_parameters;
            parameters.clear();
            serde_json::to_writer(&mut *parameters, &row.parameters)
                .expect("serializing parameters to a Vec can't fail");

            for (prefix_index, prefix) in row.bucket.prefixes.iter().enumerate() {
                let bucket_start = outputs.offset();
                outputs.buffer.extend_from_slice(prefix.as_bytes());
                outputs.buffer.extend_from_slice(parameters);
                let bucket_end = outputs.offset();

                outputs.encoded_rows.extend_from_slice(&[
                    document,
                    element,
                    prefix_index as u32,
                    bucket_start,
                    bucket_end,
                    table[0],
                    table[1],
                    id_range[0],
                    id_range[1],
                    data[0],
                    data[1],
                    checksum,
                ]);
            }
        }
    }

    fn process_parameter(
        &mut self,
        outputs: &mut SerializedOutputs,
        document: u32,
        mut iterator: ParameterLookupIterator<'_, '_, Self>,
    ) {
        let source = iterator.source;
        let element = source.id.index;

        // An evaluator can create multiple lookups on the same row (when there's a table-valued
        // function). Like JavaScript, we group outputs by lookup values.
        let mut groups = SmallVec::<[(Values, SmallVec<[Values; 1]>); 1]>::new();

        while let Some(result) = iterator.next() {
            let lookup = match result {
                Ok(lookup) => lookup,
                Err(e) => {
                    outputs.error(
                        document,
                        Some(element),
                        format!("Error evaluating parameter for Sync Stream: {e}"),
                    );
                    continue;
                }
            };

            let row_outputs: Values = lookup.outputs.iter().copied().collect();
            // Typically there's just one lookup, so we can use a linear scan here.
            if let Some((_, group_outputs)) = groups
                .iter_mut()
                .find(|(inputs, _)| inputs.as_slice() == lookup.lookup)
            {
                group_outputs.push(row_outputs);
            } else {
                let inputs = lookup.lookup.iter().copied().collect();
                groups.push((inputs, smallvec::smallvec![row_outputs]));
            }
        }

        for (inputs, group_outputs) in groups {
            // Mirrored after serializeParameterLookup in v3/models.ts, allowing the mongo storage
            // module to skip decoding these bytes again.
            #[derive(Serialize)]
            struct ScopedParameterLookup<'a> {
                l: &'a [Parameter<'a>],
            }

            let lookup_start = outputs.offset();
            serialize_to_buffer(
                &ScopedParameterLookup { l: inputs.as_ref() },
                &mut outputs.buffer,
            )
            .expect("writing BSON is infallible");
            let lookup_end = outputs.offset();

            outputs.lookups.push(EvaluatedLookup {
                document,
                element,
                inputs_start: lookup_start,
                inputs_end: lookup_end,
                outputs: group_outputs
                    .iter()
                    .map(|outputs| {
                        outputs
                            .iter()
                            .map(|p| OwnedParameterValue::from(*p))
                            .collect()
                    })
                    .collect(),
            });
        }
    }
}

type Values<'a> = SmallVec<[Parameter<'a>; 4]>;
