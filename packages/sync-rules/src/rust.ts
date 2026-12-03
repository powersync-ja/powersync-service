import type { RustAddon } from '@powersync/service-rust-types';
import { CompatibilityContext } from './compatibility.js';
import { HydratedSyncConfig, MatchingSources } from './HydratedSyncConfig.js';
import { BucketDataScope, ParameterLookupScope } from './HydrationState.js';
import { SourceTableRef } from './SourceTableRef.js';
import { PreparedStreamBucketDataSource } from './sync_plan/evaluator/bucket_data_source.js';
import { PreparedParameterIndexLookupCreator } from './sync_plan/evaluator/parameter_index_lookup_creator.js';
import * as plan from './sync_plan/plan.js';
import { serializeDataSource, serializeParameterSource } from './sync_plan/serialize.js';
import { SqliteParameterValue, SqliteRow } from './types.js';

const rustStreamDataSources = new WeakMap<plan.StreamDataSource, RustAddon.RustStreamDataSource>();
const rustParameterLookupCreators = new WeakMap<
  plan.StreamParameterIndexLookupCreator,
  RustAddon.RustParameterIndexLookupCreator
>();
const rustGroups = new WeakMap<MatchingSources, MatchingRustSources>();

export class MatchingRustSources {
  private constructor(
    private readonly addon: typeof RustAddon,
    readonly prepared: RustAddon.RustProcessorGroup,
    readonly elements: ReadonlyArray<BucketDataScope[] | ParameterLookupScope>
  ) {}

  table({ connectionTag, schema, name }: SourceTableRef): RustSourceTable {
    return {
      handle: this.addon.prepareTable(connectionTag, schema, name, this.prepared),
      sources: this
    };
  }

  static prepare(
    config: HydratedSyncConfig,
    addon: typeof RustAddon,
    sources: MatchingSources
  ): MatchingRustSources | null {
    {
      const existing = rustGroups.get(sources);
      if (existing != null) {
        return existing;
      }
    }

    const processors: RustAddon.RowProcessor[] = [];
    const elements: (BucketDataScope[] | ParameterLookupScope)[] = [];

    // Compiler optimizations allow sharing a variant between streams, which can technically be assigned multiple
    // bucket prefixes. This doesn't seem to happen in practice, but assigning a list of prefixes to each data source
    // matches types more closely.
    const dataVariants = new Map<plan.StreamDataSource, { defaultSchema: string; scopes: BucketDataScope[] }>();
    for (const dataSource of sources.bucketDataSources) {
      if (!(dataSource instanceof PreparedStreamBucketDataSource)) {
        return null;
      }

      const defaultSchema = dataSource.defaultSchema;
      const scope = config.hydrationInput.hydrationState.getBucketSourceScope(dataSource);
      for (const variant of dataSource.source.sources) {
        const existing = dataVariants.get(variant);
        if (existing != null) {
          existing.scopes.push(scope);
        } else {
          dataVariants.set(variant, { defaultSchema, scopes: [scope] });
        }
      }
    }

    for (const [variant, { defaultSchema, scopes }] of dataVariants) {
      let source = rustStreamDataSources.get(variant);
      if (source == null) {
        source = addon.deserializeStreamDataSource(defaultSchema, JSON.stringify(serializeDataSource(variant)));
        rustStreamDataSources.set(variant, source);
      }

      processors.push({
        type: 'Data',
        prefixes: scopes.map((scope) => scope.bucketPrefix),
        index: elements.length,
        source
      });
      elements.push(scopes);
    }

    for (const parameter of sources.parameterLookupSources) {
      if (!(parameter instanceof PreparedParameterIndexLookupCreator)) {
        return null;
      }

      const scope = config.hydrationInput.hydrationState.getParameterIndexLookupScope(parameter);
      let source = rustParameterLookupCreators.get(parameter.source);
      if (source == null) {
        source = addon.deserializeStreamParameterLookupCreator(
          parameter.defaultSchema,
          JSON.stringify(serializeParameterSource(parameter.source))
        );
        rustParameterLookupCreators.set(parameter.source, source);
      }

      processors.push({
        type: 'Parameter',
        lookupName: scope.lookupName,
        queryId: scope.queryId,
        index: elements.length,
        source
      });
      elements.push(scope);
    }

    const rustGroup = addon.prepareProcessorGroup(processors);
    const matching = new MatchingRustSources(addon, rustGroup, elements);
    rustGroups.set(sources, matching);
    return matching;
  }
}

export interface RustSourceTable {
  handle: RustAddon.RustSourceTable;
  sources: MatchingRustSources;
}

export class RustRowEvaluator {
  readonly #inner: RustAddon.Evaluator;

  constructor(addon: typeof RustAddon, context: CompatibilityContext, maxRowSize: number = 15 * 1024 * 1024) {
    this.#inner = new addon.Evaluator(context.toRust(addon), maxRowSize);
  }

  evaluateSync<Doc>(batch: RustInputBatchBuilder<Doc>): Generator<DecodedOutputs<Doc>> {
    const outputs = this.#inner.evaluateSync(batch.build());
    return batch.decodeOutputs(outputs);
  }

  /** Evaluates a batch of documents on a background thread. */
  async evaluateAsync<Doc>(batch: RustInputBatchBuilder<Doc>): Promise<Generator<DecodedOutputs<Doc>>> {
    const outputs = await this.#inner.evaluateAsync(batch.build());
    return batch.decodeOutputs(outputs);
  }
}

/**
 * Prepares a {@link RustAddon.InputBatch} from source objects.
 *
 * To avoid the overhead of napi calls, we evaluate many source documents at once, in a batch. We pass three arrays to
 * Rust: Buffers containing source data (only BSON for MongoDB sources for now), referenced tables, and a u32 buffer
 * encoding source documents (as indices into table and buffer arrays, along with a byte offset and BSON length).
 *
 * Rust also packs outputs into a vector and serializes rows by packing them into a u32 array.
 *
 * This class is a utility to pack high-level source JavaScript objects into the batched format, and to recover outputs
 * as objects after they've been processed in Rust.
 */
export class RustInputBatchBuilder<Doc> implements RustAddon.InputBatch {
  // For more details about the input format, see InputBatch::documents in format.rs
  readonly tables: RustAddon.RustSourceTable[] = [];
  #tableData: RustSourceTable[] = [];
  readonly buffers: Uint8Array[] = [];
  documents: Uint32Array;
  #documentData: Doc[] = [];

  readonly #tableIndices = new Map<RustSourceTable, number>();
  readonly #bufferIndices = new Map<ArrayBufferLike, number>();

  constructor(maxLength: number) {
    // Each document is encoded as a [bufferIndex, offset, length, tableIndex] tuple
    this.documents = new Uint32Array(maxLength * 4);
  }

  build(): RustAddon.InputBatch {
    return {
      tables: this.tables,
      buffers: this.buffers,
      documents: this.documents.subarray(0, this.#documentData.length * 4)
    };
  }

  addBsonDocument(data: Doc, table: RustSourceTable, bson: Uint8Array) {
    let tableIndex = this.#tableIndices.get(table);
    if (tableIndex == null) {
      tableIndex = this.tables.length;
      this.tables.push(table.handle);
      this.#tableData.push(table);
      this.#tableIndices.set(table, tableIndex);
    }

    let bufferIndex = this.#bufferIndices.get(bson.buffer);
    if (bufferIndex == null) {
      bufferIndex = this.buffers.length;
      this.buffers.push(new Uint8Array(bson.buffer));
      this.#bufferIndices.set(bson.buffer, bufferIndex);
    }

    const offset = this.#documentData.length * 4;
    this.#documentData.push(data);
    this.documents[offset] = bufferIndex;
    this.documents[offset + 1] = bson.byteOffset;
    this.documents[offset + 2] = bson.byteLength;
    this.documents[offset + 3] = tableIndex;
  }

  *decodeOutputs(outputs: RustAddon.SerializedOutputs): Generator<DecodedOutputs<Doc>> {
    const { buffer, encodedRows, lookups, errors } = outputs;
    const decoder = new TextDecoder();
    const readString = (start: number, end: number) => decoder.decode(buffer.subarray(start, end));

    const rowCount = encodedRows.length / ROW_WIDTH;
    let rowIndex = 0;
    let lookupIndex = 0;
    let errorIndex = 0;

    while (rowIndex < rowCount || lookupIndex < lookups.length || errorIndex < errors.length) {
      // All arrays are sorted by document index, so the next document to emit is the smallest of the heads.
      const nextRowDocument = rowIndex < rowCount ? encodedRows[rowIndex * ROW_WIDTH] : Infinity;
      const nextLookupDocument = lookupIndex < lookups.length ? lookups[lookupIndex].document : Infinity;
      const nextErrorDocument = errorIndex < errors.length ? errors[errorIndex].document : Infinity;
      const documentIndex = Math.min(nextRowDocument, nextLookupDocument, nextErrorDocument);

      const elements = this.#tableData[this.documents[documentIndex * 4 + 3]].sources.elements;
      const rows: RustRow[] = [];
      const parameters: RustParameter[] = [];
      const documentErrors: RustError[] = [];

      for (; rowIndex < rowCount; rowIndex++) {
        const base = rowIndex * ROW_WIDTH;
        if (encodedRows[base] != documentIndex) {
          break;
        }

        const scopes = elements[encodedRows[base + 1]] as BucketDataScope[];
        rows.push({
          scope: scopes[encodedRows[base + 2]],
          bucket: readString(encodedRows[base + 3], encodedRows[base + 4]),
          table: readString(encodedRows[base + 5], encodedRows[base + 6]),
          id: readString(encodedRows[base + 7], encodedRows[base + 8]),
          row: readString(encodedRows[base + 9], encodedRows[base + 10]),
          checksum: encodedRows[base + 11]
        });
      }

      for (; lookupIndex < lookups.length; lookupIndex++) {
        const lookup = lookups[lookupIndex];
        if (lookup.document != documentIndex) {
          break;
        }

        parameters.push({
          scope: elements[lookup.element] as ParameterLookupScope,
          // Copy here so that we stop referencing the potentially large buffer earlier.
          inputs: new Uint8Array(buffer.subarray(lookup.inputsStart, lookup.inputsEnd)),
          // Rust emits outputs as arrays, match the {'0': values[0], ...} records created by
          // PreparedParameterIndexLookupCreator.evaluateParameterRow.
          outputs: lookup.outputs.map((values) => {
            const record: SqliteRow<SqliteParameterValue> = {};
            for (let i = 0; i < values.length; i++) {
              record[i.toString()] = values[i];
            }
            return record;
          })
        });
      }

      for (; errorIndex < errors.length; errorIndex++) {
        const error = errors[errorIndex];
        if (error.document != documentIndex) {
          break;
        }

        documentErrors.push({
          element: error.element == null ? undefined : elements[error.element],
          message: error.message
        });
      }

      yield { document: this.#documentData[documentIndex], rows, parameters, errors: documentErrors };
    }
  }
}

/** The amount of entries in {@link RustAddon.SerializedOutputs.encodedRows} making up a single row. */
const ROW_WIDTH = 12;

export interface DecodedOutputs<Doc> {
  document: Doc;
  rows: RustRow[];
  parameters: RustParameter[];
  errors: RustError[];
}

/** A row output evaluated from Rust. */
export interface RustRow {
  scope: BucketDataScope;
  /** Bucket name, including the prefix from {@link BucketDataScope} */
  bucket: string;
  /** output table name */
  table: string;
  /** id column in row */
  id: string;
  /** Output row, serialized as JSON. */
  row: string;
  checksum: number;
}

export interface RustParameter {
  scope: ParameterLookupScope;
  /** Inputs to this parameter, serialized as `BSON.serialize({l: [...inputs]})` */
  inputs: Uint8Array;
  outputs: SqliteRow<SqliteParameterValue>[];
}

export interface RustError {
  /** The element causing the error, or undefined if decoding the source document failed. */
  element?: BucketDataScope[] | ParameterLookupScope;
  message: string;
}
