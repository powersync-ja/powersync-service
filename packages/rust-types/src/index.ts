import { existsSync, realpathSync } from 'node:fs';
import { createRequire } from 'node:module';
import path from 'node:path';
import type { Logger } from 'winston';

const require = createRequire(import.meta.url);
const externalAddons = new Map<string, typeof RustAddon>();

/**
 * Loads the PowerSync Service Node addon from the given `.node` file.
 */
export function loadRustAddon(addonPath: string): typeof RustAddon {
  const resolved = path.resolve(addonPath);
  try {
    return require(resolved) as typeof RustAddon;
  } catch (error) {
    // Strict standalone executables cannot resolve external modules via require().
    // The explicitly configured native addon can still be loaded by the native loader.
    if (
      !process.versions.bun ||
      (error as NodeJS.ErrnoException).code !== 'MODULE_NOT_FOUND' ||
      path.extname(resolved) !== '.node' ||
      !existsSync(resolved)
    ) {
      throw error;
    }

    const canonicalPath = realpathSync(resolved);
    let addon = externalAddons.get(canonicalPath);
    if (!addon) {
      const nativeModule = { exports: {} };
      process.dlopen(nativeModule, canonicalPath);
      addon = nativeModule.exports as typeof RustAddon;
      externalAddons.set(canonicalPath, addon);
    }
    return addon;
  }
}

/**
 * Exports of the PowerSync Service Node addon.
 *
 * These are written by hand and need to be kept in sync with the `#[napi]` exports of the addon entrypoint, see
 * `crates/open_edition_js_entrypoint`.
 */
export declare namespace RustAddon {
  function initializeRust(options: RustInitializationOptions): InitializedRustModule;

  function compatibilityOptions(
    isoTimestamps: boolean,
    fixedJsonExtract: boolean,
    customPostgresTypes: boolean,
    fixedBooleansInJson: boolean,
    timeValuePrecision?: string
  ): RustCompatibilityOptions;

  function testDecodeBson(buffer: Uint8Array, compatibility: RustCompatibilityOptions): Record<string, unknown>;

  type RowProcessor =
    | { type: 'Data'; prefixes: string[]; index: number; source: RustStreamDataSource }
    | {
        type: 'Parameter';
        lookupName: string;
        queryId: string;
        index: number;
        source: RustParameterIndexLookupCreator;
      };

  /**
   * Creates an optimized evaluator for the given data and parameter sources.
   *
   * There is some setup cost, this should be cached.
   */
  function prepareProcessorGroup(elements: RowProcessor[]): RustProcessorGroup;

  function prepareTable(
    connectionTag: string,
    schema: string,
    name: string,
    group: RustProcessorGroup
  ): RustSourceTable;

  function deserializeStreamDataSource(defaultSchema: string, json: string): RustStreamDataSource;
  function deserializeStreamParameterLookupCreator(
    defaultSchema: string,
    json: string
  ): RustParameterIndexLookupCreator;

  interface RustInitializationOptions {
    /**
     * The winston logger to forward Rust log events to.
     */
    logger: Logger;
  }

  /**
   * An opaque handle to the initialized service.
   *
   * We use externals in napi-rs, https://napi.rs/docs/concepts/external
   */
  class InitializedRustModule {
    private constructor();

    readonly '': {
      readonly '': unique symbol;
    };
  }

  class RustCompatibilityOptions {
    private constructor();
    #private;
  }

  class RustStreamDataSource {
    private constructor();
    #private;
  }

  class RustProcessorGroup {
    private constructor();
    #private;
  }

  class RustParameterIndexLookupCreator {
    private constructor();
    #private;
  }

  class RustSourceTable {
    private constructor();
    #private;
  }

  class Evaluator {
    constructor(context: RustCompatibilityOptions, maxRowSize: number);
    #private;

    /** Evaluates a batch of rows synchronously, mostly used for testing. */
    evaluateSync(batch: InputBatch): SerializedOutputs;

    /**
     * Evaluates a batch of rows on a libuv background thread.
     *
     * Note that there is some synchronous overhead for the call, and to post results.
     */
    evaluateAsync(batch: InputBatch): Promise<SerializedOutputs>;
  }

  interface InputBatch {
    tables: RustSourceTable[];
    buffers: Uint8Array[];
    /**
     * Each input row, encoded as a `[bufferIndex, offset, length, tableIndex]` tuple.
     *
     * `this.buffers[bufferIndex].sublist(offset, length)` contains source data as BSON, `this.tables[tableIndex]`
     * contains the source table.
     */
    documents: Uint32Array;
  }

  /**
   * Processed rows.
   *
   * Encoded rows and errors are guaranteed to be sorted by their document index.
   */
  interface SerializedOutputs {
    /**
     * Buffer from which bucket names and serialized JSON rows can be read.
     */
    buffer: Buffer;
    /**
     * Encoded row data. Each row is encoded with 12 array entries:
     *
     * 1. The source document (as a logical index into {@link InputBatch.documents}).
     * 2. The {@link RowProcessor.index} producing the row.
     * 3. The bucket prefix, as an index into {@link RowProcessor.prefixes}.
     * 4. Start index in {@link SerializedOutputs.buffer} for the bucket name (including the prefix).
     * 5. Bucket name end index (exclusive).
     * 6. Start index of table name.
     * 7. End index (exclusive) of table name.
     * 8. Start index of `id` column.
     * 9. End index (exclusive) of `id` column.
     * 10. Start index of JSON-serialized data.
     * 11. End index of data (exclusive).
     * 12. u32 Checksum.
     */
    encodedRows: Uint32Array;
    lookups: EvaluatedLookup[];
    errors: RowError[];
  }

  interface EvaluatedLookup {
    document: number;
    element: number;
    /** Start index in {@link SerializedOutputs.buffer} of the lookup inputs, serialized as BSON `{l: [...inputs]}`. */
    inputsStart: number;
    /** End index (exclusive) of the serialized lookup inputs. */
    inputsEnd: number;
    /** For each output row of the lookup, the evaluated output values in order. */
    outputs: (string | number | bigint)[][];
  }

  interface RowError {
    /**
     * The document (as a logical index into {@link InputBatch.documents}) for which the error has occured.
     */
    document: number;
    /**
     * When set, the {@link RowProcessor.index} of the element causing an error.
     *
     * When undefined, decoding the row itself caused the error.
     */
    element?: number;
    message: string;
  }
}
