import { ReplicationAssertionError } from '@powersync/lib-services-framework';
import { RustAddon } from '@powersync/service-core';
import { HydratedSyncConfig, RustInputBatchBuilder, RustRowEvaluator } from '@powersync/service-sync-rules';
import { MAX_ROW_SIZE } from '../MongoBucketBatchShared.js';
import { RecordOperation } from '../OperationBatch.js';

export interface RustEvaluatorOptions {
  addon: typeof RustAddon;
  /** Whether using the Rust evaluator is forced, meaning that we should reject inputs not supported by Rust.  */
  force: boolean;
}

/** Result for documents that didn't produce any rows, parameters or errors. */
const EMPTY_RESULT = {
  rows: [],
  parameters: [],
  errors: []
} as const;

export class MongoRustEvaluator {
  readonly #eval: RustRowEvaluator;

  constructor(
    readonly options: RustEvaluatorOptions,
    readonly syncConfig: HydratedSyncConfig
  ) {
    this.#eval = new RustRowEvaluator(options.addon, syncConfig.compatibility, MAX_ROW_SIZE);
  }

  /**
   * Evaluates all undecoded operations without a result on a background thread, storing outputs in
   * {@link RecordOperation.rustResult}.
   */
  async evaluate(operations: readonly RecordOperation[]): Promise<void> {
    const pending: RecordOperation[] = [];
    for (const op of operations) {
      if (op.undecodedAfter != null && op.rustResult == null) {
        pending.push(op);
      }
    }
    if (pending.length == 0) {
      return;
    }

    const builder = new RustInputBatchBuilder<RecordOperation>(pending.length);
    for (const op of pending) {
      const table = op.record.sourceTable.rustSourceTable;
      if (table == null) {
        // We don't currently support a hybrid Rust/JS implementation
        throw new ReplicationAssertionError(`No Rust source table for ${op.record.sourceTable.qualifiedName}`);
      }
      builder.addBsonDocument(op, table, op.undecodedAfter!);
    }

    for (const { document, rows, parameters, errors } of await this.#eval.evaluateAsync(builder)) {
      document.rustResult = { rows, parameters, errors };
    }

    // Outputs only include documents that produced rows, parameters or errors.
    for (const op of pending) {
      op.rustResult ??= EMPTY_RESULT;
    }
  }
}
