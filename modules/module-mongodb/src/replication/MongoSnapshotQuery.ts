import { mongo } from '@powersync/lib-service-mongodb';
import { ReplicationAssertionError } from '@powersync/lib-services-framework';
import { bson } from '@powersync/service-core';
import { parseDocumentId } from './bufferToSqlite.js';
import { getCursorBatchBytes } from './internal-mongodb-utils.js';

/**
 * Performs a collection snapshot query, chunking by ranges of _id.
 *
 * This may miss some rows if they are modified during the snapshot query.
 * In that case, the change stream replication will pick up those rows afterwards.
 */
export class ChunkedSnapshotQuery implements AsyncDisposable {
  lastKey: any = null;
  private lastCursor: mongo.FindCursor | null = null;
  private collection: mongo.Collection;
  private batchSize: number;
  private readonly filter: mongo.Filter<mongo.Document> | null;
  private readonly upperKey: unknown;
  /**
   * Serialized `{ _id: upperKey }`. Reading a document with this key means the bounded range is complete.
   */
  private readonly upperKeyBuffer: Buffer | null;
  private finished = false;

  public constructor(options: {
    collection: mongo.Collection;
    batchSize: number;
    key?: Uint8Array | null;
    filter?: mongo.Filter<mongo.Document> | null;
    upperKey?: unknown;
  }) {
    this.lastKey = options.key ? bson.deserialize(options.key, { useBigInt64: true })._id : null;
    this.lastCursor = null;
    this.collection = options.collection;
    this.batchSize = options.batchSize;
    this.filter = options.filter ?? null;
    this.upperKey = options.upperKey;
    this.upperKeyBuffer =
      options.upperKey === undefined ? null : Buffer.from(bson.serialize({ _id: options.upperKey }));
  }

  async nextChunk(): Promise<
    { docs: Buffer[]; lastKey: Uint8Array; bytes: number } | { docs: []; lastKey: null; bytes: 0 }
  > {
    if (this.finished) {
      return { docs: [], lastKey: null, bytes: 0 };
    }
    let cursor = this.lastCursor;
    let newCursor = false;
    if (cursor == null || cursor.closed) {
      // This is subtly but importantly different from doing { _id: { $gt: this.lastKey } }.
      // If there are separate BSON types of _id, then the form above only returns documents in the same type,
      // while the $expr form will return all documents with _id greater than the lastKey, matching sort order.
      // Both forms use indexes efficiently.
      // For details, see:
      // https://www.mongodb.com/docs/manual/reference/bson-type-comparison-order/#comparison-sort-order
      // The $literal is necessary to ensure that the lastKey is treated as a literal value, and doesn't attempt
      // any parsing as an operator.
      // Starting in MongoDB 5.0, this filter can use the _id index. Source:
      // https://www.mongodb.com/docs/manual/release-notes/5.0/#general-aggregation-improvements
      const filters: mongo.Filter<mongo.Document>[] = [];
      if (this.filter != null) {
        filters.push(this.filter);
      }
      if (this.lastKey != null) {
        filters.push({ $expr: { $gt: ['$_id', { $literal: this.lastKey }] } });
      }
      if (this.upperKey !== undefined) {
        filters.push({ $expr: { $lte: ['$_id', { $literal: this.upperKey }] } });
      }
      const filter = filters.length > 1 ? { $and: filters } : (filters[0] ?? {});
      cursor = this.collection.find(filter, {
        readConcern: 'majority',
        limit: this.batchSize,
        // batchSize is 1 more than limit to auto-close the cursor.
        // See https://github.com/mongodb/node-mongodb-native/pull/4580
        batchSize: this.batchSize + 1,
        sort: { _id: 1 },
        raw: true,
        // Replication predicates have stable binary semantics independent of a
        // collection's default collation.
        ...(this.filter == null ? {} : { collation: { locale: 'simple' } })
      });
      newCursor = true;
    }
    const hasNext = await cursor.hasNext();
    if (!hasNext) {
      this.lastCursor = null;
      if (newCursor) {
        // We just created a new cursor and it has no results - we have finished the end of the query.
        return { docs: [], lastKey: null, bytes: 0 };
      } else {
        // The cursor may have hit the batch limit - retry
        return this.nextChunk();
      }
    }
    const bytes = getCursorBatchBytes(cursor);
    const docBatch = cursor.readBufferedDocuments() as Buffer[];
    this.lastCursor = cursor;
    if (docBatch.length == 0) {
      throw new ReplicationAssertionError(`MongoDB snapshot query returned an empty batch, but hasNext() was true.`);
    }
    const lastDoc = docBatch[docBatch.length - 1];
    const { id: lastKey, idBuffer } = parseDocumentId(lastDoc);
    this.lastKey = lastKey;
    // The upper bound is the last matching document, so reaching it saves a final query that would return nothing.
    // If its re-serialized type differs from the source bytes, the final query still ends the range.
    if (this.upperKeyBuffer?.equals(idBuffer)) {
      this.finished = true;
    }
    return { docs: docBatch, lastKey: idBuffer, bytes };
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.lastCursor?.close();
  }
}
