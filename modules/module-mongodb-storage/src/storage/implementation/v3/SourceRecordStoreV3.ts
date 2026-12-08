import * as lib_mongo from '@powersync/lib-service-mongodb';
import { mongo } from '@powersync/lib-service-mongodb';
import { Logger } from '@powersync/lib-services-framework';
import { BucketDefinitionMapping, storage } from '@powersync/service-core';
import { EvaluatedParameters, EvaluatedRow, RustParameter, RustRow } from '@powersync/service-sync-rules';
import * as bson from 'bson';
import { retryOnMongoMaxTimeMSExpired } from '../../../utils/util.js';
import { REPLICATION_READ_OPTIONS, REPLICATION_WRITE_OPTIONS } from '../MongoReplicationOptions.js';
import { cacheKey } from '../OperationBatch.js';
import { LoadedSourceRecord, SourceRecordLookupEntry, SourceRecordStore } from '../common/SourceRecordStore.js';
import { VersionedPowerSyncMongoV3 } from './VersionedPowerSyncMongoV3.js';
import { CurrentDataDocumentV3, serializeParameterLookup, SourceTableDocumentV3 } from './models.js';

/**
 * Source-record access for v3/v4 preparation and post-commit cleanup.
 *
 * The loadSizes(), loadDocuments() and loadTruncateBatch() methods are preparation
 * reads: callers must hold the lease's writer mutex and use its shared causal
 * session outside any transaction. These reads always request primary/majority
 * consistency. The lease pipeline advances the session clock from confirmed
 * publications before reads, and overlays pending source-record versions while
 * publication proceeds on a separate session. Pin those versions through reads
 * that overlap commit. Publication never repeats these reads on transaction retry.
 */
export class SourceRecordStoreV3 implements SourceRecordStore {
  constructor(
    private readonly db: VersionedPowerSyncMongoV3,
    private readonly replicationStreamId: number,
    private readonly mapping: BucketDefinitionMapping
  ) {}

  mapEvaluatedBuckets(evaluated: (EvaluatedRow | RustRow)[]): LoadedSourceRecord['buckets'] {
    return evaluated.map((entry) => ({
      definitionId: this.mapping.bucketSourceId('scope' in entry ? entry.scope.source : entry.source),
      bucket: entry.bucket,
      table: entry.table,
      id: entry.id
    }));
  }

  mapParameterLookups(paramEvaluated: (EvaluatedParameters | RustParameter)[]): LoadedSourceRecord['lookups'] {
    return paramEvaluated.map((entry) => {
      if ('inputs' in entry) {
        // Evaluated in Rust, which serializes inputs in the same format as serializeParameterLookup.
        return {
          indexId: this.mapping.parameterLookupId(entry.scope.source),
          lookup: new bson.Binary(entry.inputs)
        };
      }

      return {
        indexId: this.mapping.parameterLookupId(entry.lookup.source),
        lookup: serializeParameterLookup(entry.lookup)
      };
    });
  }

  private createLoadedDocument(
    sourceTableId: bson.ObjectId,
    id: storage.ReplicaId,
    data: bson.Binary | null,
    buckets: CurrentDataDocumentV3['buckets'],
    lookups: CurrentDataDocumentV3['lookups']
  ): LoadedSourceRecord {
    return {
      sourceTableId,
      replicaId: id,
      data,
      buckets: buckets.map((bucket) => ({
        definitionId: bucket.def,
        bucket: bucket.bucket,
        table: bucket.table,
        id: bucket.id
      })),
      lookups: lookups.map((lookup) => ({
        indexId: lookup.i,
        lookup: lookup.l
      })),
      cacheKey: cacheKey(sourceTableId, id)
    };
  }

  async loadSizes(session: mongo.ClientSession, entries: SourceRecordLookupEntry[]): Promise<Map<string, number>> {
    const sizes = new Map<string, number>();
    for (const { sourceTableId, replicaIds } of this.groupEntries(entries)) {
      const filter = {
        _id: { $in: replicaIds as any[] }
      } as unknown as mongo.Filter<CurrentDataDocumentV3>;
      const sizeCursor: mongo.AggregationCursor<CurrentDataDocumentV3 & { size: number }> = this.db
        .sourceRecords(this.replicationStreamId, sourceTableId)
        .aggregate(
          [
            {
              $match: filter
            },
            {
              $project: {
                _id: 1,
                size: { $bsonSize: '$$ROOT' }
              }
            }
          ],
          { session, ...REPLICATION_READ_OPTIONS }
        );
      for await (const doc of sizeCursor.stream()) {
        sizes.set(cacheKey(sourceTableId, doc._id), doc.size);
      }
    }
    return sizes;
  }

  async loadDocuments(
    session: mongo.ClientSession,
    entries: SourceRecordLookupEntry[],
    idsOnly: boolean
  ): Promise<Map<string, LoadedSourceRecord>> {
    const documents = new Map<string, LoadedSourceRecord>();
    const projection = idsOnly ? { _id: 1 } : undefined;
    for (const { sourceTableId, replicaIds } of this.groupEntries(entries)) {
      const filter = {
        _id: { $in: replicaIds as any[] }
      } as unknown as mongo.Filter<CurrentDataDocumentV3>;
      const cursor = this.db.sourceRecords(this.replicationStreamId, sourceTableId).find(filter, {
        session,
        projection,
        ...REPLICATION_READ_OPTIONS
      });
      for await (const doc of cursor.stream()) {
        const loaded = this.createLoadedDocument(
          sourceTableId,
          doc._id,
          idsOnly ? null : doc.data,
          idsOnly ? [] : doc.buckets,
          idsOnly ? [] : doc.lookups
        );
        documents.set(loaded.cacheKey, loaded);
      }
    }
    return documents;
  }

  async loadTruncateBatch(
    session: mongo.ClientSession,
    sourceTableId: bson.ObjectId,
    limit: number
  ): Promise<LoadedSourceRecord[]> {
    const cursor = this.db.sourceRecords(this.replicationStreamId, sourceTableId).find(
      {
        pending_delete: { $exists: false }
      },
      {
        projection: {
          _id: 1,
          buckets: 1,
          lookups: 1
        },
        limit,
        session,
        ...REPLICATION_READ_OPTIONS
      }
    );
    return (await cursor.toArray()).map((doc) =>
      this.createLoadedDocument(sourceTableId, doc._id, null, doc.buckets, doc.lookups)
    );
  }

  async postCommitCleanup(lastCheckpoint: bigint, logger: Logger): Promise<void> {
    // This cleans up soft deletes in source_records collections.
    // Since there may be a lot (100+) of these collections in some cases, we track which
    // ones have dirty deletes in source_tables.

    const dirtySourceTables = await this.db
      .sourceTables(this.replicationStreamId)
      .find(
        {
          latest_pending_delete: { $exists: true }
        },
        {
          projection: { _id: 1, latest_pending_delete: 1 }
        }
      )
      .toArray();

    let deletedCount = 0;
    const sourceTableUpdates: mongo.AnyBulkWriteOperation<SourceTableDocumentV3>[] = [];
    for (const sourceTable of dirtySourceTables) {
      const collection = this.db.sourceRecords(this.replicationStreamId, sourceTable._id);
      const result = await this.deletePendingDeletes(collection, sourceTable._id, lastCheckpoint, logger);
      deletedCount += result.deletedCount;

      if (sourceTable.latest_pending_delete != null && sourceTable.latest_pending_delete <= lastCheckpoint) {
        sourceTableUpdates.push({
          updateOne: {
            filter: {
              _id: sourceTable._id,
              // If the source table received more writes in the meantime, this will filter it out
              latest_pending_delete: sourceTable.latest_pending_delete
            },
            update: {
              $unset: {
                latest_pending_delete: 1
              }
            }
          }
        });
      }
    }

    if (sourceTableUpdates.length > 0) {
      await this.db
        .sourceTables(this.replicationStreamId)
        .bulkWrite(sourceTableUpdates, { ordered: false, ...REPLICATION_WRITE_OPTIONS });
    }
    if (deletedCount > 0) {
      logger.info(`Cleaned up ${deletedCount} pending delete current_data records for checkpoint ${lastCheckpoint}`);
    }
  }

  private async deletePendingDeletes(
    collection: mongo.Collection<CurrentDataDocumentV3>,
    sourceTableId: bson.ObjectId,
    lastCheckpoint: bigint,
    logger: Logger
  ) {
    // A previous owner's in-flight cleanup must commute with a new
    // publisher: live upserts clear pending_delete and never match.
    return retryOnMongoMaxTimeMSExpired(
      () =>
        collection.deleteMany(
          {
            pending_delete: { $exists: true, $lte: lastCheckpoint }
          },
          {
            maxTimeMS: lib_mongo.db.MONGO_CLEAR_OPERATION_TIMEOUT_MS,
            ...REPLICATION_WRITE_OPTIONS
          }
        ),
      {
        retryDelayMs: lib_mongo.db.MONGO_OPERATION_TIMEOUT_MS / 5,
        onRetry: (n: number) => {
          logger.warn(`Cleared batch ${n} of pending deletes for source table ${sourceTableId}, continuing...`);
        }
      }
    );
  }

  /** Group table IDs by value and deduplicate replica IDs, preserving first-seen order. */
  private groupEntries(
    entries: SourceRecordLookupEntry[]
  ): { sourceTableId: bson.ObjectId; replicaIds: storage.ReplicaId[] }[] {
    const grouped = new Map<string, { sourceTableId: bson.ObjectId; replicas: Map<string, storage.ReplicaId> }>();
    for (const entry of entries) {
      const key = entry.sourceTableId.toHexString();
      let group = grouped.get(key);
      if (group == null) {
        group = { sourceTableId: entry.sourceTableId, replicas: new Map() };
        grouped.set(key, group);
      }
      group.replicas.set(cacheKey(entry.sourceTableId, entry.replicaId), entry.replicaId);
    }
    return [...grouped.values()].map(({ sourceTableId, replicas }) => ({
      sourceTableId,
      replicaIds: [...replicas.values()]
    }));
  }
}
