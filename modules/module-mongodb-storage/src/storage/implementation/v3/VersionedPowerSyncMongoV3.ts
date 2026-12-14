import { mongo } from '@powersync/lib-service-mongodb';
import { BucketDefinitionId, EventDefinitionId, ParameterIndexId } from '@powersync/service-sync-rules';
import { BaseVersionedPowerSyncMongo } from '../common/VersionedPowerSyncMongoBase.js';
import { CommonSourceTableDocument } from '../models.js';
import {
  BucketDataDocumentV3,
  BucketParameterDocumentV3,
  BucketStateDocumentV3,
  CurrentDataDocumentV3,
  CustomCheckpointRequestDocumentV3,
  ObjectStorageDeletionMarker,
  ObjectStorageUsageDocument,
  SourceTableDocumentV3,
  SyncConfigDefinition
} from './models.js';

export const OBJECT_STORAGE_USAGE_COLLECTION = 'object_storage_usage';
export type CustomCheckpointRequestCollectionSpecifier = {
  replicationStreamId: number;
  eventId: EventDefinitionId;
};

export class VersionedPowerSyncMongoV3 extends BaseVersionedPowerSyncMongo {
  constructor(
    upstream: ConstructorParameters<typeof BaseVersionedPowerSyncMongo>[0],
    storageConfig: ConstructorParameters<typeof BaseVersionedPowerSyncMongo>[1]
  ) {
    super(upstream, storageConfig);
  }

  get syncConfigDefinitions() {
    return this.db.collection<SyncConfigDefinition>('sync_config');
  }

  sourceRecords(replicationStreamId: number, sourceTableId: mongo.ObjectId): mongo.Collection<CurrentDataDocumentV3> {
    const collectionName = this.sourceRecordsCollectionName(replicationStreamId, sourceTableId);
    return this.db.collection<CurrentDataDocumentV3>(collectionName);
  }

  async listSourceRecordCollections(replicationStreamId: number): Promise<mongo.Collection<CurrentDataDocumentV3>[]> {
    return this.listCollectionsByPrefix<CurrentDataDocumentV3>(`source_records_${replicationStreamId}_`);
  }

  async initializeSourceRecordsCollection(
    replicationStreamId: number,
    sourceTableId: mongo.ObjectId,
    session?: mongo.ClientSession
  ) {
    await this.sourceRecords(replicationStreamId, sourceTableId).createIndex(
      {
        pending_delete: 1
      },
      {
        partialFilterExpression: { pending_delete: { $exists: true } },
        name: 'pending_delete'
      },
      { session }
    );
  }

  commonSourceTables(replicationStreamId: number): mongo.Collection<CommonSourceTableDocument> {
    return this.sourceTables(replicationStreamId) as any as mongo.Collection<CommonSourceTableDocument>;
  }

  bucketState(replicationStreamId: number): mongo.Collection<BucketStateDocumentV3> {
    return this.db.collection(`bucket_state_${replicationStreamId}`);
  }

  parameterIndex(replicationStreamId: number, indexId: ParameterIndexId): mongo.Collection<BucketParameterDocumentV3> {
    return this.db.collection(`parameter_index_${replicationStreamId}_${indexId}`);
  }

  sourceTables(replicationStreamId: number): mongo.Collection<SourceTableDocumentV3> {
    return this.db.collection<SourceTableDocumentV3>(this.sourceTableCollectionName(replicationStreamId));
  }

  bucketData(replicationStreamId: number, definitionId: BucketDefinitionId): mongo.Collection<BucketDataDocumentV3> {
    return this.db.collection<BucketDataDocumentV3>(`bucket_data_${replicationStreamId}_${definitionId}`);
  }

  pendingObjectStorageDeletes(replicationStreamId: number): mongo.Collection<ObjectStorageDeletionMarker> {
    return this.db.collection<ObjectStorageDeletionMarker>(`pending_object_storage_deletes_${replicationStreamId}`);
  }

  get objectStorageUsage(): mongo.Collection<ObjectStorageUsageDocument> {
    return this.db.collection<ObjectStorageUsageDocument>(OBJECT_STORAGE_USAGE_COLLECTION);
  }

  customCheckpointRequests(options: CustomCheckpointRequestCollectionSpecifier) {
    const collectionName = this.customCheckpointRequestCollectionName(options);
    return this.db.collection<CustomCheckpointRequestDocumentV3>(collectionName);
  }

  async initializeCustomCheckpointRequestsCollection(options: CustomCheckpointRequestCollectionSpecifier) {
    // createIndexes also creates the collection on first use. Callers invoke
    // this lazily before the transaction which writes the first checkpoint.
    await this.customCheckpointRequests(options).createIndexes([
      {
        key: { user_id: 1 },
        name: 'user_unique',
        unique: true
      },
      {
        // Find checkpoint changes over an operation-id range.
        key: { op_id: 1 },
        name: 'op_id'
      },
      {
        // Limit retention scans to temporary client-requested checkpoints.
        key: { checkpoint_requested_at: 1 },
        name: 'checkpoint_requested_at',
        partialFilterExpression: { checkpoint_requested_at: { $exists: true } }
      }
    ]);
  }

  listCustomCheckpointRequestCollections(replicationStreamId: number) {
    return this.upstream.listCustomCheckpointRequestCollections(replicationStreamId);
  }

  listBucketDataCollections(replicationStreamId: number) {
    return this.listCollectionsByPrefix(`bucket_data_${replicationStreamId}_`);
  }

  async listParameterIndexCollections(replicationStreamId: number) {
    const prefix = `parameter_index_${replicationStreamId}_`;
    const collections = await this.listCollectionsByPrefix(prefix);

    return collections.map((collection) => ({
      collection,
      indexId: collection.collectionName.slice(prefix.length)
    }));
  }

  async initializeStreamStorage(replicationStreamId: number) {
    const sourceTables = this.sourceTables(replicationStreamId);
    const bucketState = this.bucketState(replicationStreamId);
    await sourceTables.createIndex(
      {
        connection_id: 1,
        schema_name: 1,
        table_name: 1,
        relation_id: 1
      },
      {
        name: 'source_lookup'
      },
      {}
    );
    await sourceTables.createIndex(
      {
        latest_pending_delete: 1
      },
      {
        partialFilterExpression: { latest_pending_delete: { $exists: true } },
        name: 'latest_pending_delete'
      },
      {}
    );
    await bucketState.createIndex(
      {
        last_op: 1
      },
      { name: 'bucket_updates', unique: true },
      {}
    );
    // V3 workers claim only buckets that have reached their scheduled check
    // time, keeping scheduled scans proportional to pending work.
    await bucketState.createIndex(
      { next_compact_check: 1 },
      {
        name: 'next_compact_check',
        partialFilterExpression: { next_compact_check: { $exists: true } }
      },
      {}
    );
  }

  customCheckpointRequestCollectionName(options: CustomCheckpointRequestCollectionSpecifier) {
    return this.upstream.customCheckpointRequestCollectionName(options);
  }
}
