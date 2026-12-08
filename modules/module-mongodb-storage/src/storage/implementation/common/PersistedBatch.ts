import { Logger } from '@powersync/lib-services-framework';
import { InternalOpId, storage } from '@powersync/service-core';
import {
  BucketDefinitionId,
  EvaluatedParameters,
  EvaluatedRow,
  RustParameter,
  RustRow
} from '@powersync/service-sync-rules';
import * as bson from 'bson';
import { MongoIdSequence } from '../MongoIdSequence.js';
import { ReplicationBatchLimits } from '../ReplicationBatchLimits.js';
import { SourceRecordBucketState, SourceRecordLookupState } from './SourceRecordStore.js';

export interface SaveBucketDataOptions {
  op_seq: MongoIdSequence;
  sourceKey: storage.ReplicaId;
  table: storage.SourceTable;
  evaluated: readonly (EvaluatedRow | RustRow)[];
  before_buckets: SourceRecordBucketState[];
}

export interface SaveParameterDataOptions {
  op_seq: MongoIdSequence;
  sourceKey: storage.ReplicaId;
  sourceTable: storage.SourceTable;
  evaluated: readonly (EvaluatedParameters | RustParameter)[];
  existing_lookups: SourceRecordLookupState[];
}

export interface UpsertCurrentDataOptions {
  sourceTableId: bson.ObjectId;
  replicaId: storage.ReplicaId;
  data: bson.Binary | null;
  buckets: SourceRecordBucketState[];
  lookups: SourceRecordLookupState[];
}

export interface PersistedBatchOptions {
  batchLimits?: ReplicationBatchLimits;
  logger?: Logger;
}

/** Operations used by the shared writer; each storage version owns its lifecycle. */
export interface PersistedBatch {
  readonly currentSize: number;
  saveBucketData(options: SaveBucketDataOptions): void;
  saveParameterData(options: SaveParameterDataOptions): void;
  hardDeleteCurrentData(sourceTableId: bson.ObjectId, replicaId: storage.ReplicaId): void;
  softDeleteCurrentData(
    sourceTableId: bson.ObjectId,
    replicaId: storage.ReplicaId,
    checkpointGreaterThan: bigint
  ): void;
  upsertCurrentData(values: UpsertCurrentDataOptions): void;
  shouldFlushTransaction(): boolean;
}

export interface BucketStateUpdate {
  definitionId: BucketDefinitionId | null;
  bucket: string;
  lastOp: InternalOpId;
  incrementCount: number;
  incrementBytes: number;
  incrementChunks: number;
}
