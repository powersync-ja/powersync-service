import { storage } from '@powersync/service-core';
import { describe, expect, test } from 'vitest';
import { openChangeStreamTestContext } from './change_stream_test_setup.js';
import { INITIALIZED_MONGO_STORAGE_FACTORY } from './util.js';

const factory = INITIALIZED_MONGO_STORAGE_FACTORY.factory;

const INITIAL = `
config:
  edition: 3
streams:
  global:
    query: SELECT _id AS id FROM documents
`;

// Same stream, plus one for another collection.
const NEXT = `${INITIAL}
  other:
    query: SELECT _id AS id FROM pending
`;

/** Rows of `documents` that a client of the active sync config can download at its current checkpoint. */
async function readActive(bucketStorage: storage.BucketStorageFactory, schema: string) {
  const active = (await bucketStorage.getActiveSyncConfig())!;
  const checkpoint = await active.storage.getCheckpoint();
  const parsed = active.content.parsed({ defaultSchema: schema });
  const source = parsed.syncConfigs.flatMap((c) => c.config.bucketDataSources).find((s) => s.uniqueName == 'global|0')!;
  const bucket = parsed.hydrationState.getBucketSourceScope(source).bucketPrefix + '[]';
  const ids = new Set<string>();
  let start = 0n;
  let more = true;
  while (more) {
    more = false;
    for await (const chunk of active.storage.getBucketDataBatch(checkpoint, [{ bucket, source, start }])) {
      if (!('chunkData' in chunk)) continue;
      for (const op of chunk.chunkData.data) if (op.op == 'PUT') ids.add(op.object_id!);
      start = BigInt(chunk.chunkData.next_after);
      more = chunk.chunkData.has_more;
    }
  }
  return {
    config: active.content.sync_rules_content == NEXT ? 'NEXT' : 'INITIAL',
    op: checkpoint.checkpoint,
    rows: ids.size
  };
}

/** Replicate INITIAL, stop, then insert `rows` documents in one source transaction. */
async function stopThenWriteTransaction(rows: number, pendingRows: number) {
  await using context = await openChangeStreamTestContext(factory, { storageVersion: 4 });
  await context.updateSyncRules(INITIAL);
  await context.db.createCollection('documents');
  await context.db
    .collection('pending')
    .insertMany(Array.from({ length: pendingRows }, (_, j) => ({ _id: `p${j}` }) as any));
  await context.replicateSnapshot();
  context.startStreaming();
  await context.getCheckpoint();
  await context.stop();

  const session = context.client.startSession();
  try {
    await session.withTransaction(() =>
      context.db.collection('documents').insertMany(
        Array.from({ length: rows }, (_, i) => ({ _id: String(i) }) as any),
        { session }
      )
    );
  } finally {
    await session.endSession();
  }
}

async function waitForNext(bucketStorage: storage.BucketStorageFactory, schema: string, rows: number) {
  for (let i = 0; i < 2_000; i++) {
    const state = await readActive(bucketStorage, schema);
    if (state.config == 'NEXT' && state.rows == rows) return state;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error('NEXT did not become active');
}

describe('snapshot for a newly deployed sync config while a source transaction is replicated', () => {
  test('does not publish partial source transaction to active sync config', { timeout: 60_000 }, async () => {
    const ROWS = 50;
    await stopThenWriteTransaction(ROWS, 1);

    await using context = await openChangeStreamTestContext(factory, {
      storageVersion: 4,
      doNotClear: true,
      // Save progress every 5 change events, so the transaction is flushed in parts.
      streamOptions: { snapshotChunkLength: 5, streamingProgressIntervalMs: 0 }
    });
    await context.updateSyncRules(NEXT);
    const schema = context.db.databaseName;

    // Delay the snapshot's completion until the streaming writer has saved progress
    // three times inside the source transaction.
    const snapshotMayFinish = Promise.withResolvers<void>();
    const snapshotFinished = Promise.withResolvers<void>();
    let progress = 0;
    let duringSnapshotFinish: Awaited<ReturnType<typeof readActive>> | null = null;
    context.storage!.registerListener({
      batchStarted: (batch) => {
        if (batch.skipExistingRows) {
          // Snapshot writer
          const markTableSnapshotDone = batch.markTableSnapshotDone.bind(batch);
          batch.markTableSnapshotDone = async (tables, lsn) => {
            await snapshotMayFinish.promise;
            return markTableSnapshotDone(tables, lsn);
          };
          const dispose = batch[Symbol.asyncDispose].bind(batch);
          batch[Symbol.asyncDispose] = async () => {
            try {
              duringSnapshotFinish = await readActive(context.factory, schema);
            } finally {
              snapshotFinished.resolve();
              await dispose();
            }
          };
        } else {
          // Streaming writer
          const setResumeLsn = batch.setResumeLsn.bind(batch);
          batch.setResumeLsn = async (lsn) => {
            await setResumeLsn(lsn);
            if (++progress == 3) {
              snapshotMayFinish.resolve();
              await snapshotFinished.promise;
            }
          };
        }
      }
    });

    context.startStreaming();
    await waitForNext(context.factory, schema, ROWS);

    expect(duringSnapshotFinish).not.toBeNull();
    expect([0, ROWS]).toContain(duringSnapshotFinish!.rows);
  });
});
