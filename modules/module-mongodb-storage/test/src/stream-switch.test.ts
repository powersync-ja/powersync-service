import { BucketStorageFactory, storage, updateSyncRulesFromYaml } from '@powersync/service-core';
import { getTestStorage, test_utils } from '@powersync/service-core-tests';
import { expect, test } from 'vitest';
import { INITIALIZED_MONGO_STORAGE_FACTORY } from './util.js';

const SYNC_CONFIG = '{ config: { edition: 3 }, streams: { global: { query: SELECT id FROM test } } }';

async function open(factory: BucketStorageFactory, storageVersion: number) {
  const stream = await factory.updateSyncRules(
    updateSyncRulesFromYaml(SYNC_CONFIG, { storageVersion, forceNewReplicationStream: true })
  );
  const bucketStorage = await getTestStorage(factory, stream);
  const writer = await bucketStorage.createWriter(test_utils.BATCH_OPTIONS);
  const sourceTable = await test_utils.resolveTestTable(
    writer,
    'test',
    ['id'],
    INITIALIZED_MONGO_STORAGE_FACTORY,
    stream.replicationStreamId
  );
  return {
    snapshotDone: (lsn: string) => writer.markAllSnapshotDone(lsn),
    async replicate(id: string, lsn: string) {
      await writer.save({
        sourceTable,
        tag: storage.SaveOperationTag.INSERT,
        after: { id },
        afterReplicaId: test_utils.rid(id)
      });
      await writer.commit(lsn);
    },
    [Symbol.asyncDispose]: () => writer[Symbol.asyncDispose]()
  };
}

test.each([2, 4])(
  'clients do not go back in time when a new stream takes over, storage v%s',
  { timeout: 30_000 },
  async (version) => {
    await using factory = await INITIALIZED_MONGO_STORAGE_FACTORY.factory();
    const served = async () => (await (await factory.getActiveSyncConfig())!.storage.getCheckpoint())!.lsn;

    await using current = await open(factory, version);
    await current.snapshotDone('0/1');
    await current.replicate('row1', '0/1');

    // The new stream takes its snapshot at 0/2. Meanwhile the active one replicates on, up to 0/5.
    await using next = await open(factory, version);
    await next.snapshotDone('0/2');
    await current.replicate('row2', '0/5');
    expect(await served()).toBe('0/5');

    await next.replicate('row1', '0/3');
    expect(await served()).toBe('0/5');
  }
);
