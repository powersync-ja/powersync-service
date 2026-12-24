import { storage, updateSyncRulesFromYaml } from '@powersync/service-core';
import { bucketRequest, compactActive, test_utils } from '@powersync/service-core-tests';
import { readFile } from 'node:fs/promises';
import { describe, expect, test } from 'vitest';
import { POSTGRES_STORAGE_FACTORY, TEST_STORAGE_VERSIONS } from './util.js';

describe.each(TEST_STORAGE_VERSIONS)('optional checksum index - storage v%i', (storageVersion) => {
  test('preserves checksums through index creation, compaction and removal', async () => {
    await using factory = await POSTGRES_STORAGE_FACTORY.factory();
    const { db } = factory;
    const indexState = () =>
      db.sql`
        SELECT
          pg_get_indexdef(indexrelid) AS definition,
          indisvalid AS valid
        FROM
          pg_index
        WHERE
          indexrelid = to_regclass('powersync.bucket_data_checksum_index')
      `.first<{ definition: string; valid: boolean }>();
    const addIndex = await readFile(
      new URL('../../maintenance/add-bucket-data-checksum-index.sql', import.meta.url),
      'utf8'
    );
    const removeIndex = await readFile(
      new URL('../../maintenance/remove-bucket-data-checksum-index.sql', import.meta.url),
      'utf8'
    );
    expect(await indexState()).toBeUndefined();

    const syncRules = await factory.updateSyncRules(
      updateSyncRulesFromYaml(
        /* yaml */ `
          # sync config fixture.
          config:
            edition: 3
          streams:
            global:
              query: SELECT id, value FROM test
        `,
        { storageVersion }
      )
    );
    const bucketStorage = factory.getInstance(syncRules);
    const request = bucketRequest(syncRules.syncConfigContent[0], 'global|0[]');

    const checkpoint = await (async () => {
      await using writer = await bucketStorage.createWriter(test_utils.BATCH_OPTIONS);
      const sourceTable = await test_utils.resolveTestTable(writer, 'test', ['id'], POSTGRES_STORAGE_FACTORY);
      await writer.markAllSnapshotDone('1/1');
      await writer.save({
        sourceTable,
        tag: storage.SaveOperationTag.INSERT,
        after: { id: 'untouched', value: 0 },
        afterReplicaId: test_utils.rid('untouched')
      });
      await writer.save({
        sourceTable,
        tag: storage.SaveOperationTag.INSERT,
        after: { id: 'row', value: 1 },
        afterReplicaId: test_utils.rid('row')
      });
      await writer.save({
        sourceTable,
        tag: storage.SaveOperationTag.UPDATE,
        after: { id: 'row', value: 2 },
        afterReplicaId: test_utils.rid('row')
      });
      await writer.commit('1/1');
      await writer.flush();
      return test_utils.testCheckpoint(writer.last_flushed_op!);
    })();

    const getChecksums = async () => {
      bucketStorage.clearChecksumCache();
      return bucketStorage.getChecksums(checkpoint, [request]);
    };
    const before = await getChecksums();
    expect(before.size).toBe(1);
    try {
      await db.lockConnection((connection) => connection.query(addIndex));
      expect(await indexState()).toEqual({
        definition:
          'CREATE INDEX bucket_data_checksum_index ON powersync.bucket_data USING btree (group_id, bucket_name, op_id) INCLUDE (checksum, op)',
        valid: true
      });
      expect(await getChecksums()).toEqual(before);
      await compactActive(factory, {
        compactBuckets: [request.bucket],
        minBucketChanges: 1,
        minChangeRatio: 0
      });
      const compacted = await test_utils.getSingleBatchItem(bucketStorage.getBucketDataBatch(checkpoint, [request]));
      expect(compacted.chunkData.data.map((op) => op.op)).toEqual(['PUT', 'MOVE', 'PUT']);
      expect(await getChecksums()).toEqual(before);
    } finally {
      await db.lockConnection((connection) => connection.query(removeIndex));
    }
    expect(await indexState()).toBeUndefined();
    expect(await getChecksums()).toEqual(before);
  });
});
