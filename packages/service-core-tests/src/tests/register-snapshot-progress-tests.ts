import { storage, updateSyncRulesFromYaml } from '@powersync/service-core';
import * as timers from 'node:timers/promises';
import { expect, test } from 'vitest';
import { getTestStorage } from '../test-utils/leased-storage.js';
import * as test_utils from '../test-utils/test-utils-index.js';

/**
 * Snapshot fields of a source table as stored, read without hydration.
 *
 * Hydration never exposes the progress retained on completed tables, so retention is checked against storage directly.
 */
export interface StoredSnapshotProgress {
  snapshotDone: boolean;
  totalEstimatedCount: number | null;
  replicatedCount: number | null;
  lastKey: Uint8Array | null;
}

export interface SnapshotProgressTestOptions {
  readStoredSnapshotProgress(context: {
    factory: storage.BucketStorageFactory;
    bucketStorage: storage.SyncRulesBucketStorage;
    table: storage.SourceTable;
  }): Promise<StoredSnapshotProgress | null>;
}

/**
 * Snapshot progress persisted by `updateTableProgress()`, and its lifecycle around `markTableSnapshotDone()` and
 * activation.
 *
 * The rate calculation itself is covered by the `mergeTableProgress` unit tests in service-core. These tests check
 * that each storage persists and hydrates the merged status.
 *
 * @example
 * ```TypeScript
 *
 * describe('snapshot progress - mongodb', function () {
 *  registerSnapshotProgressTests(MONGO_STORAGE_FACTORY, { readStoredSnapshotProgress });
 * });
 *
 * ```
 */
export function registerSnapshotProgressTests(config: storage.TestStorageConfig, options: SnapshotProgressTestOptions) {
  const generateStorageFactory = config.factory;
  const storageVersion = config.storageVersion;

  async function deploy(factory: Awaited<ReturnType<typeof generateStorageFactory>>) {
    const { stream } = await test_utils.deploySyncRules(
      factory,
      updateSyncRulesFromYaml(
        `
config:
  edition: 3

streams:
  test:
    auto_subscribe: true
    query: SELECT id, description FROM test
`,
        { storageVersion }
      )
    );
    return getTestStorage(factory, stream);
  }

  async function createWriter(factory: Awaited<ReturnType<typeof generateStorageFactory>>) {
    const bucketStorage = await deploy(factory);
    return bucketStorage.createWriter(test_utils.BATCH_OPTIONS);
  }

  async function resolveTable(writer: storage.BucketStorageBatch) {
    const table = await test_utils.resolveTestTable(writer, 'test', ['id'], config);
    expect(table.snapshotComplete).toBe(false);
    return table;
  }

  /**
   * Reads the persisted status back from storage.
   *
   * lastKey is normalized to a Buffer, since storages may hydrate it as a Buffer or a plain Uint8Array.
   */
  async function persistedStatus(writer: storage.BucketStorageBatch, table: storage.SourceTable) {
    const persisted = await writer.getSourceTableStatus(table);
    return normalize(persisted?.snapshotStatus);
  }

  function normalize(status: storage.TableSnapshotStatus | undefined) {
    if (status == null) {
      return status;
    }
    return { ...status, lastKey: status.lastKey == null ? null : Buffer.from(status.lastKey) };
  }

  test('persists observation time and replication rate', async () => {
    await using factory = await generateStorageFactory();
    await using writer = await createWriter(factory);
    const table = await resolveTable(writer);

    // Estimate-only: no observation yet
    const estimated = await writer.updateTableProgress(table, { totalEstimatedCount: 1000 });
    expect(await persistedStatus(writer, estimated)).toEqual({
      totalEstimatedCount: 1000,
      replicatedCount: 0,
      lastKey: null,
      updatedAt: null,
      replicationRate: null
    });

    // First chunk: sets the observation time, no rate yet
    const firstChunk = await writer.updateTableProgress(estimated, {
      replicatedCount: 100,
      lastKey: new Uint8Array([1, 2, 3])
    });
    expect(firstChunk.snapshotStatus?.updatedAt).toBeInstanceOf(Date);
    expect(firstChunk.snapshotStatus?.replicationRate).toBeNull();
    expect(await persistedStatus(writer, firstChunk)).toEqual(normalize(firstChunk.snapshotStatus));

    // Second chunk: the rate becomes measurable. Simulate a 10ms delay to ensure the rate is measurable.
    await timers.setTimeout(10);
    const secondChunk = await writer.updateTableProgress(firstChunk, { replicatedCount: 300 });
    const expectedRate = secondChunk.snapshotStatus!.replicationRate!;
    expect(expectedRate).toBeGreaterThan(0);
    const persisted = await persistedStatus(writer, secondChunk);
    expect(persisted).toEqual({ ...normalize(secondChunk.snapshotStatus), replicationRate: expect.any(Number) });
    // Postgres before 12 returns float8 values with 15 significant digits (extra_float_digits = 0)
    expect(persisted!.replicationRate).toBeCloseTo(expectedRate, 6);
  });

  test('a missing estimate stays not estimated, and unknown stays unknown', async () => {
    await using factory = await generateStorageFactory();
    await using writer = await createWriter(factory);
    const table = await resolveTable(writer);

    const notEstimated = await writer.updateTableProgress(table, { replicatedCount: 10 });
    expect((await persistedStatus(writer, notEstimated))?.totalEstimatedCount).toBeNull();

    const unknown = await writer.updateTableProgress(notEstimated, { totalEstimatedCount: -1 });
    expect((await persistedStatus(writer, unknown))?.totalEstimatedCount).toEqual(-1);
  });

  test('persists counts beyond 32-bit integers', async () => {
    await using factory = await generateStorageFactory();
    await using writer = await createWriter(factory);
    const table = await resolveTable(writer);

    const large = await writer.updateTableProgress(table, {
      totalEstimatedCount: 5_000_000_000,
      replicatedCount: 3_000_000_000
    });
    expect(await persistedStatus(writer, large)).toMatchObject({
      totalEstimatedCount: 5_000_000_000,
      replicatedCount: 3_000_000_000
    });
  });

  const CLOSED: StoredSnapshotProgress = {
    snapshotDone: true,
    totalEstimatedCount: null,
    replicatedCount: null,
    lastKey: null
  };

  async function snapshotTable(writer: storage.BucketStorageBatch) {
    const table = await resolveTable(writer);
    const progressed = await writer.updateTableProgress(table, {
      totalEstimatedCount: 1000,
      replicatedCount: 800,
      lastKey: new Uint8Array([1, 2, 3])
    });
    const [done] = await writer.markTableSnapshotDone([progressed]);
    return { table, done };
  }

  test('retains counts of a completed table while PROCESSING, until activation', async () => {
    await using factory = await generateStorageFactory();
    const bucketStorage = await deploy(factory);
    await using writer = await bucketStorage.createWriter(test_utils.BATCH_OPTIONS);
    const read = (table: storage.SourceTable) =>
      options.readStoredSnapshotProgress({ factory, bucketStorage, table }).then(normalizeStored);

    const { table, done } = await snapshotTable(writer);

    // The resume key is cleared, the counts are retained in storage only
    expect(done.snapshotComplete).toBe(true);
    expect(done.snapshotStatus).toBeUndefined();
    expect(await read(table)).toEqual({
      snapshotDone: true,
      totalEstimatedCount: 1000,
      replicatedCount: 800,
      lastKey: null
    });

    // Reading or re-resolving a completed table never exposes the retained counts
    expect((await writer.getSourceTableStatus(table))?.snapshotStatus).toBeUndefined();
    const reresolved = await test_utils.resolveTestTable(writer, 'test', ['id'], config);
    expect(reresolved.id).toEqual(table.id);
    expect(reresolved.snapshotComplete).toBe(true);
    expect(reresolved.snapshotStatus).toBeUndefined();

    // markSnapshotDone() does not close the progress
    await writer.markSnapshotDone('1/1');
    expect(await read(table)).toMatchObject({ replicatedCount: 800 });

    // The activating checkpoint does
    await writer.keepalive('1/1');
    expect(await read(table)).toEqual(CLOSED);
  });

  test('retains counts of a table snapshotted during catch-up, until activation', async () => {
    await using factory = await generateStorageFactory();
    const bucketStorage = await deploy(factory);
    await using writer = await bucketStorage.createWriter(test_utils.BATCH_OPTIONS);
    const read = (table: storage.SourceTable) =>
      options.readStoredSnapshotProgress({ factory, bucketStorage, table }).then(normalizeStored);

    // Catching up: the checkpoint is refused until 1/5
    await writer.markAllSnapshotDone('1/5');
    expect(await writer.keepalive('1/2')).toMatchObject({ checkpointBlocked: true });

    // A new table is snapshotted before the first consistent checkpoint
    const { table } = await snapshotTable(writer);
    expect(await read(table)).toMatchObject({ snapshotDone: true, replicatedCount: 800 });

    await writer.keepalive('1/5');
    expect(await read(table)).toEqual(CLOSED);
  });

  function normalizeStored(stored: StoredSnapshotProgress | null) {
    if (stored == null) {
      return stored;
    }
    return { ...stored, lastKey: stored.lastKey == null ? null : Buffer.from(stored.lastKey) };
  }
}
