import { updateSyncRulesFromYaml } from '@powersync/service-core';
import { describe, expect, test, vi } from 'vitest';
import { models } from '../../src/types/types.js';
import { POSTGRES_STORAGE_FACTORY, TEST_STORAGE_VERSIONS } from './util.js';

const syncConfig = (stream: string) => /* yaml */ `
  # sync config fixture.
  config:
    edition: 3
  streams:
    ${stream}:
      query: SELECT id FROM todos
`;

describe.each(TEST_STORAGE_VERSIONS)('sync config polling - storage v%i', (storageVersion) => {
  test('downloads the sync config once while polling', async () => {
    await using deployer = await POSTGRES_STORAGE_FACTORY.factory();
    const first = updateSyncRulesFromYaml(syncConfig('first'), { storageVersion });
    const deployed = await deployer.updateSyncRules(first);

    await using factory = await POSTGRES_STORAGE_FACTORY.factory({ doNotClear: true });
    const downloads: string[] = [];
    const queryRows = factory.db.queryRows.bind(factory.db);
    using observedQueries = vi.spyOn(factory.db, 'queryRows').mockImplementation(async (...args: any[]) => {
      const rows: any[] = await (queryRows as any)(...args);
      downloads.push(...rows.filter((row) => row.content).map((row) => row.content));
      return rows;
    });

    for (let i = 0; i < 3; i++) {
      const queryCount = observedQueries.mock.calls.length;
      const [stream] = await factory.getReplicatingReplicationStreams();
      expect(observedQueries.mock.calls.length - queryCount).toBe(1);
      expect(stream.syncConfigContent[0].sync_rules_content).toBe(first.config.yaml);
      expect(stream.syncConfigContent[0].compiled_plan).toEqual(deployed.syncConfigContent[0].compiled_plan);
      expect(await factory.getStoppedReplicationStreams()).toEqual([]);
    }
    expect(downloads).toEqual([first.config.yaml]);

    // The columns that do change must still be read on every poll.
    await deployer.db.sql`
      UPDATE sync_rules
      SET
        state = 'ACTIVE',
        last_checkpoint_lsn = '1/1'
    `.execute();
    const [active] = await factory.getReplicatingReplicationStreams();
    expect(active.state).toBe('ACTIVE');
    expect((await factory.getActiveSyncConfig())?.content.sync_rules_content).toBe(first.config.yaml);

    // A new deployment is downloaded once, next to the active one.
    const second = updateSyncRulesFromYaml(syncConfig('second'), { storageVersion });
    await deployer.updateSyncRules(second);
    for (let i = 0; i < 3; i++) {
      const streams = await factory.getReplicatingReplicationStreams();
      expect(streams.map((stream) => stream.syncConfigContent[0].sync_rules_content)).toEqual([
        second.config.yaml,
        first.config.yaml
      ]);
    }
    expect(downloads).toEqual([first.config.yaml, second.config.yaml]);
  });

  test('lists replicating and stopped streams before the version label migration', async () => {
    await using factory = await POSTGRES_STORAGE_FACTORY.factory();
    const first = updateSyncRulesFromYaml(syncConfig('first'), { storageVersion });
    const second = updateSyncRulesFromYaml(syncConfig('second'), { storageVersion });
    await factory.updateSyncRules(first);
    await factory.updateSyncRules(second);

    // Teardown may run before migrations have been applied.
    await factory.db.sql`ALTER TABLE sync_rules DROP COLUMN version_label`.execute();
    try {
      const [replicating] = await factory.getReplicatingReplicationStreams();
      const [stopped] = await factory.getStoppedReplicationStreams();
      expect(replicating.syncConfigContent[0].sync_rules_content).toBe(second.config.yaml);
      expect(stopped.syncConfigContent[0].sync_rules_content).toBe(first.config.yaml);
      expect(replicating.syncConfigContent[0].version_label).toBeUndefined();
    } finally {
      await factory.db.sql`ALTER TABLE sync_rules ADD COLUMN version_label TEXT`.execute();
    }
  });

  test('polling returns every column of the row', async () => {
    await using factory = await POSTGRES_STORAGE_FACTORY.factory();
    await factory.updateSyncRules(updateSyncRulesFromYaml(syncConfig('todos'), { storageVersion }));
    const expected = await factory.db.sql`
      SELECT
        *
      FROM
        sync_rules
    `
      .decoded(models.SyncRules)
      .rows();

    expect(await factory['loadSyncRules'](['PROCESSING' as any])).toEqual(expected);
  });
});
