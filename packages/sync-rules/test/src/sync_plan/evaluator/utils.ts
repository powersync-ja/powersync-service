import * as sqlite from 'node:sqlite';

import { loadRustAddon } from '@powersync/service-rust-types';
import { resolveRustAddonPath } from '@powersync/service-rust-types/testing';
import { expect, test } from 'vitest';

import {
  DEFAULT_HYDRATION_STATE,
  HydratedSyncConfig,
  HydrateSyncConfigParams,
  nodeSqlite,
  parseSyncConfig,
  SourceTableRef,
  SyncConfig
} from '../../../../src/index.js';

interface PrepareStreamsOptions {
  allowWarnings: boolean;
}

interface SyncTest {
  prepareWithoutHydration(yaml: string, options?: PrepareStreamsOptions): SyncConfig;
  prepareSyncStreams(
    yaml: string,
    params?: HydrateSyncConfigParams,
    options?: PrepareStreamsOptions
  ): HydratedSyncConfig;
}

const rustModuleTest = test.extend('rust', { scope: 'worker' }, async ({}, { onCleanup }) => {
  const [path, cleanup] = await resolveRustAddonPath();
  onCleanup(cleanup);
  return loadRustAddon(path);
});

export const syncTest = rustModuleTest.extend<{ sync: SyncTest }>({
  sync: async ({}, use) => {
    await use({
      prepareWithoutHydration: (inputs, options) => {
        const { config, errors } = parseSyncConfig(inputs, { defaultSchema: 'test_schema', throwOnError: false });
        if (!options?.allowWarnings) {
          expect(errors).toStrictEqual([]);
        }

        return config;
      },
      prepareSyncStreams(inputs, params?: HydrateSyncConfigParams, options?: PrepareStreamsOptions) {
        return this.prepareWithoutHydration(inputs, options).hydrate(
          params ?? { hydrationState: DEFAULT_HYDRATION_STATE, sqlite: nodeSqlite(sqlite) }
        );
      }
    });
  }
});

export function table(name: string): SourceTableRef {
  return { name, schema: 'test_schema', connectionTag: 'default' };
}
