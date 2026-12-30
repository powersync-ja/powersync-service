import { migrations } from '@powersync/service-core';
import * as storage from '../../../storage/storage-index.js';
import { MongoStorageConfig } from '../../../types/types.js';

// v1.15.8 shipped bucket-state-index2 before v1.16.0 inserted this migration earlier
// in the sequence. Upgrades skipped it. #391 moved the work to connection-reporting2.
export const allowMissing = true;

export const up: migrations.PowerSyncMigrationFunction = async (context) => {
  const {
    service_context: { configuration }
  } = context;
  // No-op - moved to 1762790715147-connection-reporting2
};

export const down: migrations.PowerSyncMigrationFunction = async (context) => {
  const {
    service_context: { configuration }
  } = context;

  const db = storage.createPowerSyncMongo(configuration.storage as MongoStorageConfig);

  try {
    await db.db.dropCollection('connection_report_events');
  } finally {
    await db.client.close();
  }
};
