import * as lib_mongo from '@powersync/lib-service-mongodb';
import { ServiceAssertionError } from '@powersync/lib-services-framework';
import { storage as core_storage, migrations } from '@powersync/service-core';
import * as storage from '../../../storage/storage-index.js';
import { MongoStorageConfig } from '../../../types/types.js';

interface LegacySyncRulesDocument extends Omit<storage.SyncRuleDocumentV1, 'state'> {
  state?: core_storage.SyncRuleState | null;

  /**
   * True if this is the active replication stream.
   * requires `snapshot_done == true` and `replicating == true`.
   */
  active?: boolean;

  /**
   * True if this replication stream should be used for replication.
   *
   * During reprocessing, there is one replication stream with `replicating = true, active = true`,
   * and one with `replicating = true, active = false, auto_activate = true`.
   */
  replicating?: boolean;

  /**
   * True if the replication stream should set `active = true` when `snapshot_done` = true.
   */
  auto_activate?: boolean;
}

export const up: migrations.PowerSyncMigrationFunction = async (context) => {
  const {
    service_context: { configuration }
  } = context;
  const db = storage.createPowerSyncMongo(configuration.storage as MongoStorageConfig);
  const syncRules = db.db.collection<LegacySyncRulesDocument>(db.sync_rules.collectionName);
  // Populate state from the legacy flags only when the stored state is missing or null.
  const missingState = { state: null };

  await lib_mongo.waitForAuth(db.db);
  try {
    // We keep the old flags for existing deployments still shutting down.

    // 1. Replicating streams set to activate automatically.
    await syncRules.updateMany(
      {
        ...missingState,
        active: { $ne: true },
        replicating: true,
        auto_activate: true
      },
      { $set: { state: core_storage.SyncRuleState.PROCESSING } }
    );

    // 2. Streams marked active by the legacy flag.
    await syncRules.updateMany(
      {
        ...missingState,
        active: true
      },
      { $set: { state: core_storage.SyncRuleState.ACTIVE } }
    );

    // 3. Stopped: none of the three legacy flags are true. Missing flags also match.
    await syncRules.updateMany(
      {
        ...missingState,
        active: { $ne: true },
        replicating: { $ne: true },
        auto_activate: { $ne: true }
      },
      { $set: { state: core_storage.SyncRuleState.STOP } }
    );

    const remaining = await syncRules.find(missingState).toArray();
    if (remaining.length > 0) {
      const slots = remaining.map((doc) => doc.slot_name).join(', ');
      throw new ServiceAssertionError(`Invalid state for replication stream: ${slots}`);
    }
  } finally {
    await db.client.close();
  }
};

export const down: migrations.PowerSyncMigrationFunction = async (context) => {
  const {
    service_context: { configuration }
  } = context;

  const db = storage.createPowerSyncMongo(configuration.storage as MongoStorageConfig);
  try {
    // Clear state as each stream goes back to legacy flags, which can change before the next upgrade.
    await db.sync_rules.updateMany(
      {
        state: core_storage.SyncRuleState.ACTIVE
      },
      { $set: { active: true, replicating: true }, $unset: { state: 1 } }
    );

    await db.sync_rules.updateMany(
      {
        state: core_storage.SyncRuleState.PROCESSING
      },
      { $set: { active: false, replicating: true, auto_activate: true }, $unset: { state: 1 } }
    );

    await db.sync_rules.updateMany(
      {
        $or: [{ state: core_storage.SyncRuleState.STOP }, { state: core_storage.SyncRuleState.TERMINATED }]
      },
      { $set: { active: false, replicating: false, auto_activate: false }, $unset: { state: 1 } }
    );
  } finally {
    await db.client.close();
  }
};
