import { mongo } from '@powersync/lib-service-mongodb';
import { migrations } from '@powersync/lib-services-framework';

import * as path from 'path';

/**
 * A custom store for node-migrate which is used to save and load migrations that have
 * been operated on to mongo.
 */
export const createMongoMigrationStore = (db: mongo.Db): migrations.MigrationStore => {
  const collection = db.collection<migrations.MigrationState>('migrations');

  return {
    load: async () => {
      const state_entry = await collection.findOne();
      if (!state_entry) {
        return;
      }

      const { _id, ...state } = state_entry;

      /**
       * This is for backwards compatibility. A previous version of the migration tool used to save
       * state as `lastRun`.
       */
      let last_run = state.last_run;
      if ('lastRun' in state) {
        last_run = (state as any).lastRun;
      }

      /**
       * This is for backwards compatibility. A previous version of the migration tool used to include the
       * file extension in migration names. This strips that extension off if it exists
       */
      const extension = path.extname(last_run);
      if (extension) {
        last_run = last_run.replace(extension, '');
      }

      // Strip .js from stored log names so the pending migration check can match them
      // against the extensionless IDs produced by the migration loader.
      return {
        last_run,
        log: (state.log ?? []).map((entry) => ({ ...entry, name: entry.name.replace(/\.js$/, '') }))
      };
    },

    clear: async () => {
      await collection.deleteMany({});
    },

    save: async (state: migrations.MigrationState) => {
      await collection.replaceOne(
        {},
        {
          last_run: state.last_run,
          log: state.log
        },
        {
          upsert: true
        }
      );
    }
  };
};
