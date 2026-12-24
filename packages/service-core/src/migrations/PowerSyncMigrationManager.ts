import * as framework from '@powersync/lib-services-framework';
import fs from 'fs/promises';
import path from 'path';
import { pathToFileURL } from 'url';
import * as system from '../system/system-index.js';

/**
 * PowerSync service migrations each have this context available to the `up` and `down` methods.
 */
export interface PowerSyncMigrationContext {
  service_context: system.ServiceContext;
}

export interface PowerSyncMigrationGenerics extends framework.MigrationAgentGenerics {
  MIGRATION_CONTEXT: PowerSyncMigrationContext;
}

export type PowerSyncMigrationFunction = framework.MigrationFunction<PowerSyncMigrationContext>;

export abstract class AbstractPowerSyncMigrationAgent extends framework.AbstractMigrationAgent<PowerSyncMigrationGenerics> {
  abstract getInternalScriptsDir(): string;

  async loadInternalMigrations(): Promise<framework.Migration<PowerSyncMigrationContext>[]> {
    const migrationsDir = this.getInternalScriptsDir();
    // readdir does not guarantee any order, and migrations must run in the order of their names,
    // which start with a timestamp.
    const files = (await fs.readdir(migrationsDir)).sort();
    const migrations = files.filter((file) => {
      return '.js' == path.extname(file);
    });

    return await Promise.all(
      migrations.map(async (migration) => {
        const module = await import(pathToFileURL(path.resolve(migrationsDir, migration)).href);
        return {
          name: path.basename(migration).replace(path.extname(migration), ''),
          allowMissing: module.allowMissing === true,
          up: module.up,
          down: module.down
        };
      })
    );
  }
}

export interface MigrationGuard {
  /**
   * Verify that the required migrations have been applied.
   */
  ensureMigrations(): Promise<void>;
}

export class PowerSyncMigrationManager
  extends framework.MigrationManager<PowerSyncMigrationGenerics>
  implements MigrationGuard
{
  async ensureMigrations(): Promise<void> {
    let pending: string[];
    try {
      pending = await this.getPendingMigrations();
    } catch (cause) {
      if (cause instanceof framework.MigrationHistoryError) {
        throw new framework.ServiceError({
          status: 503,
          code: framework.ErrorCode.PSYNC_S1009,
          description: 'Storage migration history is inconsistent',
          details: `${cause.message} Verify that the storage and its migration history are from the same backup and match this PowerSync version. Contact PowerSync support if the history cannot be reconciled.`
        });
      }
      const error = new framework.ServiceError({
        status: 503,
        code: framework.ErrorCode.PSYNC_S1008,
        description: 'Could not verify storage migrations',
        details: 'Check the service logs, storage connectivity, and read access to the migration history.'
      });
      error.cause = cause;
      throw error;
    }

    if (pending.length > 0) {
      throw new framework.ServiceError({
        status: 503,
        code: framework.ErrorCode.PSYNC_S1007,
        description: 'Required storage migrations have not been applied',
        details: `Run \`migrate up\` with this PowerSync version and the service configuration, then retry. Pending migrations: ${pending.join(', ')}.`
      });
    }
  }
}
