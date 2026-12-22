import { LockManager } from '../locks/LockManager.js';
import { logger as defaultLogger, Logger } from '../logger/logger-index.js';
import * as defs from './migration-definitions.js';
import { planMigrations } from './migration-history.js';

export type MigrationParams<Generics extends MigrationAgentGenerics = MigrationAgentGenerics> = {
  count?: number;
  direction: defs.Direction;
  migrationContext?: Generics['MIGRATION_CONTEXT'];
  logger?: Logger;
};

type WriteLogsParams = {
  state?: defs.MigrationState;
  log_stream: Iterable<defs.ExecutedMigration> | AsyncIterable<defs.ExecutedMigration>;
};

export type MigrationAgentGenerics = {
  MIGRATION_CONTEXT?: {};
};

export type RunMigrationParams<Generics extends MigrationAgentGenerics = MigrationAgentGenerics> = MigrationParams & {
  migrations: defs.Migration<Generics['MIGRATION_CONTEXT']>[];
  maxLockWaitMs?: number;
  logger?: Logger;
};

type ExecuteParams = RunMigrationParams & {
  state?: defs.MigrationState;
  logger: Logger;
};

export const DEFAULT_MAX_LOCK_WAIT_MS = 3 * 60 * 1000; // 3 minutes

export abstract class AbstractMigrationAgent<
  Generics extends MigrationAgentGenerics = MigrationAgentGenerics
> implements AsyncDisposable {
  abstract get store(): defs.MigrationStore;
  abstract get locks(): LockManager;

  abstract loadInternalMigrations(): Promise<defs.Migration<Generics['MIGRATION_CONTEXT']>[]>;

  abstract [Symbol.asyncDispose](): Promise<void>;

  protected async init() {
    await this.locks.init?.();
    await this.store.init?.();
  }

  async run(params: RunMigrationParams) {
    await this.init();

    const logger = params.logger ?? defaultLogger;

    const { direction, migrations, migrationContext } = params;
    // Only one process should execute this at a time.
    logger.debug('Acquiring lock for migrations');
    const lockHandle = await this.locks.acquire({ max_wait_ms: params.maxLockWaitMs ?? DEFAULT_MAX_LOCK_WAIT_MS });

    if (!lockHandle) {
      throw new Error('Could not acquire lock');
    }

    let isReleased = false;
    const releaseLock = async () => {
      if (isReleased) {
        return;
      }
      await lockHandle.release();
      isReleased = true;
    };

    // For the case where the migration is terminated
    process.addListener('beforeExit', releaseLock);

    try {
      const state = await this.store.load();

      logger.info(`Running migrations ${direction}`);
      const logStream = this.execute({
        direction,
        migrations,
        state,
        migrationContext,
        logger
      });

      await this.writeLogsToStore({
        log_stream: logStream,
        state
      });
    } finally {
      logger.debug('Releasing migration lock');
      await releaseLock();
      process.removeListener('beforeExit', releaseLock);
      logger.debug('Done with migrations');
    }
  }

  protected async *execute(params: ExecuteParams): AsyncGenerator<defs.ExecutedMigration> {
    const logger = params.logger;
    const internalMigrations = await this.loadInternalMigrations();
    const migrations = planMigrations([...internalMigrations, ...params.migrations], params.direction, params.state);

    let i = 0;
    const { migrationContext } = params;
    for (const migration of migrations) {
      if (params.count && params.count === i) {
        return;
      }

      logger.info(`Executing ${migration.name} (${params.direction})`);
      try {
        switch (params.direction) {
          case defs.Direction.Up: {
            await migration.up(migrationContext);
            break;
          }
          case defs.Direction.Down: {
            await migration.down(migrationContext);
            break;
          }
        }
        logger.debug(`Success`);
      } catch (err) {
        logger.error(`Failed`, err);
        process.exit(1);
      }

      yield {
        name: migration.name,
        direction: params.direction,
        timestamp: new Date()
      };

      i++;
    }
  }

  resetStore() {
    return this.store.clear();
  }

  protected writeLogsToStore = async (params: WriteLogsParams): Promise<void> => {
    const log = [...(params.state?.log || [])];
    for await (const migration of params.log_stream) {
      log.push(migration);
      await this.store.save({
        last_run: migration.name,
        log: log
      });
    }
  };
}
