import { AbstractMigrationAgent, MigrationAgentGenerics, MigrationParams } from './AbstractMigrationAgent.js';
import * as defs from './migration-definitions.js';
import { getLastMigrationDirections, planMigrations } from './migration-history.js';

export class MigrationManager<Generics extends MigrationAgentGenerics = MigrationAgentGenerics>
  implements AsyncDisposable
{
  private migrations: defs.Migration<Generics['MIGRATION_CONTEXT']>[];
  private _agent: AbstractMigrationAgent<Generics> | null;

  constructor() {
    this.migrations = [];
    this._agent = null;
  }

  registerMigrationAgent(agent: AbstractMigrationAgent<Generics>) {
    if (this._agent) {
      throw new Error(`A migration agent has already been registered. Only a single agent is supported.`);
    }
    this._agent = agent;
  }

  registerMigrations(migrations: defs.Migration<Generics['MIGRATION_CONTEXT']>[]) {
    this.migrations.push(...migrations);
  }

  /**
   * List required migrations that have no successful up execution or were subsequently rolled back.
   *
   * Throws a MigrationHistoryError when migrating up would skip or repeat required work.
   */
  async getPendingMigrations(): Promise<string[]> {
    const agent = this._agent;
    if (agent == null) {
      if (this.migrations.length === 0) {
        return [];
      }
      throw new Error('A migration agent has not been registered yet.');
    }

    const required = [...(await agent.loadInternalMigrations()), ...this.migrations];
    if (required.length === 0) {
      return [];
    }

    const state = await agent.store.load();
    const lastDirections = getLastMigrationDirections(state);
    const pending = required.map(({ name }) => name).filter((name) => lastDirections.get(name) !== defs.Direction.Up);
    if (pending.length > 0) {
      planMigrations(required, defs.Direction.Up, state, lastDirections);
    }
    return pending;
  }

  async migrate(params: MigrationParams<Generics>) {
    if (!this._agent) {
      throw new Error(`A migration agent has not been registered yet.`);
    }
    return this._agent.run({
      ...params,
      migrations: this.migrations
    });
  }

  async [Symbol.asyncDispose]() {
    return this._agent?.[Symbol.asyncDispose]();
  }
}
