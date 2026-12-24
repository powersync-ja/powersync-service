import { describe, expect, test, vi } from 'vitest';
import { AbstractMigrationAgent } from '../../src/migrations/AbstractMigrationAgent.js';
import { Direction, Migration, MigrationState, MigrationStore } from '../../src/migrations/migration-definitions.js';
import { MigrationHistoryError } from '../../src/migrations/migration-history.js';
import { MigrationManager } from '../../src/migrations/MigrationManager.js';
import { MockLockManager } from './__mocks__/MockLockManager.js';

class MockMigrationAgent extends AbstractMigrationAgent {
  locks = new MockLockManager({ name: 'mock_migrations' });

  store: MigrationStore = {
    clear: async () => {},
    load: async () => {
      // No state stored
      return undefined;
    },
    save: async (state: MigrationState) => {}
  };

  async loadInternalMigrations(): Promise<Migration<{} | undefined>[]> {
    return [];
  }

  async [Symbol.asyncDispose](): Promise<void> {}
}

describe('Migrations', () => {
  test('lists missing and rolled-back migrations from the latest entry for each required migration', async () => {
    const manager = new MigrationManager();
    const agent = new MockMigrationAgent();
    manager.registerMigrationAgent(agent);

    const migration = (name: string) => ({ name, up: vi.fn(), down: vi.fn() });
    vi.spyOn(agent, 'loadInternalMigrations').mockResolvedValue([migration('internal'), migration('reapplied')]);
    manager.registerMigrations([migration('rolled-back'), migration('missing')]);

    const entry = (name: string, direction: Direction) => ({ name, direction, timestamp: new Date() });
    const load = vi.spyOn(agent.store, 'load');
    // An empty store makes both internal and registered migrations pending.
    await expect(manager.getPendingMigrations()).resolves.toEqual(['internal', 'reapplied', 'rolled-back', 'missing']);

    // A later up entry satisfies a previously rolled-back migration. The extra entry exists only in storage.
    load.mockResolvedValue({
      last_run: 'reapplied',
      log: [
        entry('extra', Direction.Up),
        entry('internal', Direction.Up),
        entry('reapplied', Direction.Up),
        entry('rolled-back', Direction.Up),
        entry('rolled-back', Direction.Down),
        entry('reapplied', Direction.Down),
        entry('reapplied', Direction.Up)
      ]
    });
    await expect(manager.getPendingMigrations()).resolves.toEqual(['rolled-back', 'missing']);
  });

  test('allowMissing only tolerates absent history behind the migration cursor', async () => {
    await using manager = new MigrationManager();
    const agent = new MockMigrationAgent();
    manager.registerMigrationAgent(agent);
    const original = { name: 'original', allowMissing: true, up: vi.fn(), down: vi.fn() };
    const later = { name: 'later', up: vi.fn(), down: vi.fn() };
    manager.registerMigrations([original, later]);
    const load = vi.spyOn(agent.store, 'load');
    const entry = (name: string, direction: Direction) => ({ name, direction, timestamp: new Date() });

    await expect(manager.getPendingMigrations()).resolves.toEqual(['original', 'later']);
    await manager.migrate({ direction: Direction.Up });
    expect(original.up).toHaveBeenCalledOnce();

    load.mockResolvedValue({ last_run: 'later', log: [entry('later', Direction.Up)] });
    await expect(manager.getPendingMigrations()).resolves.toEqual([]);
    await manager.migrate({ direction: Direction.Down });
    expect(later.down).toHaveBeenCalledOnce();
    expect(original.down).not.toHaveBeenCalled();

    load.mockResolvedValue({
      last_run: 'later',
      log: [entry('original', Direction.Up), entry('original', Direction.Down), entry('later', Direction.Up)]
    });
    await expect(manager.getPendingMigrations()).rejects.toThrow(MigrationHistoryError);
  });

  test('refuses to migrate up when the stored history skips a required migration', async () => {
    const manager = new MigrationManager();
    const agent = new MockMigrationAgent();
    manager.registerMigrationAgent(agent);

    // A new internal migration now precedes a registered migration that has already run.
    const required = { name: 'new-internal', up: vi.fn(), down: vi.fn() };
    vi.spyOn(agent, 'loadInternalMigrations').mockResolvedValue([required]);
    manager.registerMigrations([{ name: 'registered', up: vi.fn(), down: vi.fn() }]);
    vi.spyOn(agent.store, 'load').mockResolvedValue({
      last_run: 'registered',
      log: [{ name: 'registered', direction: Direction.Up, timestamp: new Date() }]
    });

    await expect(manager.getPendingMigrations()).rejects.toThrow(MigrationHistoryError);
    await expect(manager.migrate({ direction: Direction.Up })).rejects.toThrow(MigrationHistoryError);
    expect(required.up).not.toHaveBeenCalled();
  });

  test('should allow additional registered migrations', async () => {
    const manager = new MigrationManager();
    manager.registerMigrationAgent(new MockMigrationAgent());

    const additionalMigrationName = 'additional';

    const mockMigration = {
      name: additionalMigrationName,
      up: vi.fn(),
      down: vi.fn()
    };
    manager.registerMigrations([mockMigration]);

    await manager.migrate({
      direction: Direction.Up
    });

    expect(mockMigration.up.mock.calls.length).eq(1);
  });

  test('should run internal migrations', async () => {
    const manager = new MigrationManager();
    const agent = new MockMigrationAgent();
    manager.registerMigrationAgent(agent);

    const internalMigrationName = 'internal';

    const mockMigration = {
      name: internalMigrationName,
      up: vi.fn(),
      down: vi.fn()
    };

    vi.spyOn(agent, 'loadInternalMigrations').mockImplementation(async () => {
      return [mockMigration];
    });

    await manager.migrate({
      direction: Direction.Up
    });

    expect(mockMigration.up.mock.calls.length).eq(1);
  });

  test('should log migration state to store', async () => {
    const manager = new MigrationManager();
    const agent = new MockMigrationAgent();
    manager.registerMigrationAgent(agent);

    const internalMigrationName = 'internal';
    const mockMigration = {
      name: internalMigrationName,
      up: vi.fn(),
      down: vi.fn()
    };

    manager.registerMigrations([mockMigration]);

    const spy = vi.spyOn(agent.store, 'save');

    await manager.migrate({
      direction: Direction.Up
    });

    expect(spy.mock.calls[0][0].last_run).eq(internalMigrationName);
  });
});
