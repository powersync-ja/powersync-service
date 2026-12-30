import { Direction, MigrationState } from './migration-definitions.js';

export class MigrationHistoryError extends Error {
  override readonly name = 'MigrationHistoryError';
}

export function getLastMigrationDirections(state?: MigrationState): ReadonlyMap<string, Direction> {
  return new Map(state?.log.map(({ name, direction }) => [name, direction]));
}

export function planMigrations<T extends { name: string; allowMissing?: boolean }>(
  migrations: readonly T[],
  direction: Direction,
  state?: MigrationState,
  lastDirections = getLastMigrationDirections(state)
): readonly T[] {
  if (state == null) {
    return direction === Direction.Up ? migrations : [];
  }

  const ordered = direction === Direction.Up ? migrations : [...migrations].reverse();
  const lastIndex = ordered.findIndex(({ name }) => name === state.last_run);
  if (lastIndex === -1) {
    throw new MigrationHistoryError(`Last migration ${state.last_run} is unknown to this version.`);
  }
  const lastDirection = lastDirections.get(state.last_run);
  if (lastDirection == null) {
    throw new MigrationHistoryError(`Last migration ${state.last_run} has no execution record.`);
  }

  const nextIndex = lastDirection === direction ? lastIndex + 1 : lastIndex;
  const next = ordered.slice(nextIndex);
  const wasSkipped = ({ name, allowMissing }: T) => allowMissing && !lastDirections.has(name);
  if (direction === Direction.Down) {
    // Never roll back a migration that was skipped on upgrade.
    return next.filter((migration) => !wasSkipped(migration));
  }

  const skipped = ordered
    .slice(0, nextIndex)
    .filter((migration) => !wasSkipped(migration) && lastDirections.get(migration.name) !== Direction.Up);
  if (skipped.length > 0) {
    throw new MigrationHistoryError(
      `Migration history through ${state.last_run} is missing required migrations: ${skipped.map(({ name }) => name).join(', ')}.`
    );
  }
  const alreadyApplied = next.filter(({ name }) => lastDirections.get(name) === Direction.Up);
  if (alreadyApplied.length > 0) {
    throw new MigrationHistoryError(
      `Resuming at ${state.last_run} would repeat applied migrations: ${alreadyApplied.map(({ name }) => name).join(', ')}.`
    );
  }

  return next;
}
