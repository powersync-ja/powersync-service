import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

const standardEntry = new URL('../lib/entry.js', import.meta.url);
const postgresEntry = new URL('./fixtures/postgres-entry.mjs', import.meta.url);

function help(entry, args) {
  const result = spawnSync(process.execPath, [fileURLToPath(entry), ...args, '--help'], {
    encoding: 'utf8',
    env: { ...process.env, SENTRY_DSN: '' }
  });
  assert.equal(result.status, 0, result.stderr);
  return result.stdout;
}

test('a custom module registry retains the standard CLI', () => {
  for (const args of [[], ['start'], ['migrate'], ['test-connection']]) {
    assert.equal(help(postgresEntry, args), help(standardEntry, args));
  }
});
