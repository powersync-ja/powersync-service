import { RustAddon } from '@powersync/service-rust-types';
import { BSON, ObjectId } from 'bson';
import { expect } from 'vitest';
import { HydratedSyncConfig } from '../../src/HydratedSyncConfig.js';
import { BucketDataScope, ParameterLookupScope } from '../../src/HydrationState.js';
import { MatchingRustSources, RustInputBatchBuilder, RustRowEvaluator, RustSourceTable } from '../../src/rust.js';
import { syncTest, table } from './sync_plan/evaluator/utils.js';

syncTest('can evaluate rows in rust', ({ sync, rust }) => {
  const hydrated = sync.prepareSyncStreams(`
config:
  edition: 3
streams:
  a:
    query: SELECT *, _id AS id FROM tbl
`);

  const evaluator = new RustRowEvaluator(rust, hydrated.compatibility);
  const table = rustTable(rust, hydrated, 'tbl');
  const [scope] = table.sources.elements[0] as BucketDataScope[];

  const batch = new RustInputBatchBuilder<string>(1);
  batch.addBsonDocument(
    'doc',
    table,
    BSON.serialize({ _id: new ObjectId('66e834cc91d805df11fa0ecb'), name: 'Ferris' })
  );

  expect([...evaluator.evaluateSync(batch)]).toStrictEqual([
    {
      document: 'doc',
      errors: [],
      parameters: [],
      rows: [
        {
          bucket: 'a|0[]',
          checksum: 2458789074,
          id: '66e834cc91d805df11fa0ecb',
          row: JSON.stringify({ _id: '66e834cc91d805df11fa0ecb', name: 'Ferris', id: '66e834cc91d805df11fa0ecb' }),
          scope,
          table: 'tbl'
        }
      ]
    }
  ]);
});

syncTest('skips unrelated table', ({ sync, rust }) => {
  const hydrated = sync.prepareSyncStreams(`
config:
  edition: 3
streams:
  a:
    queries:
      - SELECT 1 AS x, _id AS id FROM tbl1
      - SELECT 2 AS x, _id AS id FROM tbl2
`);

  const evaluator = new RustRowEvaluator(rust, hydrated.compatibility);
  // The processor group for this table contains both variants, Rust shouldn't evaluate the tbl2 variant for a tbl1
  // input.
  const table = rustTable(rust, hydrated, 'tbl1');
  const [scope] = table.sources.elements[0] as BucketDataScope[];

  const batch = new RustInputBatchBuilder<string>(1);
  batch.addBsonDocument('doc', table, BSON.serialize({ _id: new ObjectId('66e834cc91d805df11fa0ecb') }));

  expect([...evaluator.evaluateSync(batch)]).toStrictEqual([
    {
      document: 'doc',
      errors: [],
      parameters: [],
      rows: [
        {
          bucket: 'a|0[]',
          checksum: 3090268944,
          id: '66e834cc91d805df11fa0ecb',
          row: JSON.stringify({ x: 1, id: '66e834cc91d805df11fa0ecb' }),
          scope,
          table: 'tbl1'
        }
      ]
    }
  ]);
});

syncTest('evaluates parameter lookups', ({ sync, rust }) => {
  const hydrated = sync.prepareSyncStreams(`
config:
  edition: 3
streams:
  a:
    query: SELECT * FROM comments WHERE issue_id IN (SELECT _id FROM issues WHERE owner_id = auth.user_id())
`);

  const evaluator = new RustRowEvaluator(rust, hydrated.compatibility);
  const table = rustTable(rust, hydrated, 'issues');
  const scope = table.sources.elements[0] as ParameterLookupScope;

  const batch = new RustInputBatchBuilder<string>(1);
  batch.addBsonDocument('doc', table, BSON.serialize({ _id: 'issue', owner_id: 'user' }));

  expect([...evaluator.evaluateSync(batch)]).toStrictEqual([
    {
      document: 'doc',
      errors: [],
      rows: [],
      parameters: [
        {
          scope,
          inputs: new Uint8Array(BSON.serialize({ l: ['user'] })),
          outputs: [{ '0': 'issue' }]
        }
      ]
    }
  ]);
});

function rustTable(rust: typeof RustAddon, hydrated: HydratedSyncConfig, name: string): RustSourceTable {
  const ref = table(name);
  const sources = MatchingRustSources.prepare(hydrated, rust, hydrated.getMatchingSources(ref));
  return sources!.table(ref);
}
