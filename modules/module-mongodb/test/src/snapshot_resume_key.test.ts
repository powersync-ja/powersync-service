import {
  assertSnapshotPartitionPlan,
  singleSnapshotPartition,
  type MongoSnapshotPartitionPlan
} from '@module/replication/MongoReplicationQueryProvider.js';
import {
  encodeSnapshotResumeKey,
  resolveSnapshotResumeState,
  type SnapshotPartitionProgress
} from '@module/replication/MongoSnapshotPartitionResume.js';
import { bson } from '@powersync/service-core';
import { describe, expect, test } from 'vitest';

const PLAN: MongoSnapshotPartitionPlan = {
  fingerprint: 'plan-v1',
  partitions: ['a', 'b', 'c'].map((id) => ({ id, filter: { store: id } }))
};
// A whole-number double, which a default round trip would turn into an int32.
const ID_BUFFER = bson.serialize({ _id: new bson.Double(7) });

describe('snapshot resume keys', () => {
  test('saves partition progress without a top-level _id and resumes from it', () => {
    const progress = new Map<string, SnapshotPartitionProgress>([
      ['a', { done: true }],
      ['b', { lastKey: ID_BUFFER }]
    ]);
    const key = encodeSnapshotResumeKey(PLAN, progress);
    const saved = bson.deserialize(key);
    // Versions before partitions read `lastKey._id`; without it they restart the table.
    expect(saved).not.toHaveProperty('_id');
    expect(saved).toEqual({ fingerprint: 'plan-v1', partitions: { a: { done: true }, b: { _id: 7 } } });

    const resume = resolveSnapshotResumeState(PLAN, key);
    expect(resume.discardedReason).toBeUndefined();
    expect([...resume.progress.keys()]).toEqual(['a', 'b']);
    expect(resume.progress.get('a')).toEqual({ done: true });
    const resumed = resume.progress.get('b') as { lastKey: Uint8Array };
    expect(Buffer.from(resumed.lastKey).equals(Buffer.from(ID_BUFFER))).toBe(true);
  });

  test('resumes several in-progress partitions and partitions finished out of order', () => {
    const key = bson.serialize({
      fingerprint: 'plan-v1',
      partitions: { a: { _id: 1 }, b: { done: true }, c: { _id: 3 } }
    });
    const { progress, discardedReason } = resolveSnapshotResumeState(PLAN, key);
    expect(discardedReason).toBeUndefined();
    expect(progress.get('b')).toEqual({ done: true });
    expect(['a', 'c'].map((id) => bson.deserialize((progress.get(id) as { lastKey: Uint8Array }).lastKey))).toEqual([
      { _id: 1 },
      { _id: 3 }
    ]);
  });

  test('keeps single-partition keys as { _id }', () => {
    const plan = singleSnapshotPartition(null);
    expect(encodeSnapshotResumeKey(plan, new Map([['all', { lastKey: ID_BUFFER }]]))).toBe(ID_BUFFER);
    expect(resolveSnapshotResumeState(plan, ID_BUFFER)).toEqual({
      progress: new Map([['all', { lastKey: ID_BUFFER }]])
    });
  });

  test.each([
    { label: 'a plain _id key', plan: PLAN, key: { _id: 7 } },
    {
      label: 'a partitioned key on a single-partition plan',
      plan: singleSnapshotPartition(null),
      key: { fingerprint: 'plan-v1', partitions: {} }
    },
    { label: 'a different fingerprint', plan: PLAN, key: { fingerprint: 'plan-v2', partitions: {} } },
    {
      label: 'a partition the plan does not have',
      plan: PLAN,
      key: { fingerprint: 'plan-v1', partitions: { z: { _id: 7 } } }
    },
    { label: 'an entry with neither _id nor done', plan: PLAN, key: { fingerprint: 'plan-v1', partitions: { a: {} } } },
    {
      label: 'an entry with both _id and done',
      plan: PLAN,
      key: { fingerprint: 'plan-v1', partitions: { a: { _id: 7, done: true } } }
    },
    { label: 'a list of partitions', plan: PLAN, key: { fingerprint: 'plan-v1', partitions: [{ _id: 7 }] } },
    {
      label: 'a done entry that is not true',
      plan: PLAN,
      key: { fingerprint: 'plan-v1', partitions: { a: { done: false } } }
    },
    {
      label: 'the earlier { fingerprint, partition, _id } key',
      plan: PLAN,
      key: { fingerprint: 'plan-v1', partition: 'b', _id: 7 }
    }
  ])('restarts the table for $label', ({ plan, key }) => {
    expect(resolveSnapshotResumeState(plan, bson.serialize(key))).toMatchObject({
      progress: new Map(),
      discardedReason: expect.any(String)
    });
  });

  test.each([
    { label: 'no partitions', ids: [] },
    { label: 'duplicate partition IDs', ids: ['a', 'a'] },
    { label: 'a partition ID containing a NUL character', ids: ['a', 'b\0c'] },
    { label: 'a __proto__ partition ID', ids: ['a', '__proto__'] }
  ])('rejects plans with $label', ({ ids }) => {
    const plan = { fingerprint: 'plan-v1', partitions: ids.map((id) => ({ id, filter: null })) };
    expect(() => assertSnapshotPartitionPlan(plan)).toThrow();
  });
});
