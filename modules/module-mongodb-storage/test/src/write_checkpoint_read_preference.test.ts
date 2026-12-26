import { storage } from '@powersync/service-core';
import { describe, expect, test, vi } from 'vitest';
import type { VersionedPowerSyncMongo } from '../../src/storage/implementation/db.js';
import { MongoWriteCheckpointAPI } from '../../src/storage/implementation/MongoWriteCheckpointAPI.js';

function createMockWriteCheckpoints(
  docs: Array<{ user_id: string; client_id: bigint; processed_at_lsn: string | null }>
) {
  const bulkWrite = vi.fn().mockResolvedValue({});
  const toArray = vi.fn().mockResolvedValue(docs);
  const find = vi.fn().mockReturnValue({ toArray });
  const db = {
    write_checkpoints: {
      bulkWrite,
      find
    }
  } as unknown as VersionedPowerSyncMongo;

  const api = new MongoWriteCheckpointAPI({
    db,
    writeCheckpointMode: { mode: storage.WriteCheckpointMode.MANAGED },
    replicationStreamId: 1
  });

  return { api, bulkWrite, find, toArray };
}

describe('MongoWriteCheckpointAPI read-after-write consistency', () => {
  test('reads generated batch write checkpoints from primary', async () => {
    const { api, bulkWrite, find } = createMockWriteCheckpoints([
      { user_id: 'client-1', client_id: 2n, processed_at_lsn: null },
      { user_id: 'client-2', client_id: 2n, processed_at_lsn: null }
    ]);

    const result = await api.createManagedWriteCheckpoints([
      { user_id: 'client-1', heads: { '1': '0/1' } },
      { user_id: 'client-2', heads: { '1': '0/1' } }
    ]);

    expect(bulkWrite).toHaveBeenCalledOnce();
    expect(find).toHaveBeenCalledWith(
      { user_id: { $in: ['client-1', 'client-2'] } },
      expect.objectContaining({
        projection: { user_id: 1, client_id: 1 },
        readPreference: 'primary'
      })
    );
    expect(result.writeCheckpoints.get('client-1')).toBe(2n);
    expect(result.writeCheckpoints.get('client-2')).toBe(2n);
    expect(result.shouldAdvance).toBe(true);
  });

  test('reads supplied write checkpoints from primary', async () => {
    const { api, bulkWrite, find } = createMockWriteCheckpoints([
      { user_id: 'client-1', client_id: 5n, processed_at_lsn: null }
    ]);

    const result = await api.createManagedWriteCheckpoints([
      { user_id: 'client-1', heads: { '1': '0/1' }, checkpoint_request_id: 5n }
    ]);

    expect(bulkWrite).toHaveBeenCalledOnce();
    expect(find).toHaveBeenCalledWith(
      { user_id: { $in: ['client-1'] } },
      expect.objectContaining({
        projection: { user_id: 1, client_id: 1, processed_at_lsn: 1 },
        readPreference: 'primary'
      })
    );
    expect(result.writeCheckpoints.get('client-1')).toBe(5n);
    expect(result.shouldAdvance).toBe(true);
  });
});
