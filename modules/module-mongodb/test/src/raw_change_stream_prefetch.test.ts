import { rawChangeStream } from '@module/replication/RawChangeStream.js';
import { mongo } from '@powersync/lib-service-mongodb';
import { setImmediate } from 'node:timers/promises';
import { describe, expect, test, vi } from 'vitest';
import { env } from './env.js';

// Control command completion to exercise backpressure and shutdown without
// depending on server timing. Real cursor behavior is covered by raw_change_stream.test.ts.
describe('raw change stream prefetch', () => {
  function response(ids: number[], first = false) {
    return {
      cursor: mongo.BSON.serialize({
        id: 42n,
        ns: 'app.$cmd.aggregate',
        [first ? 'firstBatch' : 'nextBatch']: ids.map((id) => ({ _id: id })),
        postBatchResumeToken: { _data: String(ids.at(-1)) }
      })
    };
  }

  async function setup(signal?: AbortSignal) {
    const client = new mongo.MongoClient(env.MONGO_TEST_DATA_URL);
    const db = client.db('app');
    const fetched = Promise.withResolvers<mongo.Document>();
    const command = vi.spyOn(db, 'command').mockImplementation(async (command) => {
      if (command.aggregate != null) {
        return response([1], true);
      }
      if (command.getMore != null) {
        return fetched.promise;
      }
      // Killing the cursor must release a pending long poll before the session ends.
      fetched.reject(new mongo.MongoServerError({ codeName: 'CursorKilled', code: 237 }));
      return { ok: 1 };
    });
    const endSession = vi.spyOn(mongo.ClientSession.prototype, 'endSession');
    const stream = rawChangeStream(db, [{ $changeStream: {} }], {
      batchSize: 2,
      maxAwaitTimeMS: 60_000,
      maxTimeMS: 1_000,
      signal
    });
    return {
      stream,
      fetched,
      command,
      endSession,
      async [Symbol.asyncDispose]() {
        await stream.return();
        command.mockRestore();
        endSession.mockRestore();
        await client.close();
      }
    };
  }

  test('fetches one batch ahead and waits for consumption before fetching another', async () => {
    await using ctx = await setup();
    const first = await ctx.stream.next();
    expect(first.value?.resumeToken).toEqual({ _data: '1' });
    expect(ctx.command.mock.calls.map(([command]) => Object.keys(command)[0])).toEqual(['aggregate', 'getMore']);

    ctx.fetched.resolve(response([2, 3]));
    await setImmediate();
    // Completing the read alone must not fetch another batch or end the session.
    expect(ctx.command).toHaveBeenCalledTimes(2);
    expect(ctx.endSession).not.toHaveBeenCalled();
    const second = await ctx.stream.next();
    expect(second.value?.events.map((event) => mongo.BSON.deserialize(event)._id)).toEqual([2, 3]);
    expect(second.value?.resumeToken).toEqual({ _data: '3' });
    expect(ctx.command).toHaveBeenCalledTimes(3);
  });

  test('defers a prefetched failure until the consumer requests the next batch', async () => {
    await using ctx = await setup();
    const first = await ctx.stream.next();
    ctx.fetched.reject(new mongo.MongoServerError({ code: 13, codeName: 'Unauthorized' }));
    await setImmediate();
    expect(first.value?.resumeToken).toEqual({ _data: '1' });
    expect(ctx.command).toHaveBeenCalledTimes(2);
    await expect(ctx.stream.next()).rejects.toMatchObject({ cause: { codeName: 'Unauthorized' } });
    expect(ctx.endSession).toHaveBeenCalledOnce();
  });

  test('resumes a failed prefetch from the delivered batch token on the same session', async () => {
    await using ctx = await setup();
    await ctx.stream.next();
    ctx.fetched.reject(new mongo.MongoServerError({ code: 43, codeName: 'CursorNotFound' }));
    await setImmediate();
    expect(ctx.command).toHaveBeenCalledTimes(2);
    const resumed = await ctx.stream.next();
    const aggregates = ctx.command.mock.calls.filter(([command]) => command.aggregate != null);
    expect(aggregates).toHaveLength(2);
    expect(aggregates[1][0].pipeline[0].$changeStream.resumeAfter).toEqual({ _data: '1' });
    expect(aggregates[1][1]?.session).toBe(aggregates[0][1]?.session);
    expect(resumed.done).toBe(false);
  });

  test.each(['return', 'throw', 'abort'] as const)(
    'joins a pending fetch on %s before ending the session',
    async (how) => {
      const controller = new AbortController();
      await using ctx = await setup(controller.signal);
      await ctx.stream.next();
      expect(ctx.endSession).not.toHaveBeenCalled();
      const error = new Error('consumer stopped');
      if (how == 'return') {
        await ctx.stream.return();
      } else if (how == 'throw') {
        await expect(ctx.stream.throw(error)).rejects.toBe(error);
      } else {
        controller.abort(error);
        await expect(ctx.stream.next()).rejects.toBe(error);
      }
      expect(ctx.command.mock.calls.filter(([command]) => command.killCursors != null)).toHaveLength(1);
      expect(ctx.endSession).toHaveBeenCalledOnce();
      expect(ctx.command.mock.invocationCallOrder.at(-1)).toBeLessThan(ctx.endSession.mock.invocationCallOrder[0]);
      await expect(ctx.stream.next()).resolves.toMatchObject({ done: true });
    }
  );
});
