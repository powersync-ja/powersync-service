import { acquireSemaphoreAbortable, batchSyncLines, bsonLines, isAbortError, ndjson } from '@/index.js';
import { Semaphore, SemaphoreInterface } from 'async-mutex';
import { serialize } from 'bson';
import { setTimeout } from 'node:timers/promises';
import { describe, expect, test, vi } from 'vitest';

describe('isAbortError', () => {
  test('recognizes DOM and Node abort errors', () => {
    const controller = new AbortController();
    controller.abort();

    expect(isAbortError(new DOMException('Cancelled', 'AbortError'))).toBe(true);
    expect(isAbortError(Object.assign(new Error('Cancelled'), { name: 'AbortError' }))).toBe(true);
    expect(isAbortError(controller.signal.reason)).toBe(true);
    expect(isAbortError(new Error('not aborted'))).toBe(false);
  });

  test('recognizes timer cancellation with the original reason as its cause', async () => {
    const controller = new AbortController();
    const reason = new Error('cancelled');
    const timer = setTimeout(60_000, undefined, { signal: controller.signal });
    controller.abort(reason);
    const error = await timer.catch((error) => error);
    expect(isAbortError(error)).toBe(true);
    expect(error.cause).toBe(reason);
  });
});

describe('acquireSemaphoreAbortable', () => {
  test('waits for an available slot without a signal', async () => {
    const semaphore = new Semaphore(1);
    const [, release] = await semaphore.acquire();
    const resolved = vi.fn();
    const waiting = acquireSemaphoreAbortable(semaphore).then((result) => {
      resolved();
      return result;
    });
    await Promise.resolve();
    expect(resolved).not.toHaveBeenCalled();

    release();
    const acquired = await waiting;
    expect(acquired).not.toBe('aborted');
    expect(semaphore.getValue()).toBe(0);
    (acquired as [number, SemaphoreInterface.Releaser])[1]();
    expect(semaphore.getValue()).toBe(1);
  });

  test('can acquire', async () => {
    const semaphore = new Semaphore(1);
    const controller = new AbortController();

    expect(await acquireSemaphoreAbortable(semaphore, controller.signal)).not.toBe('aborted');
  });

  test('can cancel', async () => {
    const semaphore = new Semaphore(1);
    const controller = new AbortController();

    const resolve = vi.fn();
    const reject = vi.fn();

    // First invocation: Lock the semaphore
    const result = await acquireSemaphoreAbortable(semaphore, controller.signal);
    expect(result).not.toBe('aborted');
    const [count, release] = result as [number, SemaphoreInterface.Releaser];

    acquireSemaphoreAbortable(semaphore, controller.signal).then(resolve, reject);
    controller.abort();
    await Promise.resolve();
    expect(reject).not.toHaveBeenCalled();
    expect(resolve).toHaveBeenCalledWith('aborted');

    // Releasing the semaphore should not invoke resolve again
    release();
  });

  test('does not wait when the signal is already aborted', async () => {
    const semaphore = new Semaphore(1);
    const controller = new AbortController();

    // Hold the only slot, so acquiring would block indefinitely.
    const result = await acquireSemaphoreAbortable(semaphore, controller.signal);
    expect(result).not.toBe('aborted');
    const [, release] = result as [number, SemaphoreInterface.Releaser];

    controller.abort();
    expect(await acquireSemaphoreAbortable(semaphore, controller.signal)).toBe('aborted');

    release();
  });
});

describe('batchSyncLines', () => {
  test('batches lines ready in the same event loop turn', async () => {
    async function* source() {
      yield 'line1';
      await Promise.resolve();
      await Promise.resolve();
      yield 'line2';
      await new Promise((resolve) => globalThis.setTimeout(resolve, 25));
      yield 'line3';
    }

    const batches: unknown[][] = [];
    for await (const batch of batchSyncLines(source())) {
      batches.push(batch);
    }

    expect(batches).toEqual([['line1', 'line2'], ['line3']]);
  });

  test('does not split a batch at null memory-flush markers', async () => {
    async function* source() {
      yield 'data';
      yield null;
      yield { checkpoint_complete: {} };
    }

    const batches: unknown[][] = [];
    for await (const batch of batchSyncLines(source())) {
      batches.push(batch);
    }

    expect(batches).toEqual([['data', null, { checkpoint_complete: {} }]]);
  });

  test('flushes the pending batch before propagating an error from the next item', async () => {
    async function* source() {
      yield 'line1';
      throw new Error('boom');
    }

    const iter = batchSyncLines(source())[Symbol.asyncIterator]();
    await expect(iter.next()).resolves.toEqual({ done: false, value: ['line1'] });
    await expect(iter.next()).rejects.toThrow('boom');
  });

  test('closes the underlying iterator when stopped early', async () => {
    let closed = false;
    let yieldedThird = false;
    async function* source() {
      try {
        yield 'line1';
        await setTimeout(20);
        yield 'line2';
        yieldedThird = true;
        yield 'line3';
      } finally {
        closed = true;
      }
    }

    const iter = batchSyncLines(source())[Symbol.asyncIterator]();
    const first = await iter.next();
    expect(first.value).toEqual(['line1']);
    await iter.return?.(undefined);
    expect(closed).toBe(true);
    expect(yieldedThird).toBe(false);
  });

  test('propagates non-abort cleanup errors when stopped early', async () => {
    async function* source() {
      try {
        yield 'line1';
      } finally {
        throw new Error('cleanup failed');
      }
    }

    const iter = batchSyncLines(source())[Symbol.asyncIterator]();
    await expect(iter.next()).resolves.toEqual({ done: false, value: ['line1'] });
    await expect(iter.return?.(undefined)).rejects.toThrow('cleanup failed');
  });

  test('ignores AbortError from pending read during cleanup while propagating real errors', async () => {
    let returnCalls = 0;
    const abortError = new DOMException('Cancelled', 'AbortError');
    const source: AsyncIterable<string | null | Record<string, any>> = {
      [Symbol.asyncIterator]() {
        let step = 0;
        let rejectPending: ((reason: unknown) => void) | undefined;
        return {
          next() {
            if (step++ === 0) {
              return Promise.resolve({ done: false, value: 'line1' });
            }
            return new Promise<IteratorResult<string | null | Record<string, any>>>((_resolve, reject) => {
              rejectPending = reject;
            });
          },
          return() {
            returnCalls++;
            rejectPending?.(abortError);
            return Promise.resolve({ done: true, value: undefined });
          }
        };
      }
    };

    const iter = batchSyncLines(source)[Symbol.asyncIterator]();
    await expect(iter.next()).resolves.toEqual({ done: false, value: ['line1'] });
    await expect(iter.return?.(undefined)).resolves.toEqual({ done: true, value: undefined });
    expect(returnCalls).toBe(1);
  });
});

describe('bsonLines and ndjson', () => {
  test('serialize a whole batch into a single chunk', async () => {
    async function* batches() {
      yield [{ checkpoint: {} }, null, { checkpoint_complete: {} }];
      yield [{ token_expires_in: 60 }];
    }

    const bson: Buffer[] = [];
    for await (const chunk of bsonLines(batches())) {
      bson.push(chunk);
    }
    expect(bson).toHaveLength(2);
    expect(bson[0]).toEqual(Buffer.concat([serialize({ checkpoint: {} }), serialize({ checkpoint_complete: {} })]));

    async function* batches2() {
      yield [{ checkpoint: {} }, null, { checkpoint_complete: {} }];
      yield [{ token_expires_in: 60 }];
    }
    const json: string[] = [];
    for await (const chunk of ndjson(batches2())) {
      json.push(chunk);
    }
    expect(json).toEqual([
      `${JSON.stringify({ checkpoint: {} })}\n${JSON.stringify({ checkpoint_complete: {} })}\n`,
      `${JSON.stringify({ token_expires_in: 60 })}\n`
    ]);
  });
});
