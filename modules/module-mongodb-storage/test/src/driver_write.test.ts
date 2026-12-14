import { mongo } from '@powersync/lib-service-mongodb';
import { getEventListeners } from 'node:events';
import { createRequire } from 'node:module';
import { PassThrough } from 'node:stream';
import { afterEach, describe, expect, test, vi } from 'vitest';

// Exercise the installed driver's actual write path with controlled socket events.
// Regression coverage for https://jira.mongodb.org/browse/NODE-8026.
// These internals are intentionally coupled to the version in patches/mongodb@7.10.0.patch.
const require = createRequire(import.meta.resolve('@powersync/lib-service-mongodb'));
const { MongoClientClosedError, MongoNetworkError, MongoOperationTimeoutError } = mongo;
const { Connection } = require('mongodb/lib/cmap/connection.js');
const { TimeoutError } = require('mongodb/lib/timeout.js');

describe('MongoDB driver socket writes', () => {
  afterEach(() => vi.restoreAllMocks());

  function setup() {
    const socket = new PassThrough();
    const connection = new Connection(socket, { id: 1, generation: 0 });
    const write = vi.spyOn(socket, 'write').mockReturnValue(false);
    const signal = new AbortController();
    const baseline = ['drain', 'error', 'close'].map((event) => socket.listenerCount(event));
    const command: { toBin(): Buffer[] | Promise<Buffer[]> } = { toBin: () => [Buffer.from('command')] };
    const options = { agreedCompressor: 'none', signal: signal.signal };
    function expectClean() {
      expect(['drain', 'error', 'close'].map((event) => socket.listenerCount(event))).toEqual(baseline);
      expect(getEventListeners(signal.signal, 'abort')).toHaveLength(0);
    }
    return { socket, connection, write, signal, command, options, expectClean };
  }

  test.each(['close', 'abort'])('rejects %s during serialization before writing', async (action) => {
    const ctx = setup();
    let serialize!: (buffers: Buffer[]) => void;
    ctx.command.toBin = () =>
      new Promise<Buffer[]>((resolve) => {
        serialize = resolve;
      });
    const operation = ctx.connection.writeCommand(ctx.command, ctx.options);
    const error = new Error('cancelled during compression');
    if (action === 'close') {
      ctx.connection.destroy();
    } else {
      ctx.signal.abort(error);
    }
    serialize([Buffer.from('command')]);
    await expect(operation).rejects.toThrow(action === 'close' ? MongoNetworkError : error);
    expect(ctx.write).not.toHaveBeenCalled();
    ctx.expectClean();
    ctx.socket.destroy();
  });

  test.each(['drain', 'error', 'close', 'abort', 'timeout', 'expired timeout'])(
    'settles on %s and removes temporary listeners',
    async (event) => {
      const ctx = setup();
      let expire!: (error: Error) => void;
      const timeout = new Promise((_, reject) => (expire = reject));
      const clear = vi.fn();
      Object.assign(timeout, { clear });
      const options = {
        ...ctx.options,
        timeoutContext: {
          csotEnabled: () => false,
          get timeoutForSocketWrite() {
            if (event === 'expired timeout') {
              throw new MongoOperationTimeoutError('already expired');
            }
            return event === 'timeout' ? timeout : null;
          }
        }
      };
      const operation = ctx.connection.writeCommand(ctx.command, options);
      // writeCommand yields at serialization before installing the drain listeners.
      await Promise.resolve();
      const error = new Error('socket failure');
      if (event === 'abort') {
        ctx.signal.abort(error);
      } else if (event === 'timeout') {
        expire(new TimeoutError('write timeout', { duration: 1 }));
      } else if (event !== 'expired timeout') {
        if (event === 'drain') {
          ctx.socket.emit('drain');
        } else {
          ctx.socket.emit(event, error);
        }
      }
      if (event === 'drain') {
        await expect(operation).resolves.toBeUndefined();
      } else if (event === 'close') {
        await expect(operation).rejects.toThrow(MongoNetworkError);
      } else if (event === 'timeout' || event === 'expired timeout') {
        await expect(operation).rejects.toThrow(MongoOperationTimeoutError);
      } else {
        await expect(operation).rejects.toThrow(error);
      }
      if (event === 'timeout') {
        expect(clear).toHaveBeenCalledOnce();
        expect(ctx.connection.closed).toBe(true);
      }
      ctx.expectClean();
      ctx.socket.destroy();
    }
  );

  test('preserves the recorded connection error when a backpressured socket closes', async () => {
    const ctx = setup();
    const operation = ctx.connection.writeCommand(ctx.command, ctx.options);
    await Promise.resolve();
    const error = new MongoClientClosedError();
    ctx.connection.onError(error);
    await expect(operation).rejects.toBe(error);
    ctx.expectClean();
  });

  test.each(['close', 'abort'])('handles %s inside write before listeners are attached', async (event) => {
    const ctx = setup();
    const error = new Error('cancelled in write');
    ctx.write.mockImplementation(() => {
      if (event === 'close') {
        ctx.socket.destroy();
      } else {
        ctx.signal.abort(error);
      }
      return false;
    });
    await expect(ctx.connection.writeCommand(ctx.command, ctx.options)).rejects.toThrow(
      event === 'close' ? MongoNetworkError : error
    );
    ctx.expectClean();
    ctx.socket.destroy();
  });

  test('preserves network error wrapping for synchronous write failures', async () => {
    const ctx = setup();
    const cause = new Error('synchronous socket failure');
    ctx.write.mockImplementation(() => {
      throw cause;
    });
    await expect(ctx.connection.writeCommand(ctx.command, ctx.options)).rejects.toMatchObject({
      name: 'MongoNetworkError',
      message: 'unexpected error writing to socket',
      cause
    });
    expect(ctx.connection.closed).toBe(true);
    ctx.expectClean();
  });

  test('does not attach drain listeners when write accepts the buffer', async () => {
    const ctx = setup();
    ctx.write.mockReturnValue(true);
    await expect(ctx.connection.writeCommand(ctx.command, ctx.options)).resolves.toBeUndefined();
    ctx.expectClean();
    ctx.socket.destroy();
  });
});
