# MongoDB driver write hang

Upstream issue: [NODE-8026](https://jira.mongodb.org/browse/NODE-8026).

`mongodb@7.10.0.patch` applies the write-hang workaround to the driver version locked by this workspace. It patches both the TypeScript source and the JavaScript used at runtime.

The driver yields while serializing/compressing a command. If its connection closes during that work, writing afterward can return `false` without a future `drain` or `error` event. Closure during a backpressured write can also produce only a `close` event. Either case leaves the operation holding its pool checkout indefinitely; socket timeouts alone do not settle that wait.

Compression makes the first failure path easier to trigger because it adds asynchronous work between preparing the command and writing it to the socket. While the driver awaits compression, the event loop can process a socket timeout, a server disconnect, or client shutdown that closes the connection. Without the patch, compression can then finish and the driver attempts to write to the already closed socket. Longer compression times widen this window; large commands and contention for compression workers can increase the opportunity for closure to overlap it. Compression alone does not cause the hang: the connection must also close at the wrong time.

The reproduction uses roughly 15 MiB of random bytes with zstd compression to make this overlap easy to observe. The input takes time to compress but shrinks very little, so the resulting write also remains large enough to encounter backpressure. Small commands or highly compressible payloads can behave differently: compression can reduce the amount written and shorten the backpressure window. The overall likelihood therefore depends on the payload, compressor, load, and timing of connection failures; this reproduction does not establish a production failure rate.

Disabling compression removes the asynchronous compression window, but does not fix the underlying issue. A large uncompressed write can still return `false` and then lose its connection while waiting for `drain`. The patch covers both closure during compression and closure during a backpressured write.

The patch:

- Rechecks connection failure and cancellation after serialization, before writing.
- Rejects the drain wait on socket closure, preserving the connection's recorded error when available and otherwise using `MongoNetworkError`.
- Checks destroyed sockets and aborted signals after installing listeners, covering events that happened during `write()`.
- Removes drain, error, close, and abort listeners in `finally`, including when a write timeout wins the race. The original `once()` helper only removes listeners when its own promise settles, so racing it with a timeout can leak listeners.
- Obtains the write timeout inside the protected block before installing listeners, so setup failures cannot leak them.

Normal writes, successful drains, and synchronous socket-write error wrapping retain their behavior. The existing timeout conversion and connection cleanup on cancellation remain in place. Cancellation before writing does not destroy a healthy connection, because no command was sent.

The deterministic `modules/module-mongodb-storage/test/src/driver_write.test.ts` tests the installed driver's internal write method with controlled socket events. These tests run without a database and deliberately depend on driver internals; review them whenever upgrading the driver or removing this patch.

`driver_write.integration.test.ts` adapts `reproduce-mongodb-data-hang.mts`: a large zstd-compressed control query succeeds, the next query is interrupted, and a subsequent query must succeed with `maxPoolSize=1`. It uses the storage module's `MONGO_TEST_URL` configuration and runs in its existing MongoDB storage CI matrix. It explicitly cancels a stalled operation during cleanup. Its 5 ms fault injection depends on timing; the deterministic tests cover the individual race windows independently.
