# Data compression adapters

Row compression uses the streaming transformation API. It changes individual `PUT` operations
from JSON `data` to Zstd binary `c`, preserving the operation metadata and decompressed JSON.
See the [wire protocol](./specs/sync-protocol.md#data-compression-negotiation) for client opt-in.
The protocol types include dictionary messages and references using native BSON UUIDs (binary
subtype 4). This change includes no dictionary training or compression implementation, or Rust compressor.

## Configuration and edition support

Data compression is disabled by default. An edition with a production implementation can enable it:

```yaml
api:
  data_compression:
    enabled: true
```

The edition must register a `DataCompressionProvider` during module initialization:

```ts
import { DataCompressionProvider } from '@powersync/service-core';

// Inside the edition module's initialize(context):
context.register(DataCompressionProvider, {
  createAdapter: (options) => createProductionZstdAdapter(options)
});
```

`createProductionZstdAdapter` represents an edition-provided implementation. Open Edition has
no production provider. After modules initialize, startup fails if compression is enabled but
no provider has been registered. Setting the flag never enables the Node example.

A provider is invoked once per connection only when the client advertises `data_compression: true`
or an object and the connection uses BSON. Otherwise the adapter passes the source through.
HTTP JSON connections stay uncompressed, including when a client requests data compression.
Transport compression continues to be negotiated independently.

## Adapter contract

`CreateSyncStreamAdapter` receives the request, BSON selection, an abort signal, and a
`reportDataSyncedBytesDiff(diff)` callback. Its adapter's `transform(source)` returns an async
iterable of batches. A no-op can return the source unchanged. Keepalive and token-expiry
messages bypass the transform, and token expiry aborts pending transformation work.

Adapters must preserve protocol ordering, completion batch boundaries, and empty batches that
release retained data. They must not mutate storage-owned input. Close the source and release
resources on completion, failure, and cancellation, and observe the abort signal during
asynchronous work. Do not read past a completion batch before yielding it: the serializer must
account for its bytes before checkpoint logging resumes.

Serialized output is counted in the existing transport path. Immediately before yielding output,
report the original serialized size minus the transformed serialized size. Include JSON/BSON
field and framing changes. Multiple transforms can report additive corrections. Do not await or
read more input between reporting and yielding. Report corrections even when all output lines
are removed. Added messages with no original counterpart report a negative serialized size.

`data_synced_bytes` includes corrections, representing the original protocol volume.
`data_sent_bytes` counts actual output, after data compression and any transport compression.
The tracker carries negative corrections forward rather than decrementing monotonic metrics.
No extra input serialization or sizing pass is performed by core.

## Node Zstd example

The [example adapter](../packages/service-core/test/src/examples/NodeZstdCompression.ts) uses
only `node:zlib` and is compiled with tests, outside the production build. Its asynchronous
per-row calls are too slow for production sync throughput. It is not exported from the service
package and is never registered or selected by configuration.

Tests can explicitly supply it to negotiation:

```ts
const adapter = createDataCompressionAdapter(options, {
  createAdapter: (options) => createNodeZstdAdapter(options)
});
```

The example compresses string-valued `PUT` data only. It checks the UTF-8 size before invoking
Zstd, and keeps the original row when compression does not save enough serialized bytes.
It copies only modified entries and batches, preserves accompanying completion lines, and reports
the exact BSON size correction. For string `data` replaced with binary `c`, that correction is
`inputBytes - compressedBytes + 3`, accounting for the different field names and BSON framing.

The configurable example defaults are level 1, a 1024-byte minimum input, and an 8-byte minimum
saving. Compression is sequential within a batch to avoid flooding Node's shared worker pool.
The example has no dictionary state and does not persist compressed data.
