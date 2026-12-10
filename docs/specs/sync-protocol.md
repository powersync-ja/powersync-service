# Sync Protocol

This document is a work in progress - more details to be added over time.

## Data compression negotiation

The sync request may include `data_compression?: boolean | Record<string, unknown>`.
`true` and an object value (including `{}`) advertise support for Zstd row decompression.
`false` or an omitted field leaves row data uncompressed. Object properties are reserved for
future negotiation extensions and do not currently change compression behavior.

Data compression requires BSON. WebSockets use BSON; HTTP clients must select
`Accept: application/vnd.powersync.bson-stream`. Requesting data compression on a JSON
connection has no effect. This capability is independent of `Accept-Encoding` and transport
compression: either or both forms of compression may be used.

Server support is also optional, and clients must accept a mixture of plaintext and compressed
rows on a negotiated connection. The server can leave small rows or rows that do not benefit
from compression in plaintext.

# Sync stream

A sync stream contains the following messages:

## StreamingSyncCheckpoint

Format:

```ts
{
  checkpoint: {
    last_op_id: OpId;
    write_checkpoint?: OpId;
    buckets: BucketChecksum[];
  }
}
```

This indicates a new checkpoint is available, along with checksums for each bucket in the checkpoint.

`write_checkpoint` acknowledges a checkpoint request. The field keeps its legacy
name for backwards compatibility with older clients and servers.

This is typically (but not necessarily) be the first message in the response, and is often followed by StreamingSyncData and StreamingSyncCheckpointComplete (both optional).

## StreamingSyncCheckpointDiff

This has the same conceptual meaning as a StreamingSyncCheckpoint. It is an optimization to only send details for buckets that changed, instead of sending the entire checkpoint over.

Format:

```ts
{
  checkpoint_diff: {
    last_op_id: OpId;
    write_checkpoint?: OpId;
    updated_buckets: BucketChecksum[];
    removed_buckets: string[];
  }
}
```

Typically a sync stream would contain a single StreamingSyncCheckpoint, and then after that only StreamingSyncCheckpointDiff messages. However, the server may send any number of StreamingSyncCheckpoint messags after that, each time "resetting" the checkpoint state.

## StreamingSyncData

This message contains data for a single bucket.

Format:

```ts
{
  data: SyncBucketData;
}
```

While this data is typically associated with the last checkpoint sent, it may be sent at any other time, and may contain data outside the last checkpoint boundaries.

## StreamingSyncCheckpointComplete

This message indicates that all data has been sent for the last checkpoint.

Format:

```ts
{
  checkpoint_complete: {
    last_op_id: OpId;
  }
}
```

`last_op_id` here _must_ match the `last_op_id` of the last `StreamingSyncCheckpoint` or `StreamingSyncCheckpointDiff` message sent.

It is not required to have one `StreamingSyncCheckpointComplete` message for every `StreamingSyncCheckpoint` or `StreamingSyncCheckpointDiff`. In some cases, a checkpoint may be invalidated while data were being sent, in which case no matching `StreamingSyncCheckpointComplete` will be sent. Instead, another `StreamingSyncCheckpoint` or `StreamingSyncCheckpointDiff` will be sent with a new checkpoint.

### StreamingSyncPartialCheckpointComplete

When a tracked checkpoint (from the last [checkpoint](#streamingsynccheckpoint) or [diff checkpoint](#streamingsynccheckpointdiff))
contains buckets in different priorities, the service sends ([data lines](#streamingsyncdata)) in priority order, starting with higher-priority
buckets.

Between data lines of different priorities, the service emits a partial checkpoint complete message:

Format:

```ts
{
  partial_checkpoint_complete: {
    last_op_id: OpId;
    priority: BucketPriority /* 0 | 1 | 2 | 3 */;
  }
}
```

Clients can use this to sync changes for a subset of buckets before having to download everything else.

> [!IMPORTANT]
> Buckets with the highest priority `0` [behave differently](https://docs.powersync.com/sync/streams/prioritized-sync#special-case-priority-0)
> on the client. Clients need to recognize the case where a checkpoint consists of priority `0` buckets only, as no partial complete
> message is sent in that case.

Additionally, the service _may_ interrupt sending lower-priority data lines once a change in a higher-priority bucket is detected.
In this cases, a new `StreamingSyncCheckpointDiff` line is sent before a (partial) complete message.

## StreamingSyncKeepalive

Serves as both a general keepalive message to keep the stream open, and an indication of how long before the current token expires.

Format:

```ts
{
  token_expires_in: number;
}
```

## StreamingSyncDictionary

The BSON compression protocol defines a dictionary message:

```ts
{
  dictionary: {
    id: UUID; // Native BSON binary subtype 4, not a UUID string.
    dictionary: Uint8Array;
  }
}
```

`id` is globally unique and must identify immutable dictionary contents. The default dictionary
reference `SyncBucketData.dict` and the per-operation override `OplogEntry.dict` use the same
native BSON UUID representation. A referenced dictionary must have been sent earlier in the
connection. A missing dictionary is an error requiring disconnection and retry. If neither
reference is present, the compressed row uses no dictionary.

The dictionary contents include the Zstd dictionary header and its numeric Dictionary_ID,
which must be at least 32768 and less than 2³¹. That numeric ID is distinct from the BSON UUID.
A frame's numeric ID, if present, must match the referenced dictionary; it does not select the
dictionary. Without a dictionary reference, it must be zero or omitted.

These types define the wire representation for compression adapters. The Node example does
not train, emit, or reference dictionaries.

# Bucket operations

## PUT

Includes contents for an entire row.

The row is uniquely identified using the combination of (object_type, object_id, subkey).

Another PUT or REMOVE operation with the same `(object_type, object_id, subkey)` _replaces_
this operation.

Another PUT or REMOVE operation with the same `(object_type, object_id, subkey)` but a different `subkey` _does not_ directly replace this one, and may exist concurrently.

Format:

```ts
{
  op_id: OpId;
  op: 'PUT';
  object_type: string;
  object_id: string;
  data: string;
  checksum: number;
  subkey?: string;
}
```

On a negotiated BSON connection, `c: Uint8Array` may replace `data`. The fields are mutually
exclusive. `c` contains one or more Zstandard frames whose decompressed bytes are the exact
UTF-8 JSON previously carried by `data`. Checksums, operation IDs, and other operation metadata
are unchanged. BSON encodes `c` as binary, not base64 text.

The Node example supports dictionaryless compression only. It emits no dictionary reference or
dictionary message, and its frame's Zstd Dictionary_ID is zero or omitted.

## REMOVE

Indicates that a row is removed from a bucket.

The row is uniquely identified using the combination of (object_type, object_id, subkey).

Another PUT or REMOVE operation with the same `(object_type, object_id, subkey)` _replaces_
this operation.

Format:

```ts
{
  op_id: OpId;
  op: 'REMOVE';
  object_type: string;
  object_id: string;
  checksum: number;
  subkey?: string;
}
```

## MOVE

Indicates a "tombstone" operation - an operation that has been replaced by another one.
The checksum of the operation is unchanged.

Format:

```ts
{
  op_id: OpId;
  op: 'MOVE';
  checksum: number;
}
```

A previous iteration of the protocol included an optional `data: '{"target": OpId}'` field. This was to indicate a checkpoint is not valid unless its op_id is greater than or equal to the target. Now, the server is responsible for invalidating checkpoints in those cases, by not sending a `CheckpointComplete` in that case.

## CLEAR

Indicates a "reset point" of a bucket. All operations prior to this bucket must be removed.

If the client has any active PUT operations prior to a CLEAR operation, those should effectively be converted into REMOVE operations.

The checksum of this operation is equal to the combined checksum of all prior operations it replaced.

Format:

```ts
{
  op_id: OpId;
  op: 'CLEAR';
  checksum: number;
}
```
