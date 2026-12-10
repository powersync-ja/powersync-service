import { JSONBig, JsonContainer } from '@powersync/service-jsonbig';
import { BucketPriority, HydratedSyncConfig, ResolvedBucket, SqliteJsonValue } from '@powersync/service-sync-rules';
import { setTimeout as sleep } from 'node:timers/promises';

import * as auth from '../auth/auth-index.js';
import * as storage from '../storage/storage-index.js';
import * as util from '../util/util-index.js';

import { Logger, logger as defaultLogger } from '@powersync/lib-services-framework';
import { mergeAsyncIterables } from '../streams/streams-index.js';
import { PerformanceTracer, type Span } from '../tracing/PerformanceTracer.js';
import { BucketChecksumState, CheckpointLine, type SyncCheckpointTraceCategory } from './BucketChecksumState.js';
import { OperationsSentStats, RequestTracker, statsForBatch } from './RequestTracker.js';
import { SyncContext } from './SyncContext.js';
import { TokenStreamOptions, acquireSemaphoreAbortable, isAbortError, settledPromise, tokenStream } from './util.js';

type CheckpointTiming = Record<string, number>;

interface ActiveCheckpointTrace {
  tracer: PerformanceTracer<SyncCheckpointTraceCategory>;
  span: Span;
}

interface CheckpointAndLine {
  checkpoint: storage.ReplicationCheckpoint;
  line: CheckpointLine | null;
  trace: ActiveCheckpointTrace | null;
}

export interface SyncStreamParameters {
  syncContext: SyncContext;
  bucketStorage: storage.SyncRulesBucketStorage;
  syncRules: HydratedSyncConfig;
  params: util.StreamingSyncRequest;
  token: auth.JwtPayload;
  logger?: Logger;
  isEncodingAsBson: boolean;
  /**
   * If this signal is aborted, the stream response ends as soon as possible, without error.
   */
  signal?: AbortSignal;
  tokenStreamOptions?: Partial<TokenStreamOptions>;

  tracker: RequestTracker;
}

export async function* streamResponse(options: SyncStreamParameters): AsyncIterable<util.StreamingSyncBatch> {
  const {
    syncContext,
    bucketStorage,
    syncRules,
    params,
    token,
    tokenStreamOptions,
    tracker,
    signal,
    isEncodingAsBson
  } = options;
  const logger = options.logger ?? defaultLogger;

  try {
    // Merge the two streams, and abort as soon as one of the streams ends or the consumer stops.
    const merged = mergeAsyncIterables(
      [
        (signal) => {
          const source = streamResponseInner(
            syncContext,
            bucketStorage,
            syncRules,
            params,
            token,
            tracker,
            signal,
            logger,
            isEncodingAsBson
          );
          if (syncContext.createSyncStreamAdapter == null) {
            return source;
          }
          const adapter = syncContext.createSyncStreamAdapter({
            params,
            isEncodingAsBson,
            signal,
            reportDataSyncedBytesDiff: (diff) => tracker.addDataSyncedBytesDiff(diff)
          });
          return adapter.transform(source);
        },
        (signal) => tokenStream(token, signal, tokenStreamOptions)
      ],
      signal
    );

    yield* merged;
  } catch (e) {
    // Parent cancellation ends this response normally, even when its reason is not an AbortError.
    // Match the reason itself so unrelated iteration or cleanup failures still propagate.
    if (isAbortError(e) || (signal?.aborted && Object.is(e, signal.reason))) {
      return;
    } else {
      throw e;
    }
  }
}

async function* streamResponseInner(
  syncContext: SyncContext,
  bucketStorage: storage.SyncRulesBucketStorage,
  syncRules: HydratedSyncConfig,
  params: util.StreamingSyncRequest,
  tokenPayload: auth.JwtPayload,
  tracker: RequestTracker,
  signal: AbortSignal,
  logger: Logger,
  isEncodingAsBson: boolean
): AsyncGenerator<util.StreamingSyncBatch> {
  const checkpointUserId = util.checkpointUserId(tokenPayload.userIdString, params.client_id);

  const checksumState = new BucketChecksumState({
    syncContext,
    bucketStorage,
    syncRules,
    tokenPayload,
    syncRequest: params,
    logger: logger
  });
  // A checkpoint read or calculation can be pending while a data batch fails.
  // Aborting this on cleanup stops that work once in-flight storage reads finish, so the
  // watcher subscription is released instead of waiting for another checkpoint to arrive.
  // See the cleanup in the finally block below.
  const checkpointWatchController = new AbortController();
  const checkpointSignal = AbortSignal.any([signal, checkpointWatchController.signal]);
  const stream = bucketStorage.watchCheckpointChanges({
    user_id: checkpointUserId,
    signal: checkpointSignal
  });
  const newCheckpoints = stream[Symbol.asyncIterator]();

  async function waitForNewCheckpointLine(): Promise<IteratorResult<CheckpointAndLine>> {
    const next = await newCheckpoints.next();
    if (next.done) {
      return { done: true, value: undefined };
    }
    const cp = next.value.base;

    const tracer = new PerformanceTracer<SyncCheckpointTraceCategory>(`sync checkpoint ${cp.checkpoint}`);
    const trace = {
      tracer,
      span: tracer.span('checkpoint')
    };

    try {
      const line = await checksumState.buildNextCheckpointLine(next.value, trace.tracer, checkpointSignal);
      return { done: false, value: { checkpoint: cp, line, trace: line == null ? null : trace } };
    } catch (e) {
      if (e instanceof storage.CheckpointChecksumInvalidatedError) {
        // The checksum was not usable, so buildNextCheckpointLine has not advanced
        // the connection state. Drop this candidate and wait for a checkpoint that
        // is not split by a compaction-produced bucket-data document.
        // This is different from other checkpoint_invalidated cases in that we hit
        // this during checksum calculation, instead of on data read.
        trace.span.end();
        checksumState.invalidateChecksumBaseline();
        logger.info(`checkpoint_invalidated: ${cp.checkpoint}`, {
          reason: 'compacted_before_checkpoint_line',
          bucket: e.bucket,
          checkpoint: cp.checkpoint,
          user_id: tokenPayload.userIdJson
        });
        return { done: false, value: { checkpoint: cp, line: null, trace: null } };
      }
      // Only end the span if we error. If we return normally, we pass ownership on to the caller.
      trace.span.end();
      throw e;
    }
  }

  function checkpointLogDetails(cp: storage.ReplicationCheckpoint) {
    return {
      checkpoint: cp.checkpoint,
      user_id: tokenPayload.userIdJson,
      ...tracker.getIncrementalCheckpointStats()
    };
  }

  let activeCheckpoint: { checkpoint: storage.ReplicationCheckpoint; trace: ActiveCheckpointTrace } | null = null;
  let iterationFailure: { error: unknown } | undefined;
  let nextCheckpointPromise: Promise<PromiseSettledResult<IteratorResult<CheckpointAndLine>>> | undefined;

  try {
    do {
      if (!nextCheckpointPromise) {
        // Wrap in a settledPromise, so that abort errors after the parent stopped iterating
        // does not result in uncaught errors.
        nextCheckpointPromise = settledPromise(waitForNewCheckpointLine());
      }
      const next = await nextCheckpointPromise;
      nextCheckpointPromise = undefined;
      if (next.status == 'rejected') {
        throw next.reason;
      }
      if (next.value.done) {
        break;
      }
      const line = next.value.value.line;
      if (line == null) {
        // No update to sync
        continue;
      }
      const trace = next.value.value.trace!;
      const checkpoint = next.value.value.checkpoint;
      const tracer = trace.tracer;
      activeCheckpoint = { checkpoint, trace };

      const { checkpointLine, bucketsToFetch, bucketDataRequestHint } = line;

      // Since yielding can block, we update the state just before yielding the checkpoint batch.
      line.advance();
      if (bucketsToFetch.length === 0) {
        // Nothing needs downloading, so completion is already known. Emit both lines now.
        {
          using _ = tracer.span('sending', 'checkpoint');
          yield [
            checkpointLine,
            {
              checkpoint_complete: { last_op_id: util.internalToExternalOpId(checkpoint.checkpoint) }
            }
          ];
        }
        logger.info(`checkpoint_complete: ${checkpoint.checkpoint}`, {
          ...checkpointLogDetails(checkpoint),
          ms: getCheckpointTraceTimings(trace.span)
        });
        activeCheckpoint = null;
        await pauseBetweenCheckpoints(signal);
        continue;
      }
      {
        using _ = tracer.span('sending', 'checkpoint');
        yield [checkpointLine];
      }

      // Start syncing data for buckets up to the checkpoint. As soon as we have completed at least one priority and
      // at least 1000 operations, we also start listening for new checkpoints concurrently. When a new checkpoint comes
      // in while we're still busy syncing data for lower priorities, interrupt the current operation and start syncing
      // the new checkpoint.
      const abortCheckpointController = new AbortController();
      let syncedOperations = 0;

      let checkpointResult: CheckpointResult | null = null;

      const abortCheckpointSignal = AbortSignal.any([abortCheckpointController.signal, signal]);

      const bucketsByPriority = [...Map.groupBy(bucketsToFetch, (bucket) => bucket.priority).entries()];
      bucketsByPriority.sort((a, b) => a[0] - b[0]); // Sort from high to lower priorities
      const lowestPriority = bucketsByPriority.at(-1)?.[0];

      // Ensure that we have at least one priority batch: After sending the checkpoint line, clients expect to
      // receive a sync complete message after the synchronization is done (which happens in the last
      // bucketDataInBatches iteration). Without any batch, the line is missing and clients might not complete their
      // sync properly.
      const priorityBatches: [BucketPriority | null, ResolvedBucket[]][] = bucketsByPriority;
      if (priorityBatches.length == 0) {
        priorityBatches.push([null, []]);
      }

      function maybeRaceForNewCheckpoint() {
        if (syncedOperations >= 1000 && nextCheckpointPromise === undefined) {
          nextCheckpointPromise = (async () => {
            while (true) {
              const next = await settledPromise(waitForNewCheckpointLine());
              if (next.status == 'rejected') {
                if (isAbortError(next.reason)) {
                  checkpointResult = { result: 'invalidated', invalidationReason: 'checkpoint_cancelled' };
                } else {
                  checkpointResult = { result: 'invalidated', invalidationReason: 'checkpoint_error' };
                }
                abortCheckpointController.abort();
              } else if (!next.value.done) {
                if (next.value.value.line == null) {
                  // There's a new checkpoint that doesn't affect this sync stream. Keep listening, but don't
                  // interrupt this batch.
                  continue;
                }

                // A new sync line can be emitted. Stop running the bucketDataInBatches() iterations, making the
                // main flow reach the new checkpoint.
                checkpointResult = { result: 'invalidated', invalidationReason: 'checkpoint_superseded' };
                abortCheckpointController.abort();
              }

              return next;
            }
          })();
        }
      }

      function markOperationsSent(stats: OperationsSentStats) {
        syncedOperations += stats.total;
        tracker.addOperationsSynced(stats);
        maybeRaceForNewCheckpoint();
      }

      // This incrementally updates dataBuckets with each individual bucket position.
      // At the end of this, we can be sure that all buckets have data up to the checkpoint.
      for (const [priority, buckets] of priorityBatches) {
        const isLast = priority === lowestPriority;
        if (abortCheckpointSignal.aborted) {
          break;
        }

        const batchResult = yield* bucketDataInBatches({
          syncContext: syncContext,
          bucketStorage: bucketStorage,
          checkpoint,
          bucketsToFetch: buckets,
          requestHint: bucketDataRequestHint,
          checkpointLine: line,
          legacyDataLines: !isEncodingAsBson && params.raw_data != true,
          onRowsSent: markOperationsSent,
          abort_connection: signal,
          abort_batch: abortCheckpointSignal,
          userIdForLogs: tokenPayload.userIdJson,
          // Passing null here will emit a full sync complete message at the end. If we pass a priority, we'll emit a partial
          // sync complete message instead.
          forPriority: !isLast ? priority : null,
          logger,
          tracer
        });
        if (batchResult?.result == 'partial_checkpoint_complete') {
          // We don't specifically include timing details here, since that would end the span.
          // Timings are included in the checkpoint_complete following this.
          logger.info(`partial_checkpoint_complete: ${checkpoint.checkpoint}`, {
            priority,
            ...checkpointLogDetails(checkpoint)
          });
        } else if (batchResult?.result != null) {
          checkpointResult = batchResult;
          break;
        }
      }

      if (checkpointResult?.result == 'checkpoint_complete') {
        logger.info(`checkpoint_complete: ${checkpoint.checkpoint}`, {
          // Incremental stats since the last checkpoint_complete, partial_checkpoint_complete or checkpoint_invalidated
          ...checkpointLogDetails(checkpoint),
          // Timings since the last checkpoint or checkpoint_diff
          ms: getCheckpointTraceTimings(trace.span)
        });
      } else if (checkpointResult?.result == 'invalidated') {
        // A new checkpoint and checkpoint_complete should follow soon, but we log the stats already
        logger.info(`checkpoint_invalidated: ${checkpoint.checkpoint}`, {
          reason: checkpointResult.invalidationReason,
          ...checkpointLogDetails(checkpoint),
          ms: getCheckpointTraceTimings(trace.span)
        });
      }
      if (checkpointResult != null) {
        activeCheckpoint = null;
      }

      await pauseBetweenCheckpoints(abortCheckpointSignal);
    } while (!signal.aborted);
  } catch (error) {
    iterationFailure = { error };
    throw error;
  } finally {
    if (activeCheckpoint != null) {
      const { checkpoint, trace } = activeCheckpoint;
      logger.info(`checkpoint_interrupted: ${checkpoint.checkpoint}`, {
        ...checkpointLogDetails(checkpoint),
        ms: getCheckpointTraceTimings(trace.span)
      });
    }

    await closeCheckpointWatcher(checkpointWatchController, newCheckpoints, nextCheckpointPromise, iterationFailure);
  }
}

/**
 * Yield to the event loop between checkpoints, stopping the delay on supersession or disconnect.
 */
async function pauseBetweenCheckpoints(signal: AbortSignal): Promise<void> {
  try {
    await sleep(10, undefined, { signal });
  } catch (error) {
    if (!isAbortError(error)) {
      throw error;
    }
  }
}

async function closeCheckpointWatcher(
  controller: AbortController,
  watcher: AsyncIterator<unknown>,
  pending: Promise<PromiseSettledResult<IteratorResult<CheckpointAndLine>>> | undefined,
  iterationFailure?: { error: unknown }
): Promise<void> {
  // The abort makes a pending next() settle as soon as the storage watcher observes it,
  // releasing the subscription. return() is still needed for the case where there is no
  // pending next(): the watcher is then suspended at a yield and never observes the abort.
  // Abort before awaiting return(): async generators queue it behind a pending next().
  // This ordering prevents the connection stall fixed in #773, without detaching cleanup.
  controller.abort(iterationFailure?.error);
  // A pending read can fail in the watcher's finally block while its queued return() succeeds.
  // Observe both results so that cleanup failures are not silently lost.
  const [closed, read] = await Promise.all([settledPromise(Promise.resolve().then(() => watcher.return?.())), pending]);
  const errors = iterationFailure ? [iterationFailure.error] : [];
  for (const result of [closed, read]) {
    if (result?.status === 'rejected' && !isAbortError(result.reason) && !errors.includes(result.reason)) {
      errors.push(result.reason);
    }
  }
  if (read?.status === 'fulfilled' && !read.value.done) {
    read.value.value.trace?.span.end();
  }
  if (errors.length > 1) {
    throw new AggregateError(errors, 'Checkpoint iteration and cleanup both failed', { cause: errors[0] });
  } else if (errors.length === 1) {
    throw errors[0];
  }
}

interface BucketDataRequest {
  syncContext: SyncContext;
  bucketStorage: storage.SyncRulesBucketStorage;
  checkpoint: storage.ReplicationCheckpoint;
  requestHint: storage.BucketRequestHint;
  /** Contains current bucket state. Modified by the request as data is sent. */
  checkpointLine: CheckpointLine;
  /** Subset of checkpointLine.bucketsToFetch, filtered by priority. */
  bucketsToFetch: ResolvedBucket[];
  /** Whether data lines should be encoded in a legacy format where {@link util.OplogEntry.data} is a nested object. */
  legacyDataLines: boolean;
  /** Signals that the connection was aborted and that streaming should stop ASAP. */
  abort_connection: AbortSignal;
  /**
   * Signals that higher-priority batches are available. The current batch can stop at a sensible point.
   * This signal also fires when abort_connection fires.
   */
  abort_batch: AbortSignal;
  /** User id for debug purposes, not for sync config. */
  userIdForLogs?: SqliteJsonValue;
  forPriority: BucketPriority | null;
  onRowsSent: (stats: OperationsSentStats) => void;
  logger: Logger;
  tracer: PerformanceTracer<SyncCheckpointTraceCategory>;
}

type CheckpointResult =
  | { result: 'partial_checkpoint_complete' }
  | { result: 'checkpoint_complete' }
  | {
      result: 'invalidated';
      invalidationReason: 'compacted' | 'checkpoint_error' | 'checkpoint_superseded' | 'checkpoint_cancelled';
    };

/**
 * Build completion only when the current checkpoint (or priority) is known to be fully downloaded.
 */
function checkpointCompletion(request: BucketDataRequest): {
  line: util.StreamingSyncCheckpointComplete | util.StreamingSyncCheckpointPartiallyComplete;
  result: CheckpointResult;
} {
  const last_op_id = util.internalToExternalOpId(request.checkpoint.checkpoint);
  if (request.forPriority != null) {
    return {
      line: { partial_checkpoint_complete: { last_op_id, priority: request.forPriority } },
      result: { result: 'partial_checkpoint_complete' }
    };
  }
  return { line: { checkpoint_complete: { last_op_id } }, result: { result: 'checkpoint_complete' } };
}

async function* bucketDataInBatches(
  request: BucketDataRequest
): AsyncGenerator<util.StreamingSyncBatch, CheckpointResult | null> {
  while (!request.abort_batch.aborted) {
    // The code below is functionally the same as this for-await loop below.
    // However, the for-await loop appears to have a memory leak, so we avoid it.
    // for await (const batch of bucketDataBatch(request)) {
    //   yield batch;
    // }
    const iter = bucketDataBatch(request);
    try {
      while (true) {
        const { value, done: iterDone } = await iter.next();
        if (iterDone) {
          if (value != null) {
            return value;
          }
          break;
        } else {
          using _ = request.tracer.span('sending', 'data');
          yield value;
        }
      }
    } finally {
      await iter.return(null);
    }
  }
  return null;
}

/**
 * Extracted as a separate internal function just to avoid memory leaks.
 */
async function* bucketDataBatch(
  request: BucketDataRequest
): AsyncGenerator<util.StreamingSyncBatch, CheckpointResult | null> {
  const {
    syncContext,
    bucketStorage: storage,
    checkpoint,
    requestHint,
    bucketsToFetch,
    checkpointLine,
    legacyDataLines,
    abort_connection,
    abort_batch,
    onRowsSent,
    logger
  } = request;

  const tracer = request.tracer;
  let checkpointInvalidated = false;

  const acquired = await tracer.span('acquiring_lock').with(async () => {
    return acquireSemaphoreAbortable(syncContext.syncSemaphore, AbortSignal.any([abort_batch]));
  });
  if (acquired === 'aborted') {
    return null;
  }

  const [, release] = acquired;
  try {
    using _ = tracer.span('bucket_data');
    let has_more = false;
    // Optimization: Only fetch buckets for which the checksums have changed since the last checkpoint
    // For the first batch, this will be all buckets.
    const filteredBuckets = checkpointLine.getFilteredBucketPositions(bucketsToFetch);
    const dataBatches = storage.getBucketDataBatch(checkpoint, filteredBuckets, {
      requestHint,
      tracer,
      // Checkpoint supersession is a cooperative batch handoff. Only abort
      // in-flight storage work when the connection itself is closed.
      signal: abort_connection
    });
    for await (let chunk of dataBatches) {
      // Abort in current batch if the connection is closed
      if (abort_connection.aborted) {
        return null;
      }
      const { chunkData: r, targetOp } = chunk;
      if (r.has_more) {
        has_more = true;
      }
      if (targetOp != null && targetOp > checkpoint.checkpoint) {
        checkpointInvalidated = true;
      }
      if (r.data.length == 0) {
        // An empty chunk is not sent to the client, but may still report progress:
        // storage can emit an empty chunk for a bucket that has no operations in the
        // requested range, and its position must advance so the bucket is not
        // re-requested indefinitely.
        checkpointLine.updateBucketPosition({
          bucket: r.bucket,
          nextAfter: BigInt(r.next_after),
          hasMore: r.has_more
        });
        if (chunk.requestHasMore != null) {
          has_more = chunk.requestHasMore;
          break;
        }
        continue;
      }
      logger.debug(`Sending data for ${r.bucket}`);

      const line = legacyDataLines
        ? // We need to preserve the embedded data exactly, so this uses a JsonContainer
          // and JSONBig to stringify.
          JSONBig.stringify({
            data: transformLegacyResponse(r)
          } satisfies util.StreamingSyncData)
        : // We can send the object as-is, which will be converted to JSON or BSON by a downstream transformer.
          ({ data: r } satisfies util.StreamingSyncData);

      if (chunk.requestHasMore === false && !checkpointInvalidated) {
        // Storage already knows this is the final chunk. Do not read again or hold data over DB work.
        // This also helps to combine the final data chunk with the checkpoint_complete line in one batch,
        // instead of sending the checkpoint_complete in the next data frame.
        onRowsSent(statsForBatch(r));
        checkpointLine.updateBucketPosition({ bucket: r.bucket, nextAfter: BigInt(r.next_after), hasMore: false });
        const completion = checkpointCompletion(request);
        yield [line, completion.line];
        // Release the final data batch from downstream iterators before waiting for another checkpoint.
        yield [];
        return completion.result;
      }

      yield [line];

      // IMPORTANT: This does not affect the output stream, but is used to flush
      // iterator memory in case if large data sent.
      yield [];

      onRowsSent(statsForBatch(r));

      checkpointLine.updateBucketPosition({ bucket: r.bucket, nextAfter: BigInt(r.next_after), hasMore: r.has_more });

      if (chunk.requestHasMore != null) {
        has_more = chunk.requestHasMore;
        break;
      }

      // Check if syncing bucket data is supposed to stop before fetching more data
      // from storage.
      if (abort_batch.aborted) {
        return null;
      }
    }

    if (!has_more) {
      if (checkpointInvalidated) {
        // Checkpoint invalidated by a CLEAR or MOVE op.
        // Don't send the checkpoint_complete line in this case.
        // More data should be available immediately for a new checkpoint.
        yield [];
        return { result: 'invalidated', invalidationReason: 'compacted' };
      } else {
        const completion = checkpointCompletion(request);
        yield [completion.line];
        return completion.result;
      }
    }
  } finally {
    release();
  }
  return null;
}

function getCheckpointTraceTimings(span: Span): CheckpointTiming {
  const timings = span.end();
  const result: CheckpointTiming = {};
  for (let key in timings) {
    addTiming(result, key, timings[key]);
  }
  addTiming(result, 'other', span.selfDuration);
  addTiming(result, 'total', span.endAt - span.startAt);
  return result;
}

function addTiming(timings: CheckpointTiming, key: string, durationMicros: number) {
  const ms = Math.round(durationMicros / 1000);
  if (ms > 0) {
    timings[key] = (timings[key] ?? 0) + ms;
  }
}

function transformLegacyResponse(bucketData: util.SyncBucketData): util.SyncBucketData<util.ProtocolOplogData> {
  return {
    ...bucketData,
    data: bucketData.data.map((entry) => {
      if (entry.c != null) {
        return { ...entry, checksum: BigInt(entry.checksum) };
      }
      return {
        ...entry,
        data: entry.data == null ? null : new JsonContainer(entry.data as string),
        checksum: BigInt(entry.checksum)
      };
    })
  };
}
