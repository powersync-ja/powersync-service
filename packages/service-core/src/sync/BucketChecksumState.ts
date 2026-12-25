import {
  BucketParameterQuerier,
  BucketPriority,
  BucketSource,
  BucketSourceType,
  HydratedSyncConfig,
  mergeBuckets,
  QuerierError,
  RequestedStream,
  RequestParameters,
  ResolvedBucket
} from '@powersync/service-sync-rules';

import * as storage from '../storage/storage-index.js';
import * as util from '../util/util-index.js';

import {
  logger as defaultLogger,
  ErrorCode,
  Logger,
  ServiceAssertionError,
  ServiceError
} from '@powersync/lib-services-framework';
import { JwtPayload } from '../auth/JwtPayload.js';
import { ParameterSetLimitExceededError } from '../storage/storage-index.js';
import { PerformanceTracer } from '../tracing/PerformanceTracer.js';
import { SyncContext } from './SyncContext.js';
import { getIntersection, hasIntersection } from './util.js';

export type SyncCheckpointTraceCategory =
  // buildNextCheckpointLine, excluding parameter computation and checksum lookups
  | 'checkpoint'
  // Parameter lookups
  | 'parameters'
  // Checksum calculations
  | 'checksum'
  // Waiting for a data lock to become available
  | 'acquiring_lock'
  // Data fetches. Holds one data lock for this period.
  | 'bucket_data'
  // Sending data to client, may include serialization overhead. Holds one data lock for this period in most cases.
  | 'sending'
  // Time spent reading concurrent S3 requests, counted once per batch.
  | 's3';

export interface BucketChecksumStateOptions {
  syncContext: SyncContext;
  bucketStorage: BucketChecksumStateStorage;
  syncRules: HydratedSyncConfig;
  tokenPayload: JwtPayload;
  syncRequest: util.StreamingSyncRequest;
  logger?: Logger;
}

type BucketSyncState = {
  start_op_id: util.InternalOpId;
};

/**
 * Represents the state of the checksums and data for a specific connection.
 *
 * Handles incrementally re-computing checkpoints.
 */
export class BucketChecksumState {
  private readonly context: SyncContext;
  private readonly bucketStorage: BucketChecksumStateStorage;

  /**
   * Bucket state of bucket id -> op_id.
   * This starts with the state from the client. May contain buckets that the user do not have access to (anymore).
   *
   * This is always updated in-place.
   */
  public readonly bucketDataPositions = new Map<string, BucketSyncState>();

  /**
   * Last checksums sent to the client. We keep this to calculate checkpoint diffs.
   */
  private lastChecksums: util.ChecksumMap | null = null;
  private lastWriteCheckpoint: bigint | null = null;
  /**
   * The next storage checkpoint diff may be relative to a checksum-invalidated
   * checkpoint that was never sent to the client. Re-check every bucket once
   * instead of applying that diff to the last client-visible checksums.
   */
  private forceFullChecksumForNextCheckpoint = false;
  /**
   * Once we've sent the first full checkpoint line including all {@link util.Checkpoint.streams} that the user is
   * subscribed to, we keep an index of the stream names to their index in that array.
   *
   * This is used to compress the representation of buckets in `checkpoint` and `checkpoint_diff` lines: For buckets
   * that are part of legacy Sync Rules or default streams, we need to include the name of the defining bucket definition or stream
   * yielding that bucket (so that clients can track progress for default streams).
   * But instead of sending the name for each bucket, we use the fact that it's part of the streams array and only send
   * their index, reducing the size of those messages.
   */
  private streamNameToIndex: Map<string, number> | null = null;

  private readonly parameterState: BucketParameterState;

  /**
   * Keep track of buckets that need to be downloaded. This is specifically relevant when
   * partial checkpoints are sent.
   */
  private pendingBucketDownloads = new Set<string>();

  private readonly logger: Logger;

  constructor(options: BucketChecksumStateOptions) {
    this.context = options.syncContext;
    this.bucketStorage = options.bucketStorage;
    this.logger = options.logger ?? defaultLogger;
    this.parameterState = new BucketParameterState(
      options.syncContext,
      options.bucketStorage,
      options.syncRules,
      options.tokenPayload,
      options.syncRequest,
      this.logger
    );
    this.bucketDataPositions = new Map();

    for (let { name, after: start } of options.syncRequest.buckets ?? []) {
      this.bucketDataPositions.set(name, { start_op_id: BigInt(start) });
    }
  }

  invalidateChecksumBaseline() {
    this.forceFullChecksumForNextCheckpoint = true;
  }

  /**
   * Build a new checkpoint line for an underlying storage checkpoint update if any buckets have changed.
   *
   * This call is idempotent - no internal state is updated directly when this is called.
   *
   * When the checkpoint line is sent to the client, call `CheckpointLine.advance()` to update the internal state.
   * A line may be safely discarded (not sent to the client) if `advance()` is not called.
   * Cancellation is checked between storage reads; in-flight reads are allowed to finish.
   *
   * @param next The updated checkpoint
   * @returns A {@link CheckpointLine} if any of the buckets watched by this connected was updated, or otherwise `null`.
   */
  async buildNextCheckpointLine(
    next: storage.StorageCheckpointUpdate,
    tracer?: PerformanceTracer<SyncCheckpointTraceCategory>,
    signal?: AbortSignal
  ): Promise<CheckpointLine | null> {
    tracer ??= new PerformanceTracer<SyncCheckpointTraceCategory>(`sync checkpoint ${next.base.checkpoint}`);

    const { writeCheckpoint, base } = next;
    const userIdForLogs = this.parameterState.syncParams.userId;

    const storage = this.bucketStorage;

    const update = await this.parameterState.getCheckpointUpdate(next, tracer, signal);
    signal?.throwIfAborted();
    const { buckets: allBuckets, updatedBuckets, usedParameterResults } = update;
    const forceFullChecksum = this.forceFullChecksumForNextCheckpoint;

    /** Set of all buckets in this checkpoint. */
    const bucketDescriptionMap = new Map(allBuckets.map((b) => [b.bucket, b]));

    if (bucketDescriptionMap.size > this.context.maxBuckets) {
      const error = new ServiceError(
        ErrorCode.PSYNC_S2305,
        `Too many buckets: ${bucketDescriptionMap.size} (limit of ${this.context.maxBuckets})`
      );

      let errorMessage = error.message;
      const logData: any = {
        checkpoint: next.base.checkpoint,
        user_id: this.parameterState.syncParams.userId,
        buckets: allBuckets.length
      };

      // Count buckets per definition.
      const bucketsByDefinition = new Map<string, number>();
      for (const bucket of bucketDescriptionMap.values()) {
        const definition = bucket.definition;
        const count = bucketsByDefinition.get(definition) ?? 0;
        bucketsByDefinition.set(definition, count + 1);
      }
      // Only 1 type is allowed per sync config
      const bucketSourceType = this.parameterState.syncRules.bucketSourceDefinitions[0].type;
      const breakdown = formatBucketDefinitionBreakdown(bucketsByDefinition, bucketSourceType);
      errorMessage += breakdown.message;
      logData.buckets_by_definition = breakdown.countsByDefinition;

      this.logger.error(errorMessage, logData);
      throw error;
    }

    let checksumMap: util.ChecksumMap;
    if (!forceFullChecksum && updatedBuckets != INVALIDATE_ALL_BUCKETS) {
      if (this.lastChecksums == null) {
        throw new ServiceAssertionError(`Bucket diff received without existing checksums`);
      }

      // Re-check updated buckets only
      let checksumLookups: storage.BucketChecksumRequest[] = [];
      let hasNewBucket = false;

      let newChecksums = new Map<string, util.BucketChecksum>();
      for (let desc of bucketDescriptionMap.values()) {
        if (!updatedBuckets.has(desc.bucket)) {
          const existing = this.lastChecksums.get(desc.bucket);
          if (existing == null) {
            // If this happens, it means updatedBuckets did not correctly include all new buckets
            throw new ServiceAssertionError(`Existing checksum not found for bucket ${desc.bucket}`);
          }
          // Bucket is not specifically updated, and we have a previous checksum
          newChecksums.set(desc.bucket, existing);
        } else {
          checksumLookups.push({ bucket: desc.bucket, source: desc.source });
          hasNewBucket ||= !this.lastChecksums.has(desc.bucket);
        }
      }

      if (checksumLookups.length > 0) {
        const requestHint: storage.BucketRequestHint = hasNewBucket ? 'bulk' : 'incremental';
        let updatedChecksums: util.ChecksumMap;

        using _ = tracer.span('checksum');
        updatedChecksums = await storage.getChecksums(base, checksumLookups, { requestHint });

        for (let [bucket, value] of updatedChecksums.entries()) {
          newChecksums.set(bucket, value);
        }
      }
      checksumMap = newChecksums;
    } else {
      // Re-check all buckets
      const hasNewBucket =
        this.lastChecksums == null ||
        [...bucketDescriptionMap.values()].some((b) => !this.lastChecksums!.has(b.bucket));
      const requestHint: storage.BucketRequestHint = hasNewBucket ? 'bulk' : 'incremental';
      const bucketList = [...bucketDescriptionMap.values()].map((b) => ({
        bucket: b.bucket,
        source: b.source
      }));

      using _ = tracer.span('checksum');
      checksumMap = await storage.getChecksums(base, bucketList, { requestHint });
    }

    signal?.throwIfAborted();

    // Subset of buckets for which there may be new data in this batch.
    let bucketsToFetch: ResolvedBucket[];
    let bucketDataRequestHint: storage.BucketRequestHint;
    const newBucketDownloads = new Set<string>();

    let checkpointLine: util.StreamingSyncCheckpointDiff | util.StreamingSyncCheckpoint;

    // Log function that is deferred until the checkpoint line is sent to the client.
    let deferredLog: () => void;

    if (this.lastChecksums) {
      // TODO: If updatedBuckets is present, we can use that to more efficiently calculate a diff,
      // and avoid any unnecessary loops through the entire list of buckets.
      const diff = util.checksumsDiff(this.lastChecksums, checksumMap);
      const streamNameToIndex = this.streamNameToIndex!;

      if (
        this.lastWriteCheckpoint == writeCheckpoint &&
        diff.removedBuckets.length == 0 &&
        diff.updatedBuckets.length == 0
      ) {
        // No changes - don't send anything to the client
        if (forceFullChecksum) {
          this.forceFullChecksumForNextCheckpoint = false;
        }
        return null;
      }

      let generateBucketsToFetch = new Set<string>();
      for (let bucket of diff.updatedBuckets) {
        generateBucketsToFetch.add(bucket.bucket);
      }
      for (let bucket of this.pendingBucketDownloads) {
        // Bucket from a previous checkpoint that hasn't been downloaded yet.
        // If we still have this bucket, include it in the list of buckets to fetch.
        if (checksumMap.has(bucket)) {
          generateBucketsToFetch.add(bucket);
        }
      }

      const updatedBucketDescriptions = diff.updatedBuckets.map((e) => ({
        ...e,
        ...this.parameterState.translateResolvedBucket(bucketDescriptionMap.get(e.bucket)!, streamNameToIndex)
      }));
      bucketsToFetch = [...generateBucketsToFetch].map((b) => {
        return bucketDescriptionMap.get(b)!;
      });
      for (const bucket of diff.updatedBuckets) {
        if (!this.lastChecksums!.has(bucket.bucket)) {
          newBucketDownloads.add(bucket.bucket);
        }
      }
      bucketDataRequestHint = newBucketDownloads.size > 0 ? 'bulk' : 'incremental';

      deferredLog = () => {
        let message = `Updated checkpoint: ${base.checkpoint} | `;
        message += `write: ${writeCheckpoint} | `;
        message += `buckets: ${allBuckets.length} | `;
        message += `param_results: ${usedParameterResults} | `;
        message += `updated: ${limitedBuckets(diff.updatedBuckets, 20)} | `;
        message += `removed: ${limitedBuckets(diff.removedBuckets, 20)}`;
        logCheckpoint(
          this.logger,
          message,
          {
            checkpoint: base.checkpoint,
            user_id: userIdForLogs,
            buckets: allBuckets.length,
            updated: diff.updatedBuckets.length,
            removed: diff.removedBuckets.length
          },
          usedParameterResults
        );
      };

      checkpointLine = {
        checkpoint_diff: {
          last_op_id: util.internalToExternalOpId(base.checkpoint),
          write_checkpoint: writeCheckpoint ? String(writeCheckpoint) : undefined,
          removed_buckets: diff.removedBuckets,
          updated_buckets: updatedBucketDescriptions
        }
      } satisfies util.StreamingSyncCheckpointDiff;
    } else {
      deferredLog = () => {
        let message = `New checkpoint: ${base.checkpoint} | write: ${writeCheckpoint} | `;
        message += `buckets: ${allBuckets.length}`;
        message += ` | param_results: ${usedParameterResults}`;
        message += ` ${limitedBuckets(allBuckets, 20)}`;
        logCheckpoint(
          this.logger,
          message,
          {
            checkpoint: base.checkpoint,
            user_id: userIdForLogs,
            buckets: allBuckets.length
          },
          usedParameterResults
        );
      };
      bucketsToFetch = allBuckets;
      for (const bucket of bucketsToFetch) {
        newBucketDownloads.add(bucket.bucket);
      }
      bucketDataRequestHint = 'bulk';

      const subscriptions: util.StreamDescription[] = [];
      const streamNameToIndex = new Map<string, number>();
      this.streamNameToIndex = streamNameToIndex;

      for (const source of this.parameterState.syncRules.bucketSourceDefinitions) {
        if (this.parameterState.isSubscribedToStream(source)) {
          streamNameToIndex.set(source.name, subscriptions.length);

          subscriptions.push({
            name: source.name,
            is_default: source.subscribedToByDefault,
            errors:
              this.parameterState.streamErrors[source.name]?.map((e) => ({
                subscription: e.subscription?.opaque_id ?? 'default',
                message: e.message
              })) ?? []
          });
        }
      }

      checkpointLine = {
        checkpoint: {
          last_op_id: util.internalToExternalOpId(base.checkpoint),
          write_checkpoint: writeCheckpoint ? String(writeCheckpoint) : undefined,
          buckets: [...checksumMap.values()].map((e) => ({
            ...e,
            ...this.parameterState.translateResolvedBucket(bucketDescriptionMap.get(e.bucket)!, streamNameToIndex)
          })),
          streams: subscriptions
        }
      } satisfies util.StreamingSyncCheckpoint;
    }

    const pendingBucketDownloads = new Set(bucketsToFetch.map((b) => b.bucket));
    // Buckets for which everything up to this checkpoint has been read. These must not be requested again for this
    // checkpoint: storage can return the same empty chunk for them in every batch, for example when a compacted
    // document extends past the checkpoint.
    const completedBuckets = new Set<string>();

    let hasAdvanced = false;

    return {
      checkpointLine,
      bucketsToFetch,
      bucketDataRequestHint,
      advance: () => {
        hasAdvanced = true;
        // bucketDataPositions must be updated in-place - it represents the current state of
        // the connection, not of the checkpoint line.
        // The following could happen:
        // 1. A = buildCheckpointLine()
        // 2. A.advance()
        // 3. B = buildCheckpointLine()
        // 4. A.updateBucketPosition()
        // 5. B.advance()
        // In that case, it is important that the updated bucket position for A takes effect
        // for checkpoint B.
        let bucketsToRemove: string[] = [];
        for (let bucket of this.bucketDataPositions.keys()) {
          if (!bucketDescriptionMap.has(bucket)) {
            bucketsToRemove.push(bucket);
          }
        }
        for (let bucket of bucketsToRemove) {
          this.bucketDataPositions.delete(bucket);
        }
        for (let bucket of allBuckets) {
          if (!this.bucketDataPositions.has(bucket.bucket)) {
            // Bucket the client hasn't seen before - initialize with 0.
            this.bucketDataPositions.set(bucket.bucket, { start_op_id: 0n });
          }
          // If the bucket position is already present, we keep the current position.
        }

        this.lastChecksums = checksumMap;
        this.lastWriteCheckpoint = writeCheckpoint;
        this.pendingBucketDownloads = pendingBucketDownloads;
        if (forceFullChecksum) {
          this.forceFullChecksumForNextCheckpoint = false;
        }
        deferredLog();
      },

      getFilteredBucketPositions: (buckets?: ResolvedBucket[]): storage.BucketDataRequest[] => {
        if (!hasAdvanced) {
          throw new ServiceAssertionError('Call line.advance() before getFilteredBucketPositions()');
        }
        buckets ??= bucketsToFetch;
        const filtered: storage.BucketDataRequest[] = [];

        for (let bucket of buckets) {
          const state = this.bucketDataPositions.get(bucket.bucket);
          if (state && !completedBuckets.has(bucket.bucket)) {
            filtered.push({ bucket: bucket.bucket, start: state.start_op_id, source: bucket.source });
          }
        }
        return filtered;
      },

      updateBucketPosition: (options: { bucket: string; nextAfter: util.InternalOpId; hasMore: boolean }) => {
        if (!hasAdvanced) {
          throw new ServiceAssertionError('Call line.advance() before updateBucketPosition()');
        }
        const state = this.bucketDataPositions.get(options.bucket);
        if (state) {
          state.start_op_id = options.nextAfter;
        } else {
          // If we hit this, another checkpoint has removed the bucket in the meantime, meaning
          // line.advance() has been called on it. In that case we don't need the bucket state anymore.
          // It is generally not expected to happen, but we still cover the case.
        }
        if (options.nextAfter >= base.checkpoint) {
          completedBuckets.add(options.bucket);
        }
        if (!options.hasMore) {
          // This specifically updates the per-checkpoint line. Completing a download for one line,
          // does not remove it from the next line, since it could have new updates there.
          pendingBucketDownloads.delete(options.bucket);
        }
      }
    };
  }
}

const INVALIDATE_ALL_BUCKETS = Symbol('INVALIDATE_ALL_BUCKETS');

export interface CheckpointUpdate {
  /**
   * All buckets forming part of the checkpoint.
   */
  buckets: ResolvedBucket[];

  /**
   * If present, a set of buckets that have been updated since the last checkpoint.
   *
   * If null, assume that any bucket in `buckets` may have been updated.
   */
  updatedBuckets: Set<string> | typeof INVALIDATE_ALL_BUCKETS;

  /** The amount of rows fetched from parameters indexes. */
  usedParameterResults: number;
}

export class BucketParameterState {
  private readonly context: SyncContext;
  public readonly bucketStorage: BucketChecksumStateStorage;
  public readonly syncRules: HydratedSyncConfig;
  public readonly syncParams: RequestParameters;
  private readonly querier: BucketParameterQuerier;
  /**
   * Static buckets. This map is guaranteed not to change during a request, since resolving static buckets can only
   * take request parameters into account,
   */
  private readonly staticBuckets: Map<string, ResolvedBucket>;
  private readonly includeDefaultStreams: boolean;
  // Indexed by the client-side id
  private readonly explicitStreamSubscriptions: util.RequestedStreamSubscription[];
  // Indexed by descriptor name.
  readonly streamErrors: Record<string, QuerierError[]>;
  private readonly subscribedStreamNames: Set<string>;
  private readonly logger: Logger;
  private cachedDynamicBuckets: ResolvedBucket[] | null = null;
  private cachedDynamicBucketSet: Set<string> | null = null;

  private lookupsFromPreviousCheckpoint: Set<string> | null = null;

  constructor(
    context: SyncContext,
    bucketStorage: BucketChecksumStateStorage,
    syncRules: HydratedSyncConfig,
    tokenPayload: JwtPayload,
    request: util.StreamingSyncRequest,
    logger: Logger
  ) {
    this.context = context;
    this.bucketStorage = bucketStorage;
    this.syncRules = syncRules;
    this.syncParams = new RequestParameters(tokenPayload, request.parameters ?? {});
    this.logger = logger;

    const streamsByName: Record<string, RequestedStream[]> = {};
    const subscriptions = request.streams;
    const explicitStreamSubscriptions: util.RequestedStreamSubscription[] = subscriptions?.subscriptions ?? [];
    if (subscriptions) {
      for (let i = 0; i < explicitStreamSubscriptions.length; i++) {
        const subscription = explicitStreamSubscriptions[i];

        const syncRuleStream: RequestedStream = {
          priorityOverride: subscription.override_priority as BucketPriority | null,
          parameters: subscription.parameters ?? {},
          opaque_id: i
        };
        if (Object.hasOwn(streamsByName, subscription.stream)) {
          streamsByName[subscription.stream].push(syncRuleStream);
        } else {
          streamsByName[subscription.stream] = [syncRuleStream];
        }
      }
    }
    this.includeDefaultStreams = subscriptions?.include_defaults ?? true;
    this.explicitStreamSubscriptions = explicitStreamSubscriptions;

    const { querier, errors } = syncRules.getBucketParameterQuerier({
      globalParameters: this.syncParams,
      hasDefaultStreams: this.includeDefaultStreams,
      streams: streamsByName
    });
    this.querier = querier;
    this.streamErrors = Object.groupBy(errors, (e) => e.descriptor) as Record<string, QuerierError[]>;

    this.staticBuckets = new Map<string, ResolvedBucket>(
      mergeBuckets(this.querier.staticBuckets).map((b) => [b.bucket, b])
    );
    this.subscribedStreamNames = new Set(Object.keys(streamsByName));
  }

  /**
   * Translates an internal sync-rules {@link ResolvedBucket} instance to the public
   * {@link util.ClientBucketDescription}.
   *
   * @param lookupIndex A map from stream names to their index in {@link util.Checkpoint.streams}. These are used to
   * reference default buckets by their stream index instead of duplicating the name on wire.
   */
  translateResolvedBucket(description: ResolvedBucket, lookupIndex: Map<string, number>): util.ClientBucketDescription {
    return {
      bucket: description.bucket,
      priority: description.priority,
      subscriptions: description.inclusion_reasons.map((reason) => {
        if (reason == 'default') {
          const stream = description.definition;
          return { default: lookupIndex.get(stream)! };
        } else {
          return { sub: reason.subscription };
        }
      })
    };
  }

  isSubscribedToStream(desc: BucketSource): boolean {
    return (desc.subscribedToByDefault && this.includeDefaultStreams) || this.subscribedStreamNames.has(desc.name);
  }

  async getCheckpointUpdate(
    checkpoint: storage.StorageCheckpointUpdate,
    tracer: PerformanceTracer<SyncCheckpointTraceCategory>,
    signal?: AbortSignal
  ): Promise<CheckpointUpdate> {
    signal?.throwIfAborted();
    const querier = this.querier;
    let update: CheckpointUpdate;
    if (querier.hasDynamicBuckets) {
      try {
        update = await this.getCheckpointUpdateDynamic(checkpoint, tracer, signal);
      } catch (e: unknown) {
        if (e instanceof ParameterSetLimitExceededError) {
          // Too many parameter results, create a breakdown of which streams are responsible for the most queries and
          // then abort.
          const error = new ServiceError(
            ErrorCode.PSYNC_S2305,
            `Too many parameter query results (limit of ${this.context.maxParameterQueryResults})`
          );

          let errorMessage = error.message;
          const logData: any = {
            checkpoint: checkpoint.base.checkpoint,
            user_id: this.syncParams.userId
          };

          if (e.breakdown) {
            const breakdown = formatParameterQueryBreakdown(e.breakdown);
            if (breakdown) {
              errorMessage += breakdown.message;
              logData.parameterResults = breakdown.largestResults;
            }
          }

          this.logger.error(errorMessage, logData);
          throw error;
        }

        throw e;
      }
    } else {
      update = await this.getCheckpointUpdateStatic(checkpoint);
    }

    return update;
  }

  /**
   * For static buckets, we can keep track of which buckets have been updated.
   */
  private async getCheckpointUpdateStatic(checkpoint: storage.StorageCheckpointUpdate): Promise<CheckpointUpdate> {
    const staticBuckets = [...this.staticBuckets.values()];
    const update = checkpoint.update;

    if (update.invalidateDataBuckets) {
      return {
        buckets: staticBuckets,
        updatedBuckets: INVALIDATE_ALL_BUCKETS,
        usedParameterResults: 0
      };
    }

    const updatedBuckets = new Set<string>(getIntersection(this.staticBuckets, update.updatedDataBuckets));
    return {
      buckets: staticBuckets,
      updatedBuckets,
      usedParameterResults: 0
    };
  }

  /**
   * For dynamic buckets, we need to re-query the list of buckets every time.
   */
  private async getCheckpointUpdateDynamic(
    checkpoint: storage.StorageCheckpointUpdate,
    tracer: PerformanceTracer<SyncCheckpointTraceCategory>,
    signal?: AbortSignal
  ): Promise<CheckpointUpdate> {
    const querier = this.querier;
    const staticBuckets = this.staticBuckets.values();
    const update = checkpoint.update;

    let hasParameterChange = false;
    let invalidateDataBuckets = false;
    // If hasParameterChange == true, then invalidateDataBuckets = true
    // If invalidateDataBuckets == true, we ignore updatedBuckets
    let updatedBuckets = new Set<string>();

    if (update.invalidateDataBuckets) {
      invalidateDataBuckets = true;
    }

    if (update.invalidateParameterBuckets || this.lookupsFromPreviousCheckpoint == null) {
      hasParameterChange = true;
    } else {
      if (hasIntersection(this.lookupsFromPreviousCheckpoint, update.updatedParameterLookups)) {
        // This is a very coarse re-check of all queries
        hasParameterChange = true;
      }
    }

    let dynamicBuckets: ResolvedBucket[];
    let usedParameterResults = 0;
    if (hasParameterChange || this.cachedDynamicBuckets == null || this.cachedDynamicBucketSet == null) {
      const recordedLookups = new Set<string>();
      const parameterLimit = this.context.maxParameterQueryResults;
      let remainingBudget = parameterLimit;

      // Log of lookups to provide a breakdown if we exceed the dynamic lookup limit.
      // FIXME: This is horrible, Sync Streams will invoke the callback concurrently and we can't properly deal with
      // that. We should replace queriers for Sync Streams with an explicit graph structure based on sync plans instead
      // of adding these checks to the imperative querier interface.
      const lookupLog: storage.ParameterQueryInvocationLog[] = [];

      dynamicBuckets = await querier.queryDynamicBucketDescriptions({
        getParameterSets: async (lookups, definition) => {
          signal?.throwIfAborted();
          if (lookups.length > parameterLimit) {
            // Sync Streams can chain parameter lookups, so a large output from an earlier call may become the input
            // here. We reuse the output limit as a generous upper bound; legitimate queries are much smaller.
            const msg = `Attempted to fetch ${lookups.length} lookups at once, a maximum of ${parameterLimit} lookups are allowed.`;
            this.logger.error(msg, {
              user_id: this.syncParams.userId,
              checkpoint: checkpoint.base.checkpoint,
              cause: definition
            });
            throw new ServiceError(ErrorCode.PSYNC_S2305, msg);
          }

          for (const lookup of lookups) {
            recordedLookups.add(lookup.serializedRepresentation);
          }

          try {
            using _ = tracer.span('parameters', definition);
            const results = await checkpoint.base.getParameterSets(lookups, remainingBudget);
            signal?.throwIfAborted();
            const numRows = results.reduce((a, b) => a + b.rows.length, 0);

            lookupLog.push({ definition, resultsOrLimit: numRows, didExceedLimit: false });
            remainingBudget -= numRows;
            usedParameterResults += numRows;
            return results;
          } catch (e: unknown) {
            if (e instanceof ParameterSetLimitExceededError) {
              lookupLog.push({ definition, resultsOrLimit: remainingBudget, didExceedLimit: true });
              throw new ParameterSetLimitExceededError(parameterLimit, lookupLog);
            }

            throw e;
          }
        }
      });

      signal?.throwIfAborted();

      this.cachedDynamicBuckets = dynamicBuckets;
      this.cachedDynamicBucketSet = new Set<string>(dynamicBuckets.map((b) => b.bucket));
      this.lookupsFromPreviousCheckpoint = recordedLookups;
      invalidateDataBuckets = true;
    } else {
      dynamicBuckets = this.cachedDynamicBuckets;

      if (!invalidateDataBuckets) {
        for (let bucket of getIntersection(this.staticBuckets, update.updatedDataBuckets)) {
          updatedBuckets.add(bucket);
        }
        for (let bucket of getIntersection(this.cachedDynamicBucketSet, update.updatedDataBuckets)) {
          updatedBuckets.add(bucket);
        }
      }
    }
    // A stream can reach the same bucket through both static and dynamic parameters.
    const allBuckets = mergeBuckets([...staticBuckets, ...dynamicBuckets]);

    if (invalidateDataBuckets) {
      return {
        buckets: allBuckets,
        // We cannot track individual bucket updates for dynamic lookups yet
        updatedBuckets: INVALIDATE_ALL_BUCKETS,
        usedParameterResults
      };
    } else {
      return {
        buckets: allBuckets,
        updatedBuckets: updatedBuckets,
        usedParameterResults
      };
    }
  }
}

export interface CheckpointLine {
  checkpointLine: util.StreamingSyncCheckpointDiff | util.StreamingSyncCheckpoint;
  bucketsToFetch: ResolvedBucket[];
  bucketDataRequestHint: storage.BucketRequestHint;

  /**
   * Call when a checkpoint line is being sent to a client, to update the internal state.
   */
  advance: () => void;

  /**
   * Get bucket positions to sync, given the list of buckets.
   *
   * @param bucketsToFetch List of buckets to fetch - either this.bucketsToFetch, or a subset of it. Defaults to this.bucketsToFetch.
   */
  getFilteredBucketPositions(bucketsToFetch?: ResolvedBucket[]): storage.BucketDataRequest[];

  /**
   * Update the position of bucket data the client has, after it was sent to the client.
   *
   * @param bucket the bucket name
   * @param nextAfter sync operations >= this value in the next batch
   */
  updateBucketPosition(options: { bucket: string; nextAfter: util.InternalOpId; hasMore: boolean }): void;
}

// Use a more specific type to simplify testing
export type BucketChecksumStateStorage = Pick<storage.SyncRulesBucketStorage, 'getChecksums'>;

/**
 * Log a checkpoint message, enriching it with parameter query result counts if available.
 *
 * @param logger The logger instance to use
 * @param message The base message string (param_results will NOT be appended — caller includes it if needed)
 * @param logData The base log data object
 * @param totalParamResults The total parameter query results count, or undefined if not applicable
 */
function logCheckpoint(
  logger: Logger,
  message: string,
  logData: Record<string, any>,
  totalParamResults: number | undefined
): void {
  if (totalParamResults !== undefined) {
    logData.parameter_query_results = totalParamResults;
  }
  logger.info(message, logData);
}

/**
 * Format a breakdown of dynamic buckets by Sync Stream or legacy bucket definition.
 *
 * Sorts definitions by count (descending), includes the top 100, and returns both the
 * formatted message string and the counts record suitable for structured log data.
 */
function formatBucketDefinitionBreakdown(
  bucketsByDefinition: Map<string, number>,
  bucketSourceType: BucketSourceType
): {
  message: string;
  countsByDefinition: Record<string, number>;
} {
  const maxLoggedDefinitions = 100;

  // Sort definitions by count (descending) and take the largest entries.
  const allSorted = Array.from(bucketsByDefinition.entries()).sort((a, b) => b[1] - a[1]);
  const sortedDefinitions = allSorted.slice(0, maxLoggedDefinitions);

  const sourceLabel = bucketSourceType == BucketSourceType.SYNC_STREAM ? 'Sync Stream' : 'bucket definition';
  let message = `\nBuckets by ${sourceLabel}:`;
  const countsByDefinition: Record<string, number> = {};
  for (const [definition, count] of sortedDefinitions) {
    message += `\n  ${definition}: ${count}`;
    countsByDefinition[definition] = count;
  }

  if (allSorted.length > maxLoggedDefinitions) {
    const remainingResults = allSorted.slice(maxLoggedDefinitions).reduce((sum, [, count]) => sum + count, 0);
    const remainingDefinitions = allSorted.length - maxLoggedDefinitions;
    message += `\n  ... and ${remainingResults} more buckets from ${remainingDefinitions} ${sourceLabel}s`;
  }

  return { message, countsByDefinition };
}

function formatParameterQueryBreakdown(log: storage.ParameterQueryInvocationLog[]) {
  if (log.length == 0) {
    return;
  }

  // When an exception about too many parameter results is thrown, the last entry is the one that finally exceeded the
  // limit.
  const results = Array.from(log);
  const failure = results.pop()!;

  let message = '\nInvoked parameter queries by definition:';
  results.sort((a, b) => b.resultsOrLimit - a.resultsOrLimit);
  const largestResults = results.splice(0, 9);

  for (const entry of largestResults) {
    message += `\n  ${entry.definition}: ${entry.resultsOrLimit} results.`;
  }

  if (largestResults.length < log.length) {
    message += `\n ... and ${log.length - largestResults.length} more invocations`;
  }

  message += `\n ${failure.definition} exceeded the remaining limit of ${failure.resultsOrLimit} available results.`;
  largestResults.push(failure);
  return { message, largestResults };
}

function limitedBuckets(buckets: string[] | { bucket: string }[], limit: number) {
  buckets = buckets.map((b) => {
    if (typeof b != 'string') {
      return b.bucket;
    } else {
      return b;
    }
  });
  if (buckets.length <= limit) {
    return JSON.stringify(buckets);
  }
  const limited = buckets.slice(0, limit);
  return `${JSON.stringify(limited)}...`;
}
