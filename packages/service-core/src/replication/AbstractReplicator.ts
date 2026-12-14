import { container, ErrorCode, logger, ReplicationAbortedError } from '@powersync/lib-services-framework';
import { ReplicationMetric } from '@powersync/service-types';
import { hrtime } from 'node:process';
import { setTimeout as sleep } from 'node:timers/promises';
import winston from 'winston';
import { MetricsEngine } from '../metrics/MetricsEngine.js';
import type { MigrationGuard } from '../migrations/PowerSyncMigrationManager.js';
import * as storage from '../storage/storage-index.js';
import { StorageEngine } from '../storage/storage-index.js';
import { assertAcceptedSyncConfig, SyncConfigEngine, SyncConfigResultStatus } from '../system/SyncConfigEngine.js';
import { ResolvedPowerSyncConfig } from '../util/config/types.js';
import { AbstractReplicationJob } from './AbstractReplicationJob.js';
import { ErrorRateLimiter } from './ErrorRateLimiter.js';
import { ConnectionTestResult } from './ReplicationModule.js';

// Default to 1 minute when no source-specific interval is configured.
const DEFAULT_HEARTBEAT_INTERVAL_SECONDS = 60;

// In the initial startup period, we use a short refresh interval. This helps to take over replication quickly in the case
// of rolling deploys. After the initial period, we switch to a longer refresh interval to reduce load.
const FAST_REFRESH_INTERVAL_MS = 500;
const FAST_REFRESH_TIMEOUT_MS = 120_000;
const REFRESH_INTERVAL_MS = 5_000;

export interface CreateJobOptions {
  lock: storage.ReplicationLock;
  storage: storage.SyncRulesBucketStorage;
}

export interface AbstractReplicatorOptions {
  id: string;
  storageEngine: StorageEngine;
  metricsEngine: MetricsEngine;
  migrations: MigrationGuard;
  configuration: Pick<ResolvedPowerSyncConfig, 'sync_rules' | 'connections'>;
  /**
   * Context-owned admission engine shared with diagnostics; jobs use storage-owned parsed configs.
   */
  syncConfigEngine: SyncConfigEngine;
  /**
   * This limits the effect of retries when there is a persistent issue.
   */
  rateLimiter: ErrorRateLimiter;
  /**
   * Interval in seconds between source connection pings. Null or undefined uses the default; 0 disables pings.
   */
  heartbeatIntervalSeconds?: number | null;
}

/**
 *   A replicator manages the mechanics for replicating data from a data source to a storage bucket.
 *   This includes copying across the original data set and then keeping it in sync with the data source using Replication Jobs.
 *   It also handles any changes to the sync config.
 */
export abstract class AbstractReplicator<T extends AbstractReplicationJob = AbstractReplicationJob> {
  protected logger: winston.Logger;
  private lastReplicationStreamInfoLogs = new Map<string, string>();
  /**
   *  Map of replication jobs by replication stream job id. Usually there is only one running job, but there could be two
   *  when transitioning to a new replication stream.
   */
  private replicationJobs = new Map<string, T>();

  /**
   * Map of replication stream ids to promises that are clearing the replication stream.
   *
   * We primarily do this to keep track of what we're currently clearing.
   */
  protected readonly clearingJobs = new Map<number, Promise<void>>();

  /**
   * Used for replication lag computation.
   */
  private activeReplicationJob: T | undefined = undefined;

  // The first ping is only after the configured interval, not when starting.
  private lastPing = hrtime.bigint();

  private readonly heartbeatIntervalNanos: bigint | null;

  private abortController: AbortController | undefined;

  protected constructor(private options: AbstractReplicatorOptions) {
    this.logger = logger.child({ name: `Replicator:${options.id}` });
    const heartbeatIntervalSeconds = options.heartbeatIntervalSeconds ?? DEFAULT_HEARTBEAT_INTERVAL_SECONDS;
    this.heartbeatIntervalNanos =
      heartbeatIntervalSeconds === 0 ? null : BigInt(Math.round(heartbeatIntervalSeconds * 1_000_000_000));
  }

  /**
   * Create the source-specific replication job for a locked storage stream.
   *
   * The job owns the per-stream snapshot and streaming work for this attempt.
   */
  abstract createJob(options: CreateJobOptions): T;

  /**
   * Clean up any configuration or state for the specified replication stream on the datasource.
   * Should be a no-op if the replication stream has already been cleared
   */
  abstract cleanUp(syncRuleStorage: storage.SyncRulesBucketStorage): Promise<void>;

  public get id() {
    return this.options.id;
  }

  protected get storage() {
    return this.options.storageEngine.activeBucketStorage;
  }

  protected get rateLimiter() {
    return this.options.rateLimiter;
  }

  protected get metrics() {
    return this.options.metricsEngine;
  }

  protected get stopped() {
    return this.abortController?.signal.aborted;
  }

  public async start(): Promise<void> {
    this.abortController = new AbortController();
    this.runLoop().catch((e) => {
      this.logger.error('Fatal replication error', e);
      container.reporter.captureException(e);
      setTimeout(() => {
        process.exit(1);
      }, 1000);
    });
    this.metrics.getObservableGauge(ReplicationMetric.REPLICATION_LAG_SECONDS).setValueProvider(async () => {
      try {
        const lag = this.getReplicationLagMillis();
        if (lag == null) {
          return undefined;
        }
        // ms to seconds
        return Math.round(lag / 1000);
      } catch (e) {
        this.logger.error('Failed to get replication lag', e);
        return undefined;
      }
    });
  }

  public async stop(): Promise<void> {
    this.abortController?.abort();
    let promises: Promise<void>[] = [];
    for (const job of this.replicationJobs.values()) {
      promises.push(job.stop());
    }
    promises.push(...this.clearingJobs.values());
    await Promise.all(promises);
  }

  private async runLoop() {
    const settings = this.options.configuration.sync_rules;
    const result = await this.options.syncConfigEngine.getConfigured();
    if (result.status === SyncConfigResultStatus.UNAVAILABLE) {
      throw result.error;
    }
    const loadedSyncConfig =
      result.status === SyncConfigResultStatus.ACCEPTED || result.status === SyncConfigResultStatus.REJECTED
        ? result.content
        : undefined;
    const loadedSyncConfigInvalid = result.status === SyncConfigResultStatus.REJECTED;
    let configuredLock: storage.ReplicationLock | undefined;
    if (result.status === SyncConfigResultStatus.ACCEPTED || result.status === SyncConfigResultStatus.REJECTED) {
      storage.logSyncConfigErrors(result.diagnostics, this.logger);
      if (result.status === SyncConfigResultStatus.REJECTED) {
        if (settings.exit_on_error) {
          assertAcceptedSyncConfig(result);
        }
        // A startup submission supersedes pending work even when its replacement is rejected.
        // Do not repeat this on refresh: a later process startup is a new deployment.
        await this.storage.stopProcessingSyncConfigs();
        // Supersession may also have stopped recovery of an already-errored active config.
        // Reuse the backend recovery path, which rechecks current active/pending work.
        const active = await this.storage.getActiveSyncConfig();
        if (active?.replicationStream.state === storage.SyncRuleState.ERRORED) {
          await this.storage.restartReplication(active.replicationStream.replicationStreamId);
        }
      } else {
        // A migration error exits file-based startup. The runner applies pending migrations on restart when enabled.
        const { lock } = await this.storage.configureSyncRules({
          config: result.compiled,
          lock: true,
          version_label: settings.version_label
        });
        configuredLock = lock;
      }
    } else {
      this.logger.info('No sync config loaded - using stored deployments');
    }
    let useFastRefresh = true;
    const fastRefreshDeadline = Date.now() + FAST_REFRESH_TIMEOUT_MS;
    while (!this.stopped) {
      await container.probes.touch();
      try {
        const refreshResult = await this.refresh({
          configuredLock,
          loadedSyncConfig,
          loadedSyncConfigInvalid,
          loadedVersionLabel: settings.version_label
        });
        if (refreshResult.replicationJobStarted || Date.now() >= fastRefreshDeadline) {
          useFastRefresh = false;
        }
        // The lock is only valid on the first refresh.
        configuredLock = undefined;

        // Ensure that the replication jobs' connections are kept alive.
        // We don't ping while in error retry back-off, to avoid having too failures.
        if (this.heartbeatIntervalNanos != null && this.rateLimiter.mayPing()) {
          const now = hrtime.bigint();
          if (now - this.lastPing >= this.heartbeatIntervalNanos) {
            for (const activeJob of this.replicationJobs.values()) {
              await activeJob.keepAlive();
            }

            this.lastPing = now;
          }
        }
      } catch (e) {
        this.logger.error('Failed to refresh replication jobs', e);
      }
      if (Date.now() >= fastRefreshDeadline) {
        useFastRefresh = false;
      }
      await sleep(useFastRefresh ? FAST_REFRESH_INTERVAL_MS : REFRESH_INTERVAL_MS);
    }
  }

  private async refresh(options?: {
    configuredLock?: storage.ReplicationLock;
    loadedSyncConfig?: string;
    loadedSyncConfigInvalid?: boolean;
    loadedVersionLabel?: string;
  }): Promise<{ replicationJobStarted: boolean }> {
    if (this.stopped) {
      return { replicationJobStarted: false };
    }

    const configuredLock = options?.configuredLock;
    let replicationJobStarted = false;

    const existingJobs = new Map<string, T>(this.replicationJobs.entries());
    const replicatingStreams = await this.storage.getReplicatingReplicationStreams();
    const newJobs = new Map<string, T>();
    const streamsToStart: storage.PersistedReplicationStream[] = [];
    let activeJob: T | undefined = undefined;
    for (let replicationStream of replicatingStreams) {
      const jobId = replicationStream.replicationJobId;
      const existingJob = existingJobs.get(jobId);
      const syncConfigMismatchMessage = 'Ignoring replication stream for sync config not loaded by this process';
      if (
        !(await this.shouldHandleReplicationStream(
          replicationStream,
          options?.loadedSyncConfig,
          options?.loadedVersionLabel,
          options?.loadedSyncConfigInvalid
        ))
      ) {
        this.logReplicationStreamInfoOnce(replicationStream, 'sync-config-mismatch', () => {
          replicationStream.logger.info(syncConfigMismatchMessage);
        });
        continue;
      }
      this.clearReplicationStreamInfoLog(replicationStream, 'sync-config-mismatch');
      if (replicationStream.state == storage.SyncRuleState.ACTIVE && activeJob == null) {
        activeJob = existingJob;
      }
      if (existingJob && !existingJob.isStopped) {
        // No change
        existingJobs.delete(jobId);
        newJobs.set(jobId, existingJob);
      } else if (existingJob && existingJob.isStopped) {
        // Stopped (e.g. fatal error).
        // Remove from the list. Next refresh call will restart the job.
        existingJobs.delete(jobId);
      } else {
        // New sync config was found (or resume after restart)
        streamsToStart.push(replicationStream);
      }
    }

    if (streamsToStart.length > 0) {
      try {
        /*
         * Storage can be dropped or rolled back after startup. Recheck before admitting new jobs.
         * This is mainly catered for development scenarios where users might want to clean the DB
         * before testing new sync config.
         */
        await this.options.migrations.ensureMigrations();
      } catch (error) {
        this.logger.error('Cannot start replication jobs because of storage migrations', error);
        streamsToStart.length = 0;
        // A config submitted at startup may already hold a lock that no job will take over.
        await configuredLock?.release().catch((error) => {
          this.logger.warn('Failed to release the replication lock acquired during startup', error);
        });
      }
    }

    // Stop any orphaned jobs that no longer have a replication stream before starting replacements.
    // Termination happens below.
    for (let job of existingJobs.values()) {
      // Old - stop and clean up
      try {
        await job.stop();
      } catch (e) {
        // This will be retried
        job.storage.logger.warn('Failed to stop old replication job', e);
      }
    }

    for (let replicationStream of streamsToStart) {
      const jobId = replicationStream.replicationJobId;
      try {
        let lock: storage.ReplicationLock;
        if (configuredLock?.sync_rules_id == replicationStream.replicationStreamId) {
          lock = configuredLock;
        } else {
          lock = await replicationStream.lock();
        }
        const syncRuleStorage = this.storage.getInstance(replicationStream, { replicationLock: lock });
        const newJob = this.createJob({
          lock: lock,
          storage: syncRuleStorage
        });

        newJobs.set(jobId, newJob);
        newJob.start();
        replicationJobStarted = true;
        if (replicationStream.state == storage.SyncRuleState.ACTIVE) {
          activeJob = newJob;
        }
        this.lastReplicationStreamInfoLogs.delete(replicationStream.replicationStreamName);
      } catch (e) {
        if (e?.errorData?.code === ErrorCode.PSYNC_S1003) {
          this.logReplicationStreamInfoOnce(replicationStream, 'replication-stream-locked', () => {
            replicationStream.logger.info(`[${e.errorData.code}] ${e.errorData.description}`);
          });
        } else {
          // Could be a sync config parse error,
          // for example from stricter validation that was added.
          // This will be retried every couple of seconds.
          // When new (valid) sync config is deployed and processed, this one be disabled.
          replicationStream.logger.error('Failed to start replication for new sync config', e);
        }
      }
    }

    this.replicationJobs = newJobs;
    this.activeReplicationJob = activeJob;

    // Replication stream stopped previously, including by a different process.
    const stopped = await this.storage.getStoppedReplicationStreams();
    for (let replicationStream of stopped) {
      if (this.clearingJobs.has(replicationStream.replicationStreamId)) {
        // Already in progress
        continue;
      }

      // We clear storage asynchronously.
      // It is important to be able to continue running the refresh loop, otherwise we cannot
      // retry locked replication stream, for example.
      const syncRuleStorage = this.storage.getInstance(replicationStream, { skipLifecycleHooks: true });
      const promise = this.terminateStoppedReplicationStream(replicationStream, syncRuleStorage)
        .catch((e) => {
          if (e instanceof ReplicationAbortedError) {
            // Expected when shutdown aborts an in-progress cleanup.
          } else if (e?.errorData?.code === ErrorCode.PSYNC_S1003) {
            this.logReplicationStreamInfoOnce(replicationStream, 'replication-stream-cleanup-locked', () => {
              replicationStream.logger.info(`[${e.errorData.code}] ${e.errorData.description}`);
            });
          } else {
            syncRuleStorage.logger.warn(`Failed clean up replication config`, e);
          }
        })
        .finally(() => {
          this.clearingJobs.delete(replicationStream.replicationStreamId);
        });
      this.clearingJobs.set(replicationStream.replicationStreamId, promise);
    }

    return { replicationJobStarted };
  }

  private logReplicationStreamInfoOnce(
    replicationStream: storage.PersistedReplicationStream,
    category: string,
    log: () => void
  ) {
    if (this.lastReplicationStreamInfoLogs.get(replicationStream.replicationStreamName) == category) {
      return;
    }

    log();
    this.lastReplicationStreamInfoLogs.set(replicationStream.replicationStreamName, category);
  }

  private clearReplicationStreamInfoLog(replicationStream: storage.PersistedReplicationStream, category: string) {
    if (this.lastReplicationStreamInfoLogs.get(replicationStream.replicationStreamName) == category) {
      this.lastReplicationStreamInfoLogs.delete(replicationStream.replicationStreamName);
    }
  }

  /**
   * When we load sync config from the service configuration (file, Base64, or inline content), we ignore any config loaded by other processes.
   * The idea is that if a different process loads updated config, that process should process it, not this one.
   *
   * This specifically helps for cases with rolling deploys.
   *
   * A rejected configured sync config may still run recovery processing matching the active config.
   * This does not apply when sync config is loaded from the database/API, instead of in the config.
   */
  protected async shouldHandleReplicationStream(
    replicationStream: storage.PersistedReplicationStream,
    loadedSyncRules: string | undefined,
    loadedVersionLabel: string | undefined,
    loadedSyncConfigInvalid = false
  ) {
    if (loadedSyncRules == null) {
      // Without loaded content, handle stored deployments regardless of their source.
      return true;
    }

    // A local config was loaded; check pending deployment ownership below.
    const processingConfig = replicationStream.syncConfigContent.find(
      (syncConfig) => syncConfig.syncConfigState == storage.SyncRuleState.PROCESSING
    );
    if (processingConfig == null) {
      // There aren't any processing configs here, there may be active configs, so this deployment can handle the stream.
      return true;
    }

    // Preserve ownership of matching deployments already stored by an older service, even
    // if this version rejects their YAML. In incremental storage they may share a stream
    // with the active config. We block new invalid deployments, not existing processing work.
    if (
      processingConfig.sync_rules_content == loadedSyncRules &&
      processingConfig.version_label == loadedVersionLabel
    ) {
      return true;
    }

    if (loadedSyncConfigInvalid) {
      // Recovery and manual reprocessing may rebuild the active config while this process has
      // rejected its configured sync config. Allow that rebuild, but not another instance's unrelated
      // pending deployment. An ERRORED active config still identifies the content being recovered.
      // Manual reprocessing can select a newer storage version, so match config identity only.
      const active = await this.storage.getActiveSyncConfig();
      return (
        active != null &&
        processingConfig.sync_rules_content == active.content.sync_rules_content &&
        processingConfig.version_label == active.content.version_label
      );
    }

    // Leave unrelated pending deployments to a worker that loaded them.
    return false;
  }

  protected createJobId(syncRuleId: number) {
    return `${this.id}-${syncRuleId}`;
  }

  protected async terminateStoppedReplicationStream(
    replicationStream: storage.PersistedReplicationStream,
    syncRuleStorage: storage.SyncRulesBucketStorage
  ) {
    const lock = await replicationStream.lock();
    this.clearReplicationStreamInfoLog(replicationStream, 'replication-stream-cleanup-locked');
    try {
      await this.terminateSyncRules(syncRuleStorage);
    } finally {
      await lock.release();
    }
  }

  protected async terminateSyncRules(syncRuleStorage: storage.SyncRulesBucketStorage) {
    syncRuleStorage.logger.info(`Terminating replication stream...`);
    // This deletes postgres replication slots - should complete quickly.
    // It is safe to do before or after clearing the data in the storage.
    await this.cleanUp(syncRuleStorage);
    await syncRuleStorage.terminate({ signal: this.abortController?.signal, clearStorage: true });
    syncRuleStorage.logger.info(`Successfully terminated replication stream`);
  }

  /**
   * Check source connectivity using the replicator's decoded connection config.
   */
  abstract testConnection(): Promise<ConnectionTestResult>;

  /**
   * Measure replication lag in milliseconds.
   *
   * In general, this is the difference between now() and the time the oldest record, that we haven't committed yet,
   * has been written (committed) to the source database.
   *
   * This is roughly a measure of the _average_ amount of time we're behind.
   * If we get a new change as soon as each previous one has finished processing, and each change takes 1000ms
   * to process, the average replication lag will be 500ms, not 1000ms.
   *
   * 1. When we are actively replicating, this is the difference between now and when the time the change was
   *    written to the source database.
   * 2. When the replication stream is idle, this is either 0, or the delay for keepalive messages to make it to us.
   * 3. When the active replication stream is an error state, this is the time since the last successful commit.
   * 4. If there is no active replication stream, this is undefined.
   *
   * "processing" replication streams are not taken into account for this metric.
   */
  getReplicationLagMillis(): number | undefined {
    return this.activeReplicationJob?.getReplicationLagMillis();
  }
}
