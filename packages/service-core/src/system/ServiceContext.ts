import { container, LifeCycledSystem, MigrationManager, ServiceIdentifier } from '@powersync/lib-services-framework';

import { EventsEngine } from '../events/EventsEngine.js';
import { framework } from '../index.js';
import * as metrics from '../metrics/MetricsEngine.js';
import { PowerSyncMigrationManager } from '../migrations/PowerSyncMigrationManager.js';
import * as replication from '../replication/replication-index.js';
import * as routes from '../routes/routes-index.js';
import * as storage from '../storage/storage-index.js';
import { createDataCompressionAdapter, DataCompressionProvider } from '../sync/DataCompression.js';
import { SyncContext } from '../sync/SyncContext.js';
import * as utils from '../util/util-index.js';
import { SyncConfigEngine } from './SyncConfigEngine.js';

export interface ServiceContext {
  configuration: utils.ResolvedPowerSyncConfig;
  lifeCycleEngine: LifeCycledSystem;
  metricsEngine: metrics.MetricsEngine;
  replicationEngine: replication.ReplicationEngine | null;
  routerEngine: routes.RouterEngine;
  storageEngine: storage.StorageEngine;
  migrations: PowerSyncMigrationManager;
  syncContext: SyncContext;
  /**
   * Shared parsing and admission. The configured snapshot covers filesystem, Base64, or inline YAML
   * supplied through service configuration; API deployments use separate submission validation.
   */
  syncConfigEngine: SyncConfigEngine;
  writeCheckpointBatcher: utils.WriteCheckpointBatcher;
  serviceMode: ServiceContextMode;
  eventsEngine: EventsEngine;
}

export enum ServiceContextMode {
  API = utils.ServiceRunner.API,
  SYNC = utils.ServiceRunner.SYNC,
  UNIFIED = utils.ServiceRunner.UNIFIED,
  COMPACT = 'compact',
  MIGRATION = 'migration',
  TEARDOWN = 'teardown',
  TEST_CONNECTION = 'test-connection'
}

export interface ServiceContextOptions {
  serviceMode: ServiceContextMode;
  configuration: utils.ResolvedPowerSyncConfig;
}

/**
 * Context which allows for registering and getting implementations
 * of various service engines.
 * This controls registering, initializing and the lifecycle of various services.
 */
export class ServiceContextContainer implements ServiceContext {
  configuration: utils.ResolvedPowerSyncConfig;
  lifeCycleEngine: LifeCycledSystem;
  storageEngine: storage.StorageEngine;
  eventsEngine: EventsEngine;
  syncContext: SyncContext;
  syncConfigEngine: SyncConfigEngine;
  routerEngine: routes.RouterEngine;
  writeCheckpointBatcher: utils.WriteCheckpointBatcher;
  serviceMode: ServiceContextMode;

  constructor(options: ServiceContextOptions) {
    this.serviceMode = options.serviceMode;
    const { configuration } = options;
    this.configuration = configuration;

    this.lifeCycleEngine = new LifeCycledSystem();

    this.storageEngine = new storage.StorageEngine({
      configuration
    });
    this.storageEngine.registerListener({
      storageFatalError: (error) => {
        // Propagate the error to the lifecycle engine
        this.lifeCycleEngine.stopWithError(error);
      }
    });

    this.eventsEngine = new EventsEngine();
    this.lifeCycleEngine.withLifecycle(this.eventsEngine, {
      stop: (emitterEngine) => emitterEngine.shutDown()
    });

    this.lifeCycleEngine.withLifecycle(this.storageEngine, {
      start: (storageEngine) => storageEngine.start(),
      stop: (storageEngine) => storageEngine.shutDown()
    });

    this.routerEngine = new routes.RouterEngine();
    this.syncConfigEngine = new SyncConfigEngine(configuration.sync_rules, () => this.routerEngine.getAPI());

    this.writeCheckpointBatcher = new utils.WriteCheckpointBatcher(
      () => this.routerEngine.getAPI(),
      () => this.storageEngine.activeBucketStorage
    );

    this.syncContext = new SyncContext({
      maxDataFetchConcurrency: configuration.api_parameters.max_data_fetch_concurrency,
      maxBuckets: configuration.api_parameters.max_buckets_per_connection,
      maxParameterQueryResults: configuration.api_parameters.max_parameter_query_results,
      createSyncStreamAdapter: configuration.data_compression.enabled
        ? (options) => createDataCompressionAdapter(options, container.getImplementation(DataCompressionProvider))
        : undefined
    });

    const migrationManager = new MigrationManager();
    container.register(framework.ContainerImplementation.MIGRATION_MANAGER, migrationManager);

    this.lifeCycleEngine.withLifecycle(migrationManager, {
      // Migrations should be executed before the system starts
      start: () => migrationManager[Symbol.asyncDispose]()
    });

    this.lifeCycleEngine.withLifecycle(this.eventsEngine, {
      stop: (emitterEngine) => emitterEngine.shutDown()
    });
  }

  get replicationEngine(): replication.ReplicationEngine | null {
    return container.getOptional(replication.ReplicationEngine);
  }

  get metricsEngine(): metrics.MetricsEngine {
    return container.getImplementation(metrics.MetricsEngine);
  }

  get migrations(): PowerSyncMigrationManager {
    return container.getImplementation(framework.ContainerImplementation.MIGRATION_MANAGER);
  }

  /**
   * Allows for registering core and generic implementations of services/helpers.
   * This uses the framework container under the hood.
   */
  register<T>(identifier: ServiceIdentifier<T>, implementation: T) {
    container.register(identifier, implementation);
  }

  /**
   * Gets the implementation of an identifiable service.
   */
  get<T>(identifier: ServiceIdentifier<T>) {
    return container.getImplementation(identifier);
  }
}
