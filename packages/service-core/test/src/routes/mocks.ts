import { EventsEngine } from '@/events/EventsEngine.js';
import {
  BucketStorageFactory,
  createCoreAPIMetrics,
  MetricsEngine,
  OpenTelemetryMetricsFactory,
  PowerSyncMigrationManager,
  RouteAPI,
  RouterEngine,
  ServiceContext,
  StorageEngine,
  SyncContext,
  SyncRulesBucketStorage
} from '@/index.js';
import { SyncConfigEngine } from '@/system/SyncConfigEngine.js';
import { MeterProvider } from '@opentelemetry/sdk-metrics';

export function mockServiceContext(
  storage: Partial<SyncRulesBucketStorage> | null,
  overrideMetricsEngine?: MetricsEngine
) {
  // This is very incomplete - just enough to get the current tests passing.

  const storageEngine: StorageEngine = {
    activeBucketStorage: {
      async getActiveSyncConfig() {
        return storage == null
          ? null
          : {
              storage
            };
      }
    } as Partial<BucketStorageFactory>
  } as any;

  let metricsEngine = overrideMetricsEngine;
  if (metricsEngine == null) {
    const meterProvider = new MeterProvider({
      readers: []
    });
    const meter = meterProvider.getMeter('powersync-tests');
    metricsEngine = new MetricsEngine({
      disable_telemetry_sharing: true,
      factory: new OpenTelemetryMetricsFactory(meter)
    });
    createCoreAPIMetrics(metricsEngine);
  }
  let routeAPI: RouteAPI | undefined;
  const service_context: Partial<ServiceContext> = {
    configuration: {
      sync_rules: { present: false, exit_on_error: true }
    } as ServiceContext['configuration'],
    syncContext: new SyncContext({ maxBuckets: 1, maxDataFetchConcurrency: 1, maxParameterQueryResults: 1 }),
    eventsEngine: new EventsEngine(),
    routerEngine: {
      getAPI() {
        return (routeAPI ??= {
          getParseSyncRulesOptions() {
            return { defaultSchema: 'public' };
          },
          async getSourceConfig() {
            return {
              tag: 'test_tag',
              id: 'test_id',
              type: 'test_type'
            };
          },
          async getConnectionSchema() {
            return [];
          },
          async getConnectionStatus() {
            return {
              id: 'test_id',
              uri: 'http://example.org/',
              connected: true,
              errors: []
            };
          },
          async getDebugTablesInfo() {
            return [];
          }
        } satisfies Partial<RouteAPI> as unknown as RouteAPI);
      },
      addStopHandler() {
        return () => {};
      }
    } as Partial<RouterEngine> as any,
    storageEngine,
    metricsEngine: metricsEngine,
    // Not used
    lifeCycleEngine: null as any,
    migrations: new PowerSyncMigrationManager(),
    replicationEngine: null as any,
    serviceMode: null as any
  };
  service_context.syncConfigEngine = new SyncConfigEngine(service_context.configuration!.sync_rules, () =>
    service_context.routerEngine!.getAPI()
  );
  return service_context as ServiceContext;
}
