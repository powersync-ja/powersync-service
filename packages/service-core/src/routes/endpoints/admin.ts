import * as sqlite from 'node:sqlite';
import { assertAcceptedSyncConfig, assertConfiguredSyncConfigValid } from '../../system/SyncConfigEngine.js';

import { AuthorizationError, ErrorCode, errors, router, schema } from '@powersync/lib-services-framework';
import {
  HydratedSyncConfig,
  nodeSqlite,
  parseSyncConfig,
  SourceSchema,
  StaticSchema
} from '@powersync/service-sync-rules';
import { internal_routes, ServiceInfo } from '@powersync/service-types';

import { DEFAULT_HYDRATION_STATE } from '@powersync/service-sync-rules';
import * as api from '../../api/api-index.js';
import * as storage from '../../storage/storage-index.js';
import { POWERSYNC_VERSION } from '../../util/version.js';
import { authApi, generateContext } from '../auth.js';
import { routeDefinition } from '../router.js';

/**
 * @deprecated This will be removed in a future release
 */
export const executeSql = routeDefinition({
  path: '/api/admin/v1/execute-sql',
  method: router.HTTPMethod.POST,
  authorize: authApi,
  validator: schema.createTsCodecValidator(internal_routes.ExecuteSqlRequest, { allowAdditional: true }),
  handler: async (payload) => {
    const {
      params: {
        sql: { query, args }
      }
    } = payload;

    const apiHandler = payload.context.service_context.routerEngine.getAPI();

    const sourceConfig = await apiHandler.getSourceConfig();
    if (!sourceConfig.debug_api) {
      return internal_routes.ExecuteSqlResponse.encode({
        results: {
          columns: [],
          rows: []
        },
        success: false,
        error: 'SQL querying is not enabled'
      });
    }

    return internal_routes.ExecuteSqlResponse.encode(await apiHandler.executeQuery(query, args));
  }
});

export const diagnostics = routeDefinition({
  path: '/api/admin/v1/diagnostics',
  method: router.HTTPMethod.POST,
  authorize: authApi,
  validator: schema.createTsCodecValidator(internal_routes.DiagnosticsRequest, { allowAdditional: true }),
  handler: async (payload) => {
    const { context } = payload;
    const { service_context } = context;
    const include_content = payload.params.sync_rules_content ?? false;
    const serviceResponse: { service: ServiceInfo } = {
      service: {
        version: POWERSYNC_VERSION
      }
    };

    const apiHandler = service_context.routerEngine.getAPI();

    const rejectedConfig = api.getInvalidLocalSyncConfigStatus(
      await service_context.syncConfigEngine.getConfigured(),
      include_content,
      service_context.configuration.sync_rules.version_label
    );
    const status = await apiHandler.getConnectionStatus();
    if (!status) {
      return internal_routes.DiagnosticsResponse.encode({
        ...serviceResponse,
        connections: [],
        deploying_sync_rules: rejectedConfig
      });
    }

    const {
      storageEngine: { activeBucketStorage },
      configuration
    } = service_context;

    const sync_config_source = configuration?.sync_rules.present ? 'config' : 'api';
    const active = await activeBucketStorage.getActiveSyncConfig();
    const deploying = await activeBucketStorage.getDeployingSyncConfig();

    const active_status = await api.getSyncRulesStatus(
      apiHandler,
      active?.content ?? null,
      {
        include_content,
        check_connection: status.connected,
        live_status: true,
        active: true
      },
      active?.storage
    );

    // Prefer validation errors from this instance's configured content: rejected configs are
    // never persisted, so stored pending work may belong to an earlier deployment. Fall back
    // to stored deployment status when there is no rejected config to report.
    const deploying_status =
      rejectedConfig ??
      (deploying == null
        ? undefined
        : await api.getSyncRulesStatus(
            apiHandler,
            deploying.content,
            {
              include_content,
              check_connection: status.connected,
              live_status: true,
              active: false
            },
            deploying.storage
          ));

    return internal_routes.DiagnosticsResponse.encode({
      ...serviceResponse,
      connections: [
        {
          ...status,
          // TODO update this in future
          postgres_uri: status.uri
        }
      ],
      active_sync_rules: active_status,
      deploying_sync_rules: deploying_status,
      sync_config_source
    });
  }
});

export const getSchema = routeDefinition({
  path: '/api/admin/v1/schema',
  method: router.HTTPMethod.POST,
  authorize: authApi,
  validator: schema.createTsCodecValidator(internal_routes.GetSchemaRequest, { allowAdditional: true }),
  handler: async (payload) => {
    const apiHandler = payload.context.service_context.routerEngine.getAPI();

    return internal_routes.GetSchemaResponse.encode(await api.getConnectionsSchema(apiHandler));
  }
});

export const reprocess = routeDefinition({
  path: '/api/admin/v1/reprocess',
  method: router.HTTPMethod.POST,
  authorize: authApi,
  validator: schema.createTsCodecValidator(internal_routes.ReprocessRequest, { allowAdditional: true }),
  handler: async (payload) => {
    const {
      context: { service_context }
    } = payload;
    // Report missing migrations before reading the configs needed to build the replacement.
    await service_context.migrations.ensureMigrations();
    const {
      storageEngine: { activeBucketStorage }
    } = service_context;
    const apiHandler = service_context.routerEngine.getAPI();
    const next = await activeBucketStorage.getDeployingSyncConfig();
    if (next != null) {
      throw new errors.ServiceError({
        status: 409,
        code: ErrorCode.PSYNC_S4106,
        description: 'Busy processing sync config - cannot reprocess'
      });
    }

    await assertConfiguredSyncConfigValid(service_context.syncConfigEngine);

    const active = await activeBucketStorage.getActiveSyncConfig();
    if (active == null) {
      throw new errors.ServiceError({
        status: 422,
        code: ErrorCode.PSYNC_S4104,
        description: 'No active sync config'
      });
    }
    // There are some differences between this and using asUpdateOptions():
    // 1. This always re-parses the source YAML. If there are changes to the Sync Streams compiler, that can affect the sync plan.
    // 2. If the source does not set the storage version, this will update it do the current version.
    // We can consider tweaking this behavior in the future.
    const compiled = assertAcceptedSyncConfig(
      await service_context.syncConfigEngine.validate(active.content.sync_rules_content)
    );

    storage.logSyncConfigErrors(compiled.parsed);
    const new_rules = await activeBucketStorage.updateSyncRules({
      config: compiled,
      version_label: active.content.version_label,
      forceNewReplicationStream: true
    });

    const baseConfig = await apiHandler.getSourceConfig();

    return internal_routes.ReprocessResponse.encode({
      connections: [
        {
          // Previously the connection was asserted with `!`
          tag: baseConfig.tag,
          id: baseConfig.id,
          slot_name: new_rules.replicationStreamName
        }
      ]
    });
  }
});

class FakeSyncRulesContentForValidation extends storage.PersistedSyncConfigContent {
  constructor(
    private readonly schema: SourceSchema,
    data: storage.PersistedSyncConfigContentData
  ) {
    super(data);
  }

  parsed(options: storage.ParseSyncConfigOptions): storage.ParsedSyncConfigSet {
    const syncConfig = parseSyncConfig(this.sync_rules_content, {
      ...options,
      schema: this.schema
    });

    let hydrated: HydratedSyncConfig | undefined;
    return {
      replicationStreamId: this.replicationStreamId,
      replicationStreamName: this.replicationStreamName,
      syncConfigs: [syncConfig],
      hydrationState: DEFAULT_HYDRATION_STATE,
      get hydratedSyncConfig(): HydratedSyncConfig {
        hydrated ??= syncConfig.config.hydrate({
          hydrationState: DEFAULT_HYDRATION_STATE,
          sqlite: nodeSqlite(sqlite)
        });
        return hydrated;
      }
    };
  }

  async getSyncConfigStatus(): Promise<storage.PersistedSyncConfigStatus | null> {
    return null;
  }
}

export const validate = routeDefinition({
  path: '/api/admin/v1/validate',
  method: router.HTTPMethod.POST,
  authorize: authApi,
  validator: schema.createTsCodecValidator(internal_routes.ValidateRequest, { allowAdditional: true }),
  handler: async (payload) => {
    const {
      context: { service_context }
    } = payload;
    const content = payload.params.sync_rules;
    const apiHandler = service_context.routerEngine.getAPI();

    const schemaData = await api.getConnectionsSchema(apiHandler);
    const schema = new StaticSchema(schemaData.connections);

    const sync_rules = new FakeSyncRulesContentForValidation(schema, {
      // Dummy values
      replicationStreamId: 0,
      replicationStreamName: '',
      storageVersion: storage.LEGACY_STORAGE_VERSION,
      sync_rules_content: content,
      compiled_plan: null,
      syncConfigState: storage.SyncRuleState.PROCESSING
    });

    const connectionStatus = await apiHandler.getConnectionStatus();
    if (!connectionStatus) {
      return internal_routes.ValidateResponse.encode({
        errors: [{ level: 'fatal', message: 'No connection configured', ts: new Date().toISOString() }],
        connections: []
      });
    }

    const status = (await api.getSyncRulesStatus(apiHandler, sync_rules, {
      include_content: false,
      check_connection: connectionStatus.connected,
      live_status: false,
      active: false
    }))!;

    if (connectionStatus == null) {
      status.errors.push({ level: 'fatal', message: 'No connection configured', ts: new Date().toISOString() });
    }

    return internal_routes.ValidateResponse.encode(status);
  }
});

/**
 * Checks if a client token works, the same way the sync endpoints check it, and returns the reason if it doesn't.
 */
export const validateToken = routeDefinition({
  path: '/api/admin/v1/validate-token',
  method: router.HTTPMethod.POST,
  authorize: authApi,
  validator: schema.createTsCodecValidator(internal_routes.ValidateTokenRequest, { allowAdditional: true }),
  handler: async (payload) => {
    const { context: tokenContext, tokenError } = await generateContext(
      payload.context.service_context,
      payload.params.token
    );
    if (tokenContext != null) {
      return internal_routes.ValidateTokenResponse.encode({
        valid: true,
        user_id: tokenContext.token_payload.userIdString
      });
    }

    return internal_routes.ValidateTokenResponse.encode({
      valid: false,
      error: {
        code: tokenError.errorData.code,
        description: tokenError.errorData.description,
        configuration_details: tokenError.configurationDetails,
        cause: describeCause(tokenError)
      }
    });
  }
});

/** The underlying error's message and code, such as ECONNREFUSED for a JWKS request. Left out if it repeats the description. */
function describeCause(error: AuthorizationError): string | undefined {
  const cause = error.cause as { message?: unknown; code?: unknown } | undefined;
  if (typeof cause?.message != 'string' || cause.message == error.errorData.description) {
    return undefined;
  }
  const message = cause.message.trim();
  return typeof cause.code == 'string' ? `${message} (${cause.code})` : message;
}

export const ADMIN_ROUTES = [executeSql, diagnostics, getSchema, reprocess, validate, validateToken];
