import * as t from 'ts-codec';
import { anyPrimitive, enumLiteral } from './codecs.js';
import { ConnectionStatus, InstanceSchema, ServiceInfo, SyncRulesStatus } from './definitions.js';
import { SyncConfigReplicationProgress } from './progress.js';

export const GetSchemaRequest = t.object({});
export type GetSchemaRequest = t.Encoded<typeof GetSchemaRequest>;

export const GetSchemaResponse = InstanceSchema;
export type GetSchemaResponse = t.Encoded<typeof GetSchemaResponse>;

export const ExecuteSqlRequest = t.object({
  connection_id: t.string.optional(),
  sql: t.object({
    query: t.string,
    args: t.array(anyPrimitive({ string: true, number: true, boolean: true }))
  })
});
export type ExecuteSqlRequest = t.Encoded<typeof ExecuteSqlRequest>;

export const ExecuteSqlResponse = t.object({
  success: t.boolean,
  results: t.object({
    columns: t.array(t.string),
    rows: t.array(t.array(anyPrimitive({ string: true, number: true, boolean: true, null: true })))
  }),
  /** Set if success = false */
  error: t.string.optional()
});
export type ExecuteSqlResponse = t.Encoded<typeof ExecuteSqlResponse>;

export const DiagnosticsRequest = t.object({
  sync_rules_content: t.boolean.optional()
});
export type DiagnosticsRequest = t.Encoded<typeof DiagnosticsRequest>;

export const DiagnosticsResponse = t.object({
  /**
   * Connection-level errors are listed here.
   */
  connections: t.array(ConnectionStatus),

  /**
   * Present if there is a fully deployed sync config.
   *
   * Sync-config-level errors are listed here.
   */
  active_sync_rules: SyncRulesStatus.optional(),

  /**
   * Present if there is sync config in the process of being deployed / initial replication.
   *
   * Once initial replication is done, this will be placed in `active_sync_rules`.
   *
   * Sync-config-level errors are listed here.
   */
  deploying_sync_rules: SyncRulesStatus.optional(),

  sync_config_source: enumLiteral('api', 'config').optional(),

  service: ServiceInfo.optional()
});
export type DiagnosticsResponse = t.Encoded<typeof DiagnosticsResponse>;

export const ReprocessRequest = t.object({});
export type ReprocessRequest = t.Encoded<typeof ReprocessRequest>;

export const ReprocessResponse = t.object({
  connections: t.array(
    t.object({
      id: t.string.optional(),
      tag: t.string,
      slot_name: t.string
    })
  )
});
export type ReprocessResponse = t.Encoded<typeof ReprocessResponse>;

export const ValidateRequest = t.object({
  sync_rules: t.string
});
export type ValidateRequest = t.Encoded<typeof ValidateRequest>;

export const ValidateResponse = SyncRulesStatus;
export type ValidateResponse = t.Encoded<typeof ValidateResponse>;

export const ValidateTokenRequest = t.object({
  /** The client JWT, without a Bearer or Token prefix */
  token: t.string
});
export type ValidateTokenRequest = t.Encoded<typeof ValidateTokenRequest>;

export const ValidateTokenResponse = t.object({
  valid: t.boolean,
  /** Set if valid = true */
  user_id: t.string.optional(),
  /** Why the token doesn't work. Set if valid = false */
  error: t
    .object({
      code: t.string,
      description: t.string,
      /** The auth config the token was checked against, such as the known keys */
      configuration_details: t.string.optional(),
      /** The underlying error, such as why the JWKS request failed */
      cause: t.string.optional()
    })
    .optional()
});
export type ValidateTokenResponse = t.Encoded<typeof ValidateTokenResponse>;

export const ReplicationProgressRequest = t.object({});
export type ReplicationProgressRequest = t.Encoded<typeof ReplicationProgressRequest>;

export const ReplicationProgressResponse = t.object({
  sync_configs: t.array(SyncConfigReplicationProgress)
});
export type ReplicationProgressResponse = t.Encoded<typeof ReplicationProgressResponse>;
