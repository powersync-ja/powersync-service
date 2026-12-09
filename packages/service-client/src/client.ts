import * as sdk from '@journeyapps-labs/common-sdk';
import { internal_routes } from '@powersync/service-types';

/**
 * Client for interacting with a PowerSync instance's admin API.
 *
 * @note The Authorization token should be taken from the PowerSync config YAML section:
 * ```yaml
 * api:
 *   tokens:
 *     - use_a_better_token_in_production
 * ```
 *
 * Example usage:
 *
 * ```typescript
 * import * as sdk from '@journeyapps-labs/common-sdk';
 * import { InstanceClient } from '@powersync/service-client';
 *
 * const client = new InstanceClient({
 *   client: sdk.createNodeNetworkClient({
 *     headers: () => ({
 *       'Authorization': 'Bearer <token-from-config>'
 *     })
 *   }),
 *   endpoint: 'https://[Your PowerSync URL here]'
 * });
 * ```
 */
export class InstanceClient<C extends sdk.NetworkClient = sdk.NetworkClient> extends sdk.SDKClient<C> {
  /**
   * Get diagnostics and health information from the instance.
   * Optionally include sync config content in the response.
   *
   * Example:
   * ```typescript
   * const diag = await client.diagnostics({ sync_rules_content: true });
   * // {
   * //   service: {
   * //     version: '1.27.0'
   * //   },
   * //   connections: [
   * //     {
   * //       id: 'default',
   * //       postgres_uri: 'postgres://user@host/db',
   * //       connected: true,
   * //       errors: []
   * //     }
   * //   ],
   * //   active_sync_rules: {
   * //     content: 'streams: ...',
   * //     connections: [
   * //       {
   * //         id: 'default',
   * //         tag: 'default',
   * //         slot_name: 'powersync_default',
   * //         initial_replication_done: true,
   * //         last_lsn: '0/16B6C50',
   * //         tables: [
   * //           {
   * //             schema: 'public',
   * //             name: 'users',
   * //             replication_id: ['id'],
   * //             data_queries: true,
   * //             parameter_queries: false,
   * //             errors: []
   * //           }
   * //         ]
   * //       }
   * //     ],
   * //     errors: []
   * //   },
   * //   deploying_sync_rules: undefined,
   * //   sync_config_source: 'config'
   * // }
   * ```
   */
  diagnostics = this.createEndpoint<internal_routes.DiagnosticsRequest, internal_routes.DiagnosticsResponse>({
    path: '/api/admin/v1/diagnostics'
  });

  /**
   * Retrieve the current schema from the instance.
   *
   * Example:
   * ```typescript
   * const schema = await client.getSchema({});
   * // {
   * //   connections: [
   * //     {
   * //       id: 'default',
   * //       tag: 'default',
   * //       schemas: [
   * //         {
   * //           name: 'public',
   * //           tables: [
   * //             {
   * //               name: 'users',
   * //               columns: [
   * //                 { name: 'id', sqlite_type: 'integer', internal_type: 'int8', type: 'bigint', pg_type: 'int8' },
   * //                 { name: 'email', sqlite_type: 'text', internal_type: 'varchar', type: 'character varying', pg_type: 'varchar' }
   * //               ]
   * //             }
   * //           ]
   * //         }
   * //       ]
   * //     }
   * //   ],
   * //   defaultConnectionTag: 'default',
   * //   defaultSchema: 'public'
   * // }
   * ```
   */
  getSchema = this.createEndpoint<internal_routes.GetSchemaRequest, internal_routes.GetSchemaResponse>({
    path: '/api/admin/v1/schema'
  });

  /**
   * Validate the current configuration and schema.
   *
   * Example:
   * ```typescript
   * const validation = await client.validate({
   *   sync_rules: `config:
   *   edition: 3
   * streams:
   *   documents:
   *     query: SELECT * FROM documents WHERE id = subscription.parameter('document_id')
   * `
   * });
   * // {
   * //   content: 'streams: ...',
   * //   connections: [
   * //     {
   * //       id: 'default',
   * //       tag: 'default',
   * //       slot_name: 'powersync_default',
   * //       initial_replication_done: true,
   * //       last_lsn: '0/16B6C50',
   * //       tables: [
   * //         {
   * //           schema: 'public',
   * //           name: 'documents',
   * //           replication_id: ['id'],
   * //           data_queries: true,
   * //           parameter_queries: false,
   * //           errors: []
   * //         }
   * //       ]
   * //     }
   * //   ],
   * //   errors: []
   * // }
   * ```
   */
  validate = this.createEndpoint<internal_routes.ValidateRequest, internal_routes.ValidateResponse>({
    path: '/api/admin/v1/validate'
  });

  /**
   * Reprocess sync state for the instance.
   *
   * Example:
   * ```typescript
   * const resp = await client.reprocess({});
   * // {
   * //   connections: [
   * //     {
   * //       id: 'default',
   * //       tag: 'default',
   * //       slot_name: 'powersync_default'
   * //     }
   * //   ]
   * // }
   * ```
   */
  reprocess = this.createEndpoint<internal_routes.ReprocessRequest, internal_routes.ReprocessResponse>({
    path: '/api/admin/v1/reprocess'
  });

  /**
   * Check if a client token works, and get the reason if it doesn't.
   *
   * Example:
   * ```typescript
   * const result = await client.validateToken({ token: '<client JWT>' });
   * // {
   * //   valid: false,
   * //   error: {
   * //     code: 'PSYNC_S2101',
   * //     description: 'Could not find an appropriate key in the keystore. The key is missing or no key matched the token KID',
   * //     configuration_details: 'Known keys: <kid: dev-key, kty: oct, alg: HS256>'
   * //   }
   * // }
   * // or { valid: true, user_id: 'user-1' }
   * ```
   */
  validateToken = this.createEndpoint<internal_routes.ValidateTokenRequest, internal_routes.ValidateTokenResponse>({
    path: '/api/admin/v1/validate-token'
  });
}
