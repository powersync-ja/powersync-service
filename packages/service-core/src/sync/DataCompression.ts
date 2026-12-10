import type {
  CreateSyncStreamAdapter,
  CreateSyncStreamAdapterOptions,
  SyncStreamAdapter
} from './SyncStreamAdapter.js';

/**
 * Optional implementation registered by service editions supporting Zstd row compression.
 * Core only negotiates support. No production compressor is included in Open Edition.
 * Each invocation owns one connection's state and must obey the SyncStreamAdapter contract.
 */
export abstract class DataCompressionProvider {
  abstract createAdapter: CreateSyncStreamAdapter;
}

const passthrough: SyncStreamAdapter = { transform: (source) => source };

/** The service config gates installation of this factory; clients must also opt in over BSON. */
export function createDataCompressionAdapter(
  options: CreateSyncStreamAdapterOptions,
  provider: DataCompressionProvider
): SyncStreamAdapter {
  if (!options.isEncodingAsBson || !options.params.data_compression) {
    return passthrough;
  }
  return provider.createAdapter(options);
}
