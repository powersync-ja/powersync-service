import {
  AbstractModule,
  CompoundConfigCollector,
  createDataCompressionAdapter,
  DataCompressionProvider,
  framework,
  ModuleManager,
  ServiceContextContainer,
  ServiceContextMode,
  StreamingSyncRequest,
  syncLineToBson,
  type CreateSyncStreamAdapterOptions,
  type StreamingSyncBatch,
  type StreamingSyncLine
} from '@/index.js';
import { Binary, deserialize, UUID } from 'bson';
import { describe, expect, test, vi } from 'vitest';

const options = (
  isEncodingAsBson: boolean,
  requested?: boolean | Record<string, unknown>
): CreateSyncStreamAdapterOptions => ({
  params: { data_compression: requested },
  isEncodingAsBson,
  signal: new AbortController().signal,
  reportDataSyncedBytesDiff: vi.fn()
});

async function serviceContext(enabled?: boolean) {
  const configuration = await new CompoundConfigCollector().collectConfig({
    config_base64: Buffer.from(
      JSON.stringify({
        storage: { type: 'mongodb' },
        api: enabled === undefined ? undefined : { data_compression: { enabled } }
      })
    ).toString('base64')
  });
  return new ServiceContextContainer({ configuration, serviceMode: ServiceContextMode.API });
}

describe('data compression negotiation', () => {
  test('encodes dictionary ids and references as native BSON UUIDs', () => {
    const id = new UUID();
    const lines: StreamingSyncLine[] = [
      { dictionary: { id, dictionary: Buffer.from('dictionary bytes') } },
      {
        data: {
          bucket: 'test',
          dict: id,
          after: '0',
          next_after: '1',
          has_more: false,
          data: [{ op: 'PUT', op_id: '1', checksum: 1, c: Buffer.from('compressed bytes'), dict: id }]
        }
      }
    ];
    const dictionary = deserialize(syncLineToBson(lines[0]));
    const chunk = deserialize(syncLineToBson(lines[1]));
    for (const value of [dictionary.dictionary.id, chunk.data.dict, chunk.data.data[0].dict]) {
      expect(value).toBeInstanceOf(UUID);
      expect(value.sub_type).toBe(Binary.SUBTYPE_UUID);
      expect(value.equals(id)).toBe(true);
    }
  });

  test.each(
    [false, true].flatMap((bson) =>
      [undefined, false, true, {}, { future: 1 }].map((requested) => ({ bson, requested }))
    )
  )('requires client opt-in and BSON: %j', ({ bson, requested }) => {
    const adapter = { transform: (source: AsyncIterable<StreamingSyncBatch>) => source };
    const provider: DataCompressionProvider = { createAdapter: vi.fn(() => adapter) };
    const input = options(bson, requested);
    const result = createDataCompressionAdapter(input, provider);
    if (bson && requested !== undefined && requested !== false) {
      expect(provider.createAdapter).toHaveBeenCalledExactlyOnceWith(input);
      expect(result).toBe(adapter);
    } else {
      expect(provider.createAdapter).not.toHaveBeenCalled();
      const source = { async *[Symbol.asyncIterator]() {} };
      expect(result.transform(source)).toBe(source);
    }
  });

  test.each([true, false, {}, { future: 1 }])('accepts client capability %j', (requested) => {
    expect(StreamingSyncRequest.decode({ data_compression: requested }).data_compression).toEqual(requested);
  });

  test.each([1, 'zstd', null, []])('rejects malformed client capability %j', (requested) => {
    expect(() => StreamingSyncRequest.decode({ data_compression: requested } as any)).toThrow();
  });
});

describe('data compression configuration', () => {
  test.each([undefined, false])('is disabled with enabled=%s', async (enabled) => {
    using lookup = vi.spyOn(framework.container, 'getOptional').mockReturnValue(null);
    const context = await serviceContext(enabled);
    expect(context.configuration.data_compression).toEqual({ enabled: false });
    expect(context.syncContext.createSyncStreamAdapter).toBeUndefined();
    await expect(new ModuleManager().initialize(context)).resolves.toBeUndefined();
  });

  test('enabled without a production implementation fails startup, never selecting the Node example', async () => {
    using lookup = vi.spyOn(framework.container, 'getOptional').mockReturnValue(null);
    const context = await serviceContext(true);
    expect(context.configuration.data_compression).toEqual({ enabled: true });
    await expect(new ModuleManager().initialize(context)).rejects.toThrow(
      'api.data_compression.enabled requires a registered data compression adapter'
    );
  });

  test('checks capabilities after edition modules initialize', async () => {
    using lookup = vi.spyOn(framework.container, 'getOptional').mockReturnValue(null);
    const provider: DataCompressionProvider = {
      createAdapter: (options) => ({ transform: (source) => source })
    };
    class CompressionModule extends AbstractModule {
      constructor() {
        super({ name: 'test-compression' });
      }
      async initialize() {
        lookup.mockReturnValue(provider);
      }
      async teardown() {}
    }
    const context = await serviceContext(true);
    const manager = new ModuleManager();
    manager.register([new CompressionModule()]);
    await expect(manager.initialize(context)).resolves.toBeUndefined();
    expect(lookup).toHaveBeenCalledWith(DataCompressionProvider);
  });

  test('uses the registered production provider for negotiated connections', async () => {
    const context = await serviceContext(true);
    const adapter = { transform: (source: AsyncIterable<StreamingSyncBatch>) => source };
    const provider: DataCompressionProvider = { createAdapter: vi.fn(() => adapter) };
    using lookup = vi.spyOn(framework.container, 'getImplementation').mockReturnValue(provider);
    const request = options(true, {});
    expect(context.syncContext.createSyncStreamAdapter!(request)).toBe(adapter);
    expect(lookup).toHaveBeenCalledWith(DataCompressionProvider);
    expect(provider.createAdapter).toHaveBeenCalledExactlyOnceWith(request);
  });

  test('rejects a non-boolean enabled flag', async () => {
    await expect(
      new CompoundConfigCollector().collectConfig({
        config_base64: Buffer.from(
          JSON.stringify({
            storage: { type: 'mongodb' },
            api: { data_compression: { enabled: 'true' } }
          })
        ).toString('base64')
      })
    ).rejects.toThrow();
  });
});
