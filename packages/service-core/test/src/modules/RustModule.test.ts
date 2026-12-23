import { container, logger } from '@powersync/lib-services-framework';
import { expect, test, vi } from 'vitest';

import { modules, ServiceContextContainer, ServiceContextMode } from '@/index.js';
import { CompoundConfigCollector } from '@/util/config/compound-config-collector.js';
import { resolveRustAddonPath } from '@powersync/service-rust-types/testing';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const rustModuleTest = test.extend('rustAddonPath', { scope: 'worker' }, async ({}, { onCleanup }) => {
  const [path, cleanup] = await resolveRustAddonPath();
  onCleanup(cleanup);

  return path;
});

rustModuleTest('can initialize rust module', async ({ rustAddonPath }) => {
  // The module's child logger inherits log() from the shared logger, so the Rust side binds this spy.
  const log = vi.spyOn(logger, 'log');

  const module = new modules.RustModule({ name: 'Rust', addonPath: rustAddonPath });
  await module.loadRust();

  // Log events are forwarded asynchronously through a threadsafe function, so we can't inspect them synchronously.
  await vi.waitFor(() => {
    expect(log).toHaveBeenCalledWith(
      expect.objectContaining({
        level: 'info',
        message: 'Initializing Rust module for PowerSync Open Edition'
      })
    );
  });
});

test('continues initialization when the optional Rust addon cannot be loaded', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'powersync-missing-addon-'));
  const warning = vi.spyOn(logger, 'warn');
  try {
    const configuration = await new CompoundConfigCollector().collectConfig({
      config_base64: Buffer.from(JSON.stringify({ storage: { type: 'postgresql' } })).toString('base64')
    });
    const context = new ServiceContextContainer({ serviceMode: ServiceContextMode.API, configuration });
    const module = new modules.RustModule({ name: 'Rust', addonPath: join(directory, 'missing.node') });

    await expect(module.initialize(context)).resolves.toBeUndefined();
    expect(container.getOptional(modules.RustModule.id)).toBeNull();
    expect(warning).toHaveBeenCalledWith(
      'Unable to load the optional Rust addon; continuing without it.',
      expect.any(Error)
    );
  } finally {
    warning.mockRestore();
    await rm(directory, { recursive: true, force: true });
  }
});
