import { loadRustAddon, RustAddon } from '@powersync/service-rust-types';

import { ServiceIdentifier } from '@powersync/lib-services-framework';
import { ServiceContextContainer } from '../system/ServiceContext.js';
import { AbstractModule, AbstractModuleOptions, TearDownOptions } from './AbstractModule.js';

export type { RustAddon };

export interface RustModuleOptions extends AbstractModuleOptions {
  addonPath: string;
}

/**
 * Loads Rust code for the PowerSync Service.
 *
 * The `.node` addon file to load is configurable, as different editions of the service use different Rust entrypoints.
 */
export class RustModule extends AbstractModule {
  readonly #addonPath: string;

  constructor(options: RustModuleOptions) {
    super(options);
    this.#addonPath = options.addonPath;
  }

  public override async initialize(context: ServiceContextContainer): Promise<void> {
    let addon: typeof RustAddon;
    try {
      [addon] = await this.loadRust();
    } catch (error) {
      this.logger.warn('Unable to load the optional Rust addon; continuing without it.', error);
      return;
    }
    context.register(RustModule.id, addon);
  }

  async loadRust(): Promise<[typeof RustAddon, RustAddon.InitializedRustModule]> {
    const addon = loadRustAddon(this.#addonPath);
    return [addon, addon.initializeRust({ logger: this.logger })];
  }

  public override async teardown(_options: TearDownOptions): Promise<void> {}

  static readonly id: ServiceIdentifier<typeof RustAddon> = 'rust-addon';
}
