import { container, logger } from '@powersync/lib-services-framework';
import { DataCompressionProvider } from '../sync/DataCompression.js';
import * as system from '../system/system-index.js';
import { AbstractModule, TearDownOptions } from './AbstractModule.js';
import { loadModules, ModuleLoaders } from './loader.js';
/**
 *  The module manager keeps track of activated modules
 */
export class ModuleManager {
  private readonly modules: Map<string, AbstractModule> = new Map();
  private moduleLoaders: ModuleLoaders | undefined;

  public register(modules: AbstractModule[]) {
    for (const module of modules) {
      if (this.modules.has(module.name)) {
        logger.warn(`Module ${module.name} already registered, skipping.`);
        continue;
      }
      this.modules.set(module.name, module);
      logger.info(`Successfully registered Module ${module.name}.`);
    }
  }

  public registerDynamicModules(moduleLoaders: ModuleLoaders) {
    this.moduleLoaders = moduleLoaders;
  }

  async initialize(serviceContext: system.ServiceContextContainer) {
    logger.info(`Loading dynamic modules...`);
    if (this.moduleLoaders) {
      const dynamicModules = await loadModules(serviceContext.configuration, this.moduleLoaders);
      this.register(dynamicModules);
    }
    logger.info(`Successfully loaded dynamic modules.`);

    logger.info(`Initializing modules...`);
    for (const module of this.modules.values()) {
      await module.initialize(serviceContext);
    }
    // Editions register their capabilities during module initialization. Reject unsupported
    // configuration before starting storage, replication, or the API server.
    if (
      serviceContext.configuration.data_compression.enabled &&
      container.getOptional(DataCompressionProvider) == null
    ) {
      throw new Error('api.data_compression.enabled requires a registered data compression adapter; none is available');
    }
    logger.info(`Successfully Initialized modules.`);
  }

  async tearDown(options: TearDownOptions) {
    for (const module of this.modules.values()) {
      await module.teardown(options);
    }
  }
}
