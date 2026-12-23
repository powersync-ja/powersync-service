import { startService } from '../../lib/bootstrap.js';

startService({
  connection: {
    postgresql: () => import('@powersync/service-module-postgres').then((module) => new module.PostgresModule())
  },
  storage: {
    postgresql: () =>
      import('@powersync/service-module-postgres-storage').then((module) => new module.PostgresStorageModule())
  }
});
