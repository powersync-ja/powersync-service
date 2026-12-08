# @powersync/service-client

TypeScript client for the PowerSync instance admin API. Use it to fetch diagnostics, manage schema, validate sync config, reprocess sync state, and check client tokens.

## Installation

```bash
pnpm add @powersync/service-client @journeyapps-labs/common-sdk @powersync/service-types
```

## Configuration

The Authorization token must be one of the tokens defined in your PowerSync config:

```yaml
api:
  tokens:
    - use_a_better_token_in_production
```

## Usage

```typescript
import * as sdk from '@journeyapps-labs/common-sdk';
import { InstanceClient } from '@powersync/service-client';

const client = new InstanceClient({
  client: sdk.createNodeNetworkClient({
    headers: () => ({
      Authorization: 'Bearer <token-from-config>'
    })
  }),
  endpoint: 'https://[Your PowerSync URL here]'
});

// Get diagnostics, schema, validate sync config, reprocess, or check a client token
const diag = await client.diagnostics({ sync_rules_content: true });
const schema = await client.getSchema({});
const validation = await client.validate({ sync_rules: '...' });
const resp = await client.reprocess({});
const check = await client.validateToken({ token: '<client JWT>' });
```

## API

| Method          | Description                                                     |
| --------------- | --------------------------------------------------------------- |
| `diagnostics`   | Get connections and sync config health                          |
| `getSchema`     | Get the current schema (connections, tables)                    |
| `validate`      | Validate sync config against the current schema                 |
| `reprocess`     | Reprocess sync state for the instance                           |
| `validateToken` | Check if a client token works, and get the reason if it doesn't |

Request and response types are exported from `@powersync/service-types` (internal routes). See the `InstanceClient` and method JSDoc in source for examples and shapes.
