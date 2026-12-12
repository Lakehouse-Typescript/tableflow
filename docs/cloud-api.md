# Confluent Tableflow Cloud API

`TableflowCloudClient` provides typed access to the Confluent Tableflow v1 API.
It supports region lookup, topic management, and catalog integration
management.

## Create a client

The default API base URL is `https://api.confluent.cloud`. The client uses
Confluent Cloud API key credentials:

```ts
import { TableflowCloudClient } from 'tableflow';

const apiKey = process.env.CONFLUENT_CLOUD_API_KEY;
const apiSecret = process.env.CONFLUENT_CLOUD_API_SECRET;
if (!apiKey || !apiSecret) throw new Error('Set the Confluent Cloud API credentials');

const client = new TableflowCloudClient({ apiKey, apiSecret });
```

Pass `baseUrl` to use an API-compatible endpoint, `headers` for additional
request headers, or `fetch` to provide a custom fetch implementation.

## List regions and topics

List regions, optionally filtered by cloud:

```ts
const regions = await client.listAllRegions({ cloud: 'AWS' });
```

Topic operations are scoped to a Confluent Cloud environment and Kafka
cluster:

```ts
const scope = {
  environment: 'env-12345',
  kafkaCluster: 'lkc-12345',
};

const topics = await client.listAllTopics({ ...scope, tableFormats: ['ICEBERG'] });
```

Use `listTopics` and `listRegions` to fetch one page at a time. Use their
`listAll...` versions to follow pagination links and collect every result.
The list methods accept `pageSize` and, for single-page requests, `pageToken`.
Pass `{ signal }` as the final argument to cancel a request or list operation.

## Manage resources

Topic methods are `getTopic`, `createTopic`, `updateTopic`, and `deleteTopic`.
Catalog integration methods are `listCatalogIntegrations`,
`listAllCatalogIntegrations`, `getCatalogIntegration`,
`createCatalogIntegration`, `updateCatalogIntegration`, and
`deleteCatalogIntegration`.

For example, create a managed Iceberg topic:

```ts
const topic = await client.createTopic({
  spec: {
    display_name: 'orders',
    storage: { kind: 'Managed' },
    environment: { id: 'env-12345' },
    kafka_cluster: { id: 'lkc-12345' },
    table_formats: ['ICEBERG'],
  },
});
```

The exported TypeScript types describe topic formats, storage providers,
catalog integrations, list results, and update payloads.

## Handle API errors

Failed HTTP requests throw `TableflowApiError`. It includes the HTTP `status`,
parsed `errors`, `requestId`, `retryAfter`, and available rate limit values:

```ts
import { TableflowApiError } from 'tableflow';

try {
  await client.listAllTopics({
    environment: 'env-12345',
    kafkaCluster: 'lkc-12345',
  });
} catch (error) {
  if (error instanceof TableflowApiError) {
    console.error(error.status, error.requestId, error.errors);
  }
  throw error;
}
```
