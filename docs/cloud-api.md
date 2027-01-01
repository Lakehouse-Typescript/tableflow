# Confluent Tableflow Cloud API

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](usage.md)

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
request headers, or `fetch` to provide a custom fetch implementation. Set a
custom `baseUrl` to the API origin or root path, and pass request credentials
through `apiKey`, `apiSecret`, and `headers`.
Requests time out after 30 seconds by default. Set `timeoutMs` to change the
limit, and `maxPages` to change the list-all limit of 1,000 pages.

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

Use `listTopics`, `listRegions`, or `listCatalogIntegrations` for one page.
Each accepts `pageSize` and an optional `pageToken`. The `listAll...` methods
follow pagination links and collect every result.

Use `topicPages`, `regionPages`, or `catalogIntegrationPages` to process one
page at a time. The first request starts when the loop starts. Each iteration
fetches one page, so a `break` stops at the current page.

```ts
const signal = AbortSignal.timeout(15_000);
for await (const page of client.topicPages({ ...scope, pageSize: 20 }, { signal })) {
  const topic = page.data.find((item) => item.spec.display_name === 'orders');
  if (topic) {
    console.log(topic.spec.display_name);
    break;
  }
}
```

Both forms of automatic pagination use `pageSize` for the first request,
retain the original filters, and honor `maxPages`. Pass `{ signal }` as the
final argument to cancel a request or a sequence of pages.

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

Update methods include the supplied environment and Kafka cluster scope in the
request body. Topic patches support configuration and table formats, and can
resume a topic with `suspended: false`. Catalog integration patches use the
configuration fields supported for updates.

## Handle API errors

Failed HTTP requests throw `TableflowApiError`. It includes the HTTP `status`,
parsed `errors`, `requestId`, `retryAfter`, and available rate limit values:
`retryAfter` is reported in seconds for either numeric or HTTP-date headers.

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
