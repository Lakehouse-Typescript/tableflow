# Tableflow local and cloud configuration

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md)

[Configure a materializer](#configure-a-materializer) · [Use the TypeScript API](#use-the-typescript-api) · [Manage Tableflow Cloud](#manage-tableflow-cloud) · [Guides](#guides) · [Administer cloud resources](#administer-cloud-resources) · [Resource cleanup](#resource-cleanup) · [Check error types](#check-error-types) · [Development](#development)

<a id="tableflow--local-and-cloud-configuration"></a>

[Project and setup](../README.md)

## Configure a materializer

For a running Kafka broker, Schema Registry and Iceberg REST catalog, save the settings below as `tableflow.json`.

```json
{
  "kafka": {
    "brokers": ["localhost:9092"],
    "topic": "orders",
    "groupId": "tableflow-orders"
  },
  "schemaRegistry": {
    "baseUrl": "http://localhost:8081"
  },
  "catalog": {
    "url": "http://localhost:8181",
    "allowLocalFileIO": true
  },
  "table": {
    "namespace": ["analytics"],
    "name": "orders",
    "format": "ICEBERG",
    "writeMode": "APPEND"
  }
}
```

Run the materializer from the same directory.

```sh
npx tableflow --config ./tableflow.json
```

For Iceberg output, the Kafka topic name is the table name when `table.name` is
omitted. A new consumer group starts at the earliest Kafka offset, and the
materializer uses `APPEND` mode by default. See the
[configuration guide](configuration.md) for all options and a Delta
example.

For raw JSON, set `sourceSchemas.value` to an inline JSON Schema and omit
`schemaRegistry`. The [schema guide](configuration.md#json-schemas-and-schema-registry)
also covers sample inference and mixed registry and inline sources.

To keep valid records moving while you investigate malformed ones, configure a
[Kafka dead-letter topic](configuration.md#dead-letter-topic). Tableflow
waits for Kafka to acknowledge the rejected records before advancing the batch
checkpoint. The default behavior is still to stop on the first invalid record.

## Use the TypeScript API

Use `TableflowIcebergMaterializerConfig` or `TableflowDeltaMaterializerConfig`
when a helper builds settings for a specific destination. The shared
`TableflowMaterializerConfig` accepts either destination. Every
`TableflowMaterializerMetric` includes the source topic and table format in
`labels.topic` and `labels.format`.

The API gives your application control over configuration, shutdown, and
materializer status:

```ts
import {
  TableflowMaterializer,
  type TableflowMaterializerConfig,
} from 'tableflow';

const config: TableflowMaterializerConfig = {
  kafka: {
    brokers: ['localhost:9092'],
    topic: 'orders',
    groupId: 'tableflow-orders',
  },
  schemaRegistry: { baseUrl: 'http://localhost:8081' },
  catalog: {
    url: 'http://localhost:8181',
    allowLocalFileIO: true,
  },
  table: {
    namespace: ['analytics'],
    name: 'orders',
    format: 'ICEBERG',
    writeMode: 'APPEND',
  },
};

const materializer = new TableflowMaterializer(config);
const controller = new AbortController();

const stop = () => controller.abort();
process.once('SIGINT', stop);
process.once('SIGTERM', stop);
try {
  await materializer.run({ signal: controller.signal });
} finally {
  process.off('SIGINT', stop);
  process.off('SIGTERM', stop);
  console.log(materializer.status);
}
```

Press Ctrl+C to stop the worker and print its final status. To restart in
the same process, create a new materializer and controller. The `status` property reports
its state, source topic, output table, record counts, tombstone counts, and the
time of the last committed batch. The CLI handles `SIGINT` and `SIGTERM` for
you.

## Manage Tableflow Cloud

Use `TableflowCloudClient` to list regions, manage topics, and manage catalog
integrations. Credentials can come from your application’s secret store or
environment:

```ts
import { TableflowCloudClient } from 'tableflow';

const apiKey = process.env.CONFLUENT_CLOUD_API_KEY;
const apiSecret = process.env.CONFLUENT_CLOUD_API_SECRET;
if (!apiKey || !apiSecret) throw new Error('Set the Confluent Cloud API credentials');

const client = new TableflowCloudClient({ apiKey, apiSecret });
const topics = await client.listAllTopics({
  environment: 'env-12345',
  kafkaCluster: 'lkc-12345',
});
```

Use `regionPages`, `topicPages`, or `catalogIntegrationPages` to read one page
at a time. A loop can stop after any page, keeping memory use proportional
to the page size.

```ts
for await (const page of client.topicPages({ environment: 'env-1', kafkaCluster: 'lkc-1' })) {
  console.log(page.data.length);
  if (page.data.length > 0) break;
}
```

Use `listAllRegions`, `listAllTopics`, and `listAllCatalogIntegrations` to collect
all pages into one array. See the [Cloud API guide](cloud-api.md)
for request cancellation, filters, and error details.

## Guides

- [Configuration](configuration.md): Kafka, Schema Registry, Iceberg, and
  Delta options and defaults.
- [Materialization](materialization.md): schema mapping, APPEND and UPSERT
  behavior, and restart checkpoints.
- [Confluent Tableflow Cloud API](cloud-api.md): client setup and resource
  management.
- [Releasing](releasing.md): package publication and release setup.

## Administer cloud resources

Use `import { TableflowCloudClient, TableflowApiError } from 'tableflow/cloud'`
for cloud operations and their request and response types. Use `TableflowMaterializer`
from `tableflow` for local materialization and progress reporting.

## Resource cleanup

Use `await using` with `TableflowMaterializer` to call `close()` on scope exit.

Keep the materializer in scope across batches. Leaving the scope waits for its normal
shutdown sequence.

## Check error types

Import `isTableflowError` from `tableflow` or `tableflow/errors`.
`isTableflowError(error, 'SCHEMA_UNSUPPORTED')` narrows `error.code` to
`'SCHEMA_UNSUPPORTED'`. Pass `error` alone to match the class. Pass several values to match any one of them.

## Development

Run the standard checks with `npm test`, `npm run lint`, and
`npm run format:check`.

Run `npm run test:dependencies` to build and test with the locked, minimum,
and latest published dependencies in separate clean installs. To check one
set, use `npm run test:dependencies -- latest`, `minimum`, or `locked`.
The check uses the public npm registry and temporary directories.
Temporary files are created under the home directory. Set `TABLEFLOW_TEST_TMPDIR`
to choose another writable directory. The matrix uses the workspace Schema
Registry command when available. Set `SCHEMA_REGISTRY_CLI` to choose another.

To exercise a local Kafka broker, Schema Registry, and Delta restart together,
run the integration check. The locked Kafka Platform package supplies the
registry command. OpenSSL creates a temporary controller certificate.

```sh
npm run test:integration:kafka
```

Set `SCHEMA_REGISTRY_CLI` to use another registry command. The live registry
check in `npm test` uses the installed command when available.

Run `npm run test:integration:recovery` to exercise worker crashes, rebalances
and schema changes. KafkaJS independently reads committed offsets. Set
`KAFKA_BROKERS` to exercise an existing broker.

Install Iceberg Catalog and set `ICEBERG_CATALOG_CLI` to its CLI to include
the Iceberg restart and schema evolution check.

```sh
catalog_dir=$(mktemp -d)
npm install --prefix "$catalog_dir" --no-save 'iceberg-catalog@>=0.6.1'
ICEBERG_CATALOG_CLI="$catalog_dir/node_modules/iceberg-catalog/dist/cli.js" \
  npm run test:integration:kafka
```

### Check schema cache eviction

Refresh an existing schema, then fill the cache. The fixtures check that the
least recently used entry is evicted and its next lookup reloads it from the
source.

```sh
npm run build
node --test test/source-schemas-cache.test.mjs
```
