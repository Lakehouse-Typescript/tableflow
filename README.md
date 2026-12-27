# Tableflow — Kafka to Apache Iceberg and Delta Lake

Turn Kafka topics into Iceberg or Delta Lake tables and manage Confluent Tableflow from TypeScript. Use inline JSON schemas or Confluent Schema Registry for Avro, JSON Schema, and Protobuf. The package includes a client for the Tableflow Cloud API.

[![CI](https://github.com/Lakehouse-Typescript/tableflow/actions/workflows/ci.yml/badge.svg)](https://github.com/Lakehouse-Typescript/tableflow/actions/workflows/ci.yml)

Node.js 22.15.0+ · [`tableflow` on npm][lh-pkg] · [Ecosystem][lh-hub]

[Quick start](#install-and-start) · [Local pipeline](#run-the-local-pipeline) ·
[TypeScript API](#use-the-typescript-api) · [Tableflow Cloud](#manage-tableflow-cloud) ·
[Features](https://github.com/Lakehouse-Typescript/tableflow/blob/main/FEATURES.md) · [Guides](#guides) · [Development](#development) · [License](LICENSE)

## Install and start

Use Node.js 22.15 or later:

```sh
npm install tableflow
```

For a first run with temporary services, follow the
[local pipeline](#run-the-local-pipeline). If you already run Kafka, Schema
Registry and an Iceberg REST catalog, use the configuration below.

Create `tableflow.json` with your Kafka, Schema Registry, and Iceberg catalog
settings:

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

Start the materializer:

```sh
npx tableflow --config ./tableflow.json
```

For Iceberg output, the Kafka topic name is the table name when `table.name` is
omitted. A new consumer group starts at the earliest Kafka offset, and the
materializer uses `APPEND` mode by default. See the
[configuration guide](docs/configuration.md) for all options and a Delta
example.

For raw JSON, set `sourceSchemas.value` to an inline JSON Schema and omit
`schemaRegistry`. The [schema guide](docs/configuration.md#json-schemas-and-schema-registry)
also covers sample inference and mixed registry and inline sources.

To keep valid records moving while you investigate malformed ones, configure a
[Kafka dead-letter topic](docs/configuration.md#dead-letter-topic). Tableflow
waits for Kafka to acknowledge the rejected records before advancing the batch
checkpoint. The default behavior is still to stop on the first invalid record.

## Use the TypeScript API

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

## Run the local pipeline

Use Node.js 22.15 or later, npm, OpenSSL, and Python 3 with `venv`. From a
checkout, run the following commands with network access for the temporary
catalog and PyIceberg installations.

```sh
npm ci
npm run example:iceberg
```

The example starts Kafka and an Iceberg catalog, writes 1,000 orders across
three partitions, then resumes from the table checkpoint for another 500.
Both TypeScript and PyIceberg verify **1,500 orders**, their Kafka offsets,
and the total amount in cents. The example cleans up its services and
temporary storage on exit.

See the [pipeline guide](docs/pipeline-example.md) to reuse a local catalog
installation, compare append and upsert performance, or change the batch size.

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
all pages into one array. See the [Cloud API guide](docs/cloud-api.md)
for request cancellation, filters, and error details.

## Guides

- [Configuration](docs/configuration.md): Kafka, Schema Registry, Iceberg, and
  Delta options and defaults.
- [Materialization](docs/materialization.md): schema mapping, APPEND and UPSERT
  behavior, and restart checkpoints.
- [Confluent Tableflow Cloud API](docs/cloud-api.md): client setup and resource
  management.
- [Releasing](docs/releasing.md): package publication and release setup.

## Administer cloud resources

Use `import { TableflowCloudClient, TableflowApiError } from 'tableflow/cloud'`
for cloud operations and their request and response types. Use `TableflowMaterializer`
from `tableflow` for local materialization and progress reporting.

## Resource cleanup

Use `await using` with `TableflowMaterializer` to call `close()` on scope exit.

Keep the materializer in scope across batches. Leaving the scope waits for its normal
shutdown sequence.

## Narrow caught errors

Import `isTableflowError` from `tableflow` or `tableflow/errors`.
`isTableflowError(error, 'SCHEMA_UNSUPPORTED')` narrows `error.code` to
`'SCHEMA_UNSUPPORTED'`. Pass several values to match any of them, or just
`error` to match the class.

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

[lh-pkg]: https://www.npmjs.com/package/tableflow
[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs
