# Tableflow

[![CI](https://github.com/Lakehouse-Typescript/tableflow/actions/workflows/ci.yml/badge.svg)](https://github.com/Lakehouse-Typescript/tableflow/actions/workflows/ci.yml)

Tableflow reads records from Kafka and writes them to Iceberg or Delta tables.
It uses Confluent Schema Registry to decode Avro, JSON Schema, and Protobuf
data. The package also includes a client for the Confluent Tableflow Cloud API.

## Contents

- [Install and start](#install-and-start)
- [Use the TypeScript API](#use-the-typescript-api)
- [Manage Tableflow Cloud](#manage-tableflow-cloud)
- [Guides](#guides)

## Install and start

Use Node.js 22.15 or later:

```sh
npm install tableflow
```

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

await materializer.run({ signal: controller.signal });
console.log(materializer.status);
```

Call `controller.abort()` to stop the worker. The `status` property reports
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

The client follows pagination links for `listAllRegions`, `listAllTopics`, and
`listAllCatalogIntegrations`. See the [Cloud API guide](docs/cloud-api.md) for
all methods, request cancellation, and error details.

## Guides

- [Changelog](CHANGELOG.md)
- [Configuration](docs/configuration.md): Kafka, Schema Registry, Iceberg, and
  Delta options and defaults.
- [Materialization](docs/materialization.md): schema mapping, APPEND and UPSERT
  behavior, and restart checkpoints.
- [Confluent Tableflow Cloud API](docs/cloud-api.md): client setup and resource
  management.
- [Releasing](docs/releasing.md): package publication and release setup.

## Development

Run the standard checks with `npm test`, `npm run lint`, and
`npm run format:check`.

To exercise a local Kafka broker, Schema Registry, and Delta restart together,
build Kafka Platform and point `SCHEMA_REGISTRY_CLI` at its
`dist/schema-registry/bin/schema-registry.js` file. The integration test also
uses OpenSSL to create a temporary controller certificate.

```sh
SCHEMA_REGISTRY_CLI=/path/to/kafka-platform/dist/schema-registry/bin/schema-registry.js npm run test:integration:kafka
```

Set `ICEBERG_CATALOG_CLI` to the built Iceberg Catalog CLI's `dist/cli.js`
to include the Iceberg restart and schema evolution check.
