# Tableflow

[![CI](https://github.com/iceberg-capybara/tableflow/actions/workflows/ci.yml/badge.svg)](https://github.com/iceberg-capybara/tableflow/actions/workflows/ci.yml)

Materialize Kafka topics registered with Confluent Schema Registry into Iceberg
or Delta tables. The worker decodes Avro, JSON Schema, and Protobuf records.

The materializer supports APPEND and UPSERT modes with Confluent-framed or raw
data and the Schema Registry subject schema. Protobuf decoding resolves
Schema Registry references and selects nested messages from Confluent message
indexes. It stores source topic, partition, offset, timestamp, and leader epoch
metadata alongside decoded key fields and the raw key. It commits Kafka offsets
after the table write and stores per-partition offsets in the table's commit
metadata so a restart can recognize a committed write before the Kafka group
offset advances. The service uses published TypeScript Kafka, Avro, Iceberg,
and Protobuf packages, with a Schema Registry REST client included in this
project.

## Install

Install the package in your application:

```sh
npm install tableflow
```

This installs the `tableflow` command and the TypeScript API. Use Node.js
22.15 or later.

## Start the materializer

Create a JSON configuration file:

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
    "namespace": ["kafka"],
    "writeMode": "APPEND",
    "metadataColumnNamingScheme": "PORTABLE"
  }
}
```

Start the materializer with:

```sh
npx tableflow --config ./tableflow.json
```

When working from a repository checkout, install the development dependencies,
build, and run the CLI directly:

```sh
npm ci
npm run build
node dist/cli.js --config ./tableflow.json
```

The materializer reads from the beginning of the topic by default. Set
`kafka.autoOffsetReset` to `latest` to start from newly produced records.
`wireFormat.key` and `wireFormat.value` accept `AUTO`, `CONFLUENT`, or `RAW`;
set each independently when key and value serialization differ.

## Programmatic use

```ts
import { TableflowMaterializer } from 'tableflow';

const materializer = new TableflowMaterializer(config);
const controller = new AbortController();

await materializer.run({ signal: controller.signal });
```

`materializer.status` reports its lifecycle state, source table, materialized
record counts, skipped or deleted tombstones, and most recent committed batch
time.

## Confluent Tableflow Cloud API

`TableflowCloudClient` provides typed access to Tableflow v1 regions, topics,
and catalog integrations. It uses Confluent Cloud API key credentials and
includes paginated listing helpers, request cancellation, and structured API
errors.

```ts
import { TableflowCloudClient } from 'tableflow';

const tableflow = new TableflowCloudClient({
  apiKey: process.env.CONFLUENT_CLOUD_API_KEY!,
  apiSecret: process.env.CONFLUENT_CLOUD_API_SECRET!,
});

const topics = await tableflow.listAllTopics({
  environment: 'env-12345',
  kafkaCluster: 'lkc-12345',
});

const topic = await tableflow.createTopic({
  spec: {
    display_name: 'orders',
    storage: { kind: 'Managed' },
    environment: { id: 'env-12345' },
    kafka_cluster: { id: 'lkc-12345' },
    table_formats: ['ICEBERG'],
  },
});
```

Use `listTopics`, `getTopic`, `updateTopic`, and `deleteTopic` to manage topics.
Catalog integrations provide matching list, create, get, update, and delete
methods. `listAllRegions`, `listAllTopics`, and `listAllCatalogIntegrations`
follow the API's pagination links and return all matching resources.
Set `baseUrl` to target an API-compatible endpoint, pass a custom `fetch` or
headers when needed, and provide an `AbortSignal` to cancel a request.

`TableflowApiError` includes the HTTP status, API error details, request ID,
retry delay, and rate-limit headers returned by Confluent Cloud.

## Delta Lake output

Set `table.format` to `DELTA` and supply a table URI with a writable file
adapter. Local file storage is available to the CLI:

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
  "delta": {
    "location": "file:///tmp/delta/orders",
    "allowLocalFileIO": true
  },
  "table": {
    "namespace": ["kafka"],
    "format": "DELTA",
    "writeMode": "APPEND"
  }
}
```

For object storage, pass a `WritableFileIO` adapter when constructing
`TableflowMaterializer`. The Iceberg TypeScript package provides S3, GCS, Azure,
R2, and local adapters. Configure the object-store adapter for create-only
writes so concurrent Delta commits retain their transaction ordering. Delta
tables store schema and source offsets in the transaction log, and UPSERT writes
publish replacement Parquet files and file removals in one transaction.

## Materialization sequence

The worker reads schemas from Schema Registry and creates the Iceberg table
from the topic schema. Nullable Avro fields, optional JSON properties, and
optional Protobuf fields become optional Iceberg fields. Nullable top-level
fields with null defaults evolve automatically while preserving existing
Iceberg field IDs. Protobuf message and field numbers are checked during schema
evolution. Google Protobuf `Timestamp`, `Duration`, wrapper, and JSON value
messages map to Iceberg timestamp, numeric, and JSON text fields.

APPEND writes every non-tombstone record as a row. Set `table.writeMode` to
`UPSERT` to keep the latest value for each Kafka key and partition; tombstones
then delete the matching row. The Kafka key is stored as base64 in the
`cflt_key` column and is used with the partition metadata column for matching.
When the key uses an Avro or Protobuf message schema, its decoded fields are
also available as table columns.
