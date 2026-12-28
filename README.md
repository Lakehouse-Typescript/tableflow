# Tableflow — Kafka to Apache Iceberg and Delta Lake in TypeScript

Turn Kafka topics into Iceberg or Delta Lake tables and resume from a committed checkpoint. Use inline JSON schemas or Confluent Schema Registry for Avro, JSON Schema and Protobuf. Manage Confluent Tableflow Cloud with the same package.

Node.js 22.15+ · [`tableflow` on npm](https://www.npmjs.com/package/tableflow) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/tableflow/blob/main/FEATURES.md) · [Local and cloud configuration](docs/usage.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

[![CI](https://github.com/Lakehouse-Typescript/tableflow/actions/workflows/ci.yml/badge.svg)](https://github.com/Lakehouse-Typescript/tableflow/actions/workflows/ci.yml)

<a id="install-and-start"></a>

## Quick start

For an existing Kafka deployment, install the package in your application.

```sh
npm install tableflow
```

Set your brokers, topic and catalog in [tableflow.json](docs/usage.md#configure-a-materializer), then run `npx tableflow --config ./tableflow.json`. The CLI defaults to append mode. For a keyed change stream, [apply Debezium JSON updates and deletes](docs/materialization.md#debezium-json) with UPSERT or [stream registered Debezium Avro from PostgreSQL into Iceberg](docs/postgres-iceberg.md).

## Run the local pipeline

For a complete example, use a source checkout with npm, OpenSSL, Python 3 and `venv`. The first run needs network access to install a temporary catalog and PyIceberg.

```sh
npm ci
npm run example:iceberg
```

The example starts Kafka and an Iceberg catalog, writes 1,000 orders across three partitions and resumes from the checkpoint for 500 more. Both TypeScript and PyIceberg verify **1,500 orders**, their offsets and the total in cents. The example closes the services and removes its temporary files.

## Guides

[Configure schemas](docs/configuration.md) · [Run the materializer in TypeScript](docs/usage.md#use-the-typescript-api) · [Tune the pipeline](docs/pipeline-example.md) · [Manage Tableflow Cloud](docs/cloud-api.md)
