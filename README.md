# Tableflow - Stream Kafka topics to Apache Iceberg and Delta Lake

Append events or apply updates and deletes by record ID. Tableflow saves a checkpoint as it writes so the next run can pick up where it left off.

Define JSON schemas inline or use Confluent Schema Registry for Avro, JSON Schema and Protobuf. The package also includes a client for Confluent Tableflow Cloud.

Node.js 22.15+ · [`tableflow` on npm](https://www.npmjs.com/package/tableflow) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/tableflow/blob/main/FEATURES.md) · [Local and cloud configuration](docs/usage.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

[![CI](https://github.com/Lakehouse-Typescript/tableflow/actions/workflows/ci.yml/badge.svg)](https://github.com/Lakehouse-Typescript/tableflow/actions/workflows/ci.yml)

<a id="install-and-start"></a>

## Quick start

[Run the local pipeline](#run-the-local-pipeline) to start Kafka and an Iceberg catalog together and verify 1,500 orders across a restart. If you already have a broker, install Tableflow in your application.

```sh
npm install tableflow
```

Copy the [sample configuration](docs/usage.md#configure-a-materializer) to `tableflow.json`. Set your brokers, topic, schema registry and Iceberg catalog, then start the materializer.

```sh
npx tableflow --config ./tableflow.json
```

The CLI appends records by default. For a stream keyed by record ID, use UPSERT to [apply Debezium JSON updates and deletes](docs/materialization.md#debezium-json). For an Avro source, follow the [PostgreSQL to Iceberg walkthrough](docs/postgres-iceberg.md).

## Run the local pipeline

Use npm and OpenSSL from the repository root. The catalog is a development dependency installed by `npm ci`.

```sh
npm ci
npm run example:iceberg
```

Kafka receives 1,000 orders across three partitions. Tableflow writes them to Iceberg, then resumes from its checkpoint to process 500 more.

TypeScript verifies **1,500 orders**, their offsets and the total in cents. Add `-- --pyiceberg` for an independent read with [preinstalled PyIceberg](docs/pipeline-example.md). The script stops the services and removes its temporary files on exit.

## Command line

Run `npx tableflow --help` to see available options. Run `npx tableflow --version` to check the installed version.

Use `--config` to point to a separate configuration for each topic. To inspect what a reader will see, follow the [Kafka sink walkthrough](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/kafka-to-lakehouse.md) from a source offset to a committed table snapshot.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `tableflow`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `tableflow` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/tableflow" --version
```

## Guides

[Configure schemas](docs/configuration.md) · [Run the materializer in TypeScript](docs/usage.md#use-the-typescript-api) · [Tune the pipeline](docs/pipeline-example.md) · [Manage Tableflow Cloud](docs/cloud-api.md)
