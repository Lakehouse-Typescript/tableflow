# Tableflow features

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Guide](docs/usage.md)

## Read Kafka records

- Describe raw JSON values with an inline schema or infer a schema from samples.
- Decode Avro, JSON Schema and Protobuf records through Confluent Schema Registry.
- Save invalid records and their original bytes in a [dead-letter topic](docs/configuration.md#dead-letter-topic).

## Write lakehouse tables

- Use `TableflowMaterializer` to write Iceberg or Delta tables and monitor progress from TypeScript.
- Choose append or upsert behavior and use checkpoints to resume processing after a restart.

## Manage Tableflow Cloud

- Use `TableflowCloudClient` to manage topics and catalog integrations.
- Collect all pages of regions, topics or integrations through the client's listing helpers.

[Use the TypeScript API](docs/usage.md#use-the-typescript-api) · [Run the local pipeline](README.md#run-the-local-pipeline) · [Materialization](docs/materialization.md) · [Manage Tableflow Cloud](docs/usage.md#manage-tableflow-cloud)
