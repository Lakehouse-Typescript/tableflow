# Changelog

## 0.2.1

- Preserve the `tableflow` executable entry in npm packages and verify packed metadata in CI.

## 0.2.0

- Validate configuration keys and bound HTTP timeouts to the supported timer range.
- Replay buffered records after rebalances and recover Delta offsets from restored versions.
- Bound Delta UPSERT files by key bucket and expire retained removal entries.
- Resolve schema references by identifier and refresh cached versions when newer records arrive.
- Report Delta checkpoint failures through the materializer observer.
- Pin workflow actions and check formatting in CI.

- Refresh source checkpoints across workers and rewind overlapping batches.
- Batch polls by size or age and expose materializer events and metrics.
- Write Delta checkpoints and preserve transaction and removal state.
- Bound schema expansion and use a safe regular expression engine for validation.
- Add retry handling, linting, type checks, and a release workflow.

## 0.1.0

- Materialize Kafka topics into Iceberg and Delta tables using Avro, JSON Schema,
  and Protobuf records from Confluent Schema Registry.
- Recover committed source offsets from Iceberg metadata and the Delta log.
- Provide a typed client for Confluent Tableflow Cloud regions, topics, and
  catalog integrations.
- Start the `tableflow` executable when it is launched through npm's installed
  command link.
- Include quick-start, configuration, materialization, and Cloud API guides.
- Publish the `tableflow` CLI and TypeScript package.
