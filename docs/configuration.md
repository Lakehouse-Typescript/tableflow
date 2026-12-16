# Configuration

The CLI reads a JSON configuration file. The TypeScript API accepts the same
settings as a `TableflowMaterializerConfig` object.

## Basic Iceberg configuration

```json
{
  "kafka": {
    "brokers": ["localhost:9092"],
    "topic": "orders",
    "groupId": "tableflow-orders",
    "autoOffsetReset": "earliest"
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
    "writeMode": "APPEND",
    "recordFailureStrategy": "FAIL",
    "metadataColumnNamingScheme": "PORTABLE"
  }
}
```

Run it with `npx tableflow --config ./tableflow.json`. When `table.name` is
omitted, Tableflow uses the Kafka topic name.

## Kafka

| Setting | Required | Default | Purpose |
| --- | --- | --- | --- |
| `kafka.brokers` | Yes | — | Kafka broker addresses used to connect to the cluster. |
| `kafka.topic` | Yes | — | Topic that Tableflow reads. |
| `kafka.groupId` | Yes | — | Consumer group used for this materialization. |
| `kafka.autoOffsetReset` | No | `earliest` | Start at the beginning or at new records when the group has no committed offset and the table has no source checkpoint. |
| `consumer` | No | Kafka client defaults, with `isolationLevel: read_committed` | Consumer options supported by [`kafka-platform`](https://github.com/Lakehouse-Typescript/kafka-platform). Tableflow commits group offsets after table writes; keep `autoCommitIntervalMs` unset to preserve that ordering. Set `isolationLevel: read_uncommitted` to include records from open or aborted transactions. |

The `kafka` object also accepts the Kafka client connection options, including
TLS and SASL settings supported by `kafka-platform`.
Tableflow reads the Kafka cluster ID at startup and records it with the source
checkpoint, so the Kafka principal needs `DESCRIBE` access on the cluster.
When a table checkpoint exists, Tableflow seeks to its saved partition offsets
on each consumer assignment. Configuration keys are checked at startup to catch
spelling errors.

## Schema Registry and wire formats

`schemaRegistry.baseUrl` is required. The client also accepts `basicAuth`, a
`bearerToken`, custom `headers`, or a custom `fetch` implementation. Supply one
authentication method for the registry.

Schema Registry requests use a 10-second timeout and retry transient network,
HTTP 429, and HTTP 5xx responses three times by default. Configure
`schemaRegistry.timeoutMs` and `schemaRegistry.maxRetries` to tune those values.
Request timeouts range from 1 to 2,147,483,647 ms. HTTP redirects are followed
within the configured origin.
The latest subject schema is shared within a poll batch. Set
`schemaRegistry.latestSchemaCacheMs` to reuse it across batches; the default
`0` checks the registry for each poll batch so new schemas take effect promptly.
For RAW inputs, a nonzero TTL sets the refresh interval for schema updates.

By default, Tableflow looks up the `<topic>-key` and `<topic>-value` subjects.
Set `schemaSubjects.key` or `schemaSubjects.value` to use different subjects.

| Setting | Default | Behavior |
| --- | --- | --- |
| `wireFormat.key` | `AUTO` | Decode a Confluent-framed key when its header is present; otherwise keep the key as bytes. Set `RAW` to decode unframed keys with the latest key subject schema. |
| `wireFormat.value` | `AUTO` | Decode a Confluent-framed value when its header is present; otherwise read the latest schema from the value subject. |
| `schemaRegistry.timeoutMs` | `10000` | Maximum time for one registry request. |
| `schemaRegistry.maxRetries` | `3` | Retries for transient network, HTTP 429, and HTTP 5xx responses; accepts `0` through `10`. |
| `schemaRegistry.latestSchemaCacheMs` | `0` | How long to reuse the latest schema across poll batches; `0` refreshes on each poll batch. |

Set a role to `CONFLUENT` when all records for that role use Confluent framing,
or `RAW` when they contain schema data without a Confluent header. Supported
Schema Registry schema types are Avro, JSON Schema, and Protobuf.
In `AUTO`, a value beginning with byte `0x00` and at least five bytes is treated
as framed. Set `wireFormat.value` to `RAW` for raw Avro values with that prefix.

## Iceberg output

Set `catalog.url` to an Iceberg REST catalog endpoint. The catalog options also
accept a bearer `token`, `oauth2` settings, `warehouse`, catalog `properties`,
custom `headers`, and a `fileIO` adapter. `catalog.allowLocalFileIO: true`
enables the local adapter for development.

| Setting | Required | Default | Purpose |
| --- | --- | --- | --- |
| `table.namespace` | Yes | — | Iceberg namespace used for the table. |
| `table.name` | No | Kafka topic name | Iceberg table name. |
| `table.format` | No | `ICEBERG` | Selects Iceberg or Delta output. |
| `table.writeMode` | No | `APPEND` | Selects append or keyed upsert writes. |
| `table.recordFailureStrategy` | No | `FAIL` | Keep invalid Kafka records at the current checkpoint (`FAIL`) or skip them while recording their offsets (`SKIP`). |
| `table.metadataColumnNamingScheme` | No | `PORTABLE` | Selects the source metadata column names. |
| `table.allowUncheckpointedExistingTable` | No | `false` | Allow an existing table with no saved Tableflow checkpoint to begin from the configured Kafka group position. |
| `table.batch.maxRecords` | No | No limit | Maximum records per table commit when batching is enabled. |
| `table.batch.maxWaitMs` | No | `1000` | Maximum time to collect a batch when batching is enabled. |

Set `table.batch` to collect records across polls, for example
`{"maxRecords": 5000, "maxWaitMs": 2000}`. Without `table.batch`, each poll is
committed separately.

`SKIP` applies to invalid Kafka record payloads, keys, and required values. It
persists skipped offsets with the rest of the batch, including an empty commit
when an output table exists and the batch produces no rows. Schema Registry,
catalog, and storage failures remain visible as run failures. The materializer
status reports the skipped record count and the latest skipped record's topic,
partition, offset, and error.
Before the first output table exists, skipped records advance the Kafka group
position; the first successful table write establishes the table checkpoint.

The shared configuration requires `table.namespace` for both output formats.
Delta writes use `delta.location` as the table location.

## Delta output

Set `table.format` to `DELTA` and provide a Delta table location. This CLI
example writes to a local directory:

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
    "location": "file:///warehouse/orders",
    "allowLocalFileIO": true
  },
  "table": {
    "namespace": ["analytics"],
    "format": "DELTA",
    "writeMode": "UPSERT"
  }
}
```

For object storage, construct `TableflowMaterializer` from TypeScript and pass
a `DeltaFileIO` adapter in `delta.fileIO`. Its `writeIfAbsent` must atomically
create the complete object and return `false` when the destination exists.
An optional `replace` method atomically updates the checkpoint hint. A custom adapter can also be
passed through `catalog.fileIO` for Iceberg output.

## Credentials

The CLI uses the JSON values as written. Generate the file from your secret
store or environment when a configuration contains credentials. The TypeScript
API can build the config directly from environment variables and pass secrets
without writing them into a file.
