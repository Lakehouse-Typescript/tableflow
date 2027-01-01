# Configuration

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](usage.md)

[Basic Iceberg configuration](#basic-iceberg-configuration) · [Kafka](#kafka) · [JSON schemas and Schema Registry](#json-schemas-and-schema-registry) · [Iceberg output](#iceberg-output) · [Dead-letter topic](#dead-letter-topic) · [Delta output](#delta-output) · [Credentials](#credentials)

The CLI reads a JSON configuration file. The TypeScript API accepts the same
settings as a `TableflowMaterializerConfig` object.

Each configuration selects one output backend. Iceberg is the default and uses
`catalog`. Set `table.format` to `DELTA` to select `delta`. When switching
formats, replace the backend settings with those for the selected format.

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
omitted, Tableflow uses the Kafka topic name. Use `npx tableflow --help` to list
the command-line options and `npx tableflow --version` to show the installed
version.

## Kafka

| Setting | Requirement | Default | Purpose |
| --- | --- | --- | --- |
| `kafka.brokers` | Required | Set explicitly | Kafka broker addresses used to connect to the cluster. |
| `kafka.topic` | Required | Set explicitly | Topic that Tableflow reads. |
| `kafka.groupId` | Required | Set explicitly | Consumer group used for this materialization. |
| `kafka.autoOffsetReset` | Optional | `earliest` | Start at the beginning or at new records when both the group offset and the table checkpoint are unset. |
| `consumer` | Optional | Kafka client defaults, with `isolationLevel: read_committed` | Consumer options supported by [`kafka-platform`](https://github.com/Lakehouse-Typescript/kafka-platform). Tableflow controls offset commits after table writes. Set `isolationLevel: read_uncommitted` to include records from open or aborted transactions. |
| `stallTimeoutMs` | Optional | `300000` | How long an active batch can wait for commit progress before reporting a stall. Set to zero to turn reporting off. |
| `maxBufferedBytes` | Optional | `268435456` | Maximum estimated bytes of Kafka records retained for batching. Oversized input stops materialization before its offsets are committed. |

The `kafka` object also accepts the Kafka client connection options, including
TLS and SASL settings supported by `kafka-platform`.
Tableflow reads the Kafka cluster ID at startup and records it with the source
checkpoint, so the Kafka principal needs `DESCRIBE` access on the cluster.
When a table checkpoint exists, Tableflow seeks to its saved partition offsets
on each consumer assignment. Configuration keys are checked at startup to catch
spelling errors.

## JSON schemas and Schema Registry

For raw JSON, provide a schema for the value directly

```json
{
  "sourceSchemas": {
    "value": {
      "type": "JSON",
      "schema": {
        "type": "object",
        "properties": {
          "id": { "type": "integer" },
          "amount": { "type": "integer" }
        },
        "required": ["id", "amount"],
        "additionalProperties": false
      }
    }
  }
}
```

The same setting is available for JSON object keys. Each role can use an inline
schema or a registry subject. Keys default to raw bytes when the schema is omitted.
For development, `{"type":"JSON_SAMPLE","samples":[{"id":1,"amount":100}]}`
infers a schema from supplied examples. Include representative values for optional
fields, nested objects, and array items. The inferred schema stays fixed for
the run and validates every record. `inferJsonSchema(samples)` also exposes the
generated schema so you can review and reuse it.

`schemaRegistry.baseUrl` supplies schemas for registry subjects. The client also accepts `basicAuth`, a
`bearerToken`, custom `headers`, or a custom `fetch` implementation. Supply one
authentication method for the registry.

Point Tableflow at any Confluent-compatible registry. For a local registry,
run an installed `schema-registry-kafka --bootstrap-servers localhost:9092`.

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
| `wireFormat.key` | `AUTO` | Decode an inline key schema or a framed registry key. Other keys remain bytes. Set `RAW` to use the latest registry key schema. |
| `wireFormat.value` | `AUTO` | Decode an inline JSON value or a framed registry value. Raw registry values use the latest value subject. |
| `schemaRegistry.timeoutMs` | `10000` | Maximum time for one registry request. |
| `schemaRegistry.maxRetries` | `3` | Retries for transient network, HTTP 429, and HTTP 5xx responses; accepts `0` through `10`. |
| `schemaRegistry.latestSchemaCacheMs` | `0` | How long to reuse the latest schema across poll batches; `0` refreshes on each poll batch. |

Set a role to `CONFLUENT` when all records for that role use Confluent framing,
or `RAW` for schema data with the Confluent header omitted. Inline JSON
sources use raw JSON. Supported Schema Registry types are Avro, JSON Schema, and Protobuf.
In `AUTO`, a value beginning with byte `0x00` and at least five bytes is treated
as framed. Set `wireFormat.value` to `RAW` for raw Avro values with that prefix.

## Iceberg output

Set `catalog.url` to an Iceberg REST catalog endpoint. The catalog options also
accept a bearer `token`, `oauth2` settings, `warehouse`, catalog `properties`,
custom `headers`, and a `fileIO` adapter. `catalog.allowLocalFileIO: true`
enables the local adapter for development.

| Setting | Requirement | Default | Purpose |
| --- | --- | --- | --- |
| `table.namespace` | Required | Set explicitly | Iceberg namespace used for the table. |
| `table.name` | Optional | Kafka topic name | Iceberg table name. |
| `table.format` | Optional | `ICEBERG` | Selects Iceberg or Delta output. |
| `table.valueEnvelope` | Optional | Plain row | Use [`DEBEZIUM`](materialization.md#debezium-json) with `UPSERT` and an inline JSON after schema or a [registered Avro envelope](postgres-iceberg.md). |
| `table.writeMode` | Optional | `APPEND` | Selects append or keyed upsert writes. |
| `table.icebergMergeOnRead` | Optional | `false` | Enables Iceberg merge-on-read for UPSERT and sets the table's `write.merge.mode` property. |
| `table.recordFailureStrategy` | Optional | `FAIL` | Stop on invalid records (`FAIL`), skip them (`SKIP`), or save them in Kafka before continuing (`DEAD_LETTER`). |
| `table.deadLetterTopic` | Required for `DEAD_LETTER` | Set explicitly | Destination topic on the source Kafka cluster. |
| `table.metadataColumnNamingScheme` | Optional | `PORTABLE` | Selects the source metadata column names. |
| `table.allowUncheckpointedExistingTable` | Optional | `false` | Start an existing table at the configured Kafka group position before its first Tableflow checkpoint. |
| `table.batch.maxRecords` | Optional | `10000` | Maximum records per table commit. |
| `table.batch.maxBytes` | Optional | `33554432` | Estimated working bytes per table commit. |
| `table.batch.maxWaitMs` | Optional | `1000` with `table.batch`, `25` for default UPSERT batching | Maximum time to collect a batch. |

Set `table.batch` to collect records across polls, for example
`{"maxRecords": 5000, "maxBytes": 33554432, "maxWaitMs": 2000}`. The default
UPSERT window collects ready polls for up to 25 ms. APPEND commits each poll
separately within the record and byte limits. Set `maxWaitMs` to `0` to
commit immediately. The byte estimate includes payload expansion and per-record
overhead. A single record larger than the limit is committed on its own.
Full batches already in the buffer are committed before the next poll.

`SKIP` and `DEAD_LETTER` apply to invalid Kafka record payloads, keys, required
values, and records whose schema ID the registry confirms is unregistered.
Both save skipped offsets with the rest of the batch, including an empty commit
for an existing output table when every row is skipped. Schema Registry,
catalog, and storage failures remain visible as run failures. The materializer
status reports the skipped record count and the latest skipped record's topic,
partition, offset, and error.
Before the first output table exists, skipped records advance the Kafka group
position; the first successful table write establishes the table checkpoint.

The shared configuration requires `table.namespace` for both output formats.
Delta writes use `delta.location` as the table location.

## Dead-letter topic

Create a separate Kafka topic such as `orders.rejected` on the source cluster.
Grant the materializer permission to describe and write to it. Set the two
options in your existing `table` object in the CLI or TypeScript configuration.

```json
{
  "namespace": ["analytics"],
  "recordFailureStrategy": "DEAD_LETTER",
  "deadLetterTopic": "orders.rejected"
}
```

For example, if offsets 10 and 12 are valid and 11 is malformed, Tableflow sends
11 to `orders.rejected`. It waits for Kafka acknowledgements (`acks: -1`) for
every destination partition before writing the valid rows and checkpoint 13.
This also applies when every record goes to the dead-letter topic. The batch
stays pending until delivery succeeds. Transient errors trigger retries with backoff. Leave
`kafka.transactionalId` unset and `kafka.enable2Pc` disabled.

Delivery is **at least once**. A restart or rebalance after publication and
before the table commit can repeat a rejection. Deduplicate using the Kafka
key, a JSON array of `[clusterId, groupId, topic, partition, offset]`. Use a
fresh group or destination when recreating a source topic with reused offsets.
Tableflow routes each record to its source partition number modulo the number
of destination partitions.

The UTF-8 JSON value follows the exported `TableflowDeadLetter` type. Version 1
includes the key fields above, `timestamp` in milliseconds, `leaderEpoch`,
`error.code`, `error.message`, `keyBase64`, `valueBase64` and an ordered
`headers` array of `{ key, valueBase64 }`. Offsets and timestamps are decimal
strings. Base64 preserves the original bytes, including any schema framing.
Null stays `null` and empty bytes become `""`. To recover a rejected value
from a Kafka consumer record in Node.js, use

```ts
import type { TableflowDeadLetter } from 'tableflow';

function originalValue(record: { value: Uint8Array }) {
  const entry: TableflowDeadLetter = JSON.parse(Buffer.from(record.value).toString('utf8'));
  if (entry.version !== 1) throw new Error('Unsupported dead-letter version');
  return entry.valueBase64 === null ? null : Buffer.from(entry.valueBase64, 'base64');
}
```

Restrict read access and set retention for the original payloads and headers.
Allow room for base64 expansion and the JSON envelope in the topic's message
size limit. An oversized rejection blocks the batch. The `skipped` event and
`status.lastSkippedRecord` include `deadLetterTopic` after successful processing.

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
API can build the config directly from environment variables and keep secrets
in memory.
