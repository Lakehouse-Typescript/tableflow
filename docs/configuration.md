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
| `kafka.autoOffsetReset` | No | `earliest` | Start at the beginning or at new records when the group has no committed offset. |
| `consumer` | No | Kafka client defaults | Additional consumer options supported by [`kafka-platform`](https://github.com/iceberg-capybara/kafka-platform). `groupId` and `autoOffsetReset` belong under `kafka`. |

The `kafka` object also accepts the Kafka client connection options, including
TLS and SASL settings supported by `kafka-platform`.

## Schema Registry and wire formats

`schemaRegistry.baseUrl` is required. The client also accepts `basicAuth`, a
`bearerToken`, custom `headers`, or a custom `fetch` implementation. Supply one
authentication method for the registry.

By default, Tableflow looks up the `<topic>-key` and `<topic>-value` subjects.
Set `schemaSubjects.key` or `schemaSubjects.value` to use different subjects.

| Setting | Default | Behavior |
| --- | --- | --- |
| `wireFormat.key` | `AUTO` | Decode a Confluent-framed key when its header is present; otherwise keep the key as bytes. Set `RAW` to decode unframed keys with the latest key subject schema. |
| `wireFormat.value` | `AUTO` | Decode a Confluent-framed value when its header is present; otherwise read the latest schema from the value subject. |

Set a role to `CONFLUENT` when all records for that role use Confluent framing,
or `RAW` when they contain schema data without a Confluent header. Supported
Schema Registry schema types are Avro, JSON Schema, and Protobuf.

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
| `table.metadataColumnNamingScheme` | No | `PORTABLE` | Selects the source metadata column names. |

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
a `WritableFileIO` adapter in `delta.fileIO`. A custom adapter can also be
passed through `catalog.fileIO` for Iceberg output.

## Credentials

The CLI uses the JSON values as written. Generate the file from your secret
store or environment when a configuration contains credentials. The TypeScript
API can build the config directly from environment variables and pass secrets
without writing them into a file.
