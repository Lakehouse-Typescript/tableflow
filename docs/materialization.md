# Materialization

Tableflow reads one Kafka topic, decodes its records with Schema Registry, and
writes them to Iceberg or Delta. A table stores the decoded value fields, an
encoded Kafka key, and source metadata.

## Schema mapping

Tableflow supports Avro, JSON Schema, and Protobuf value schemas. It resolves
Protobuf references registered with Schema Registry and decodes nested message
indexes. For values, `AUTO` uses a Confluent header to select a schema by ID;
raw values use the latest schema for the configured subject.

For keys, `AUTO` decodes Confluent-framed keys and keeps unframed keys as bytes.
Set `wireFormat.key` to `RAW` to decode raw keys with the latest key subject
schema. Decoded Avro, Protobuf, and JSON object key fields are added to each
row. The original Kafka key is also stored as base64 in `cflt_key`.

Nullable Avro fields and optional JSON or Protobuf fields become optional table
fields. New nullable top-level value fields with a null default are added
automatically. Existing Iceberg field IDs are preserved. Changes to a key
schema, removed fields, incompatible nested shapes, or Protobuf field numbers
need an explicit schema transition before processing continues.

## APPEND and UPSERT

`APPEND` writes each non-tombstone record as a new row. A Kafka tombstone has a
null value and does not add a row.

`UPSERT` keeps the latest value for each Kafka topic, partition, and key. It
requires a Kafka key. A tombstone removes the row for that key and partition.
When a batch contains several updates for the same key, Tableflow applies the
latest record in that batch.

Each row includes source topic, partition, offset, timestamp, and leader epoch
metadata. With the default `PORTABLE` naming scheme, the columns are:

| Column | Value |
| --- | --- |
| `cflt_metadata_topic` | Kafka topic name |
| `cflt_metadata_partition` | Kafka partition number |
| `cflt_metadata_offset` | Kafka record offset |
| `cflt_metadata_timestamp` | Record timestamp, in microseconds |
| `cflt_metadata_leader_epoch` | Kafka leader epoch, when present |

Set `table.metadataColumnNamingScheme` to `DEFAULT` to use the `$$topic`,
`$$partition`, `$$offset`, `$$timestamp`, and `$$leader-epoch` column names.

## Checkpoints and restart

For each polled batch, Tableflow writes table data and its per-partition source
offsets before committing Kafka consumer offsets. Iceberg checkpoints are
stored in table properties and snapshot summaries. Delta checkpoints are
stored in the transaction log commit metadata.

At startup, Tableflow loads the saved checkpoints. If Kafka replays records
after a restart, records below the table checkpoint are skipped. This lets the
table write and Kafka group offset recover together after an interrupted
process.

`TableflowMaterializer.status` reports `starting`, `running`, `stopped`, or
`failed`, plus record counts, tombstone counts, the output table, the latest
commit time, and an error message when a run fails.
