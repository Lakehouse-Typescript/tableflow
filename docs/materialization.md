# Materialization

Tableflow reads one Kafka topic, decodes its records with Schema Registry, and
writes them to Iceberg or Delta. A table stores the decoded value fields, an
encoded Kafka key, and source metadata.

## Schema mapping

Tableflow supports Avro, JSON Schema, and Protobuf value schemas. It resolves
registered schema references and decodes nested Protobuf message indexes. For
values, `AUTO` uses a Confluent header to select a schema by ID; raw values use
the latest schema for the configured subject. JSON Schema records are validated
against their registered schema before row mapping. Validation supports Draft
04, 06, 07, 2019-09, and 2020-12, including registered references, declared
types, required properties, enumerations, numeric and string constraints, and
standard formats. JSON `date` values map to Iceberg dates, and `date-time`
values map to microsecond timestamps.

Before each write, rows are checked against Iceberg integer ranges, decimal
precision and scale, required nested values, fixed byte lengths, and the
precision supported by their timestamp types.

For keys, `AUTO` decodes Confluent-framed keys and keeps unframed keys as bytes.
Set `wireFormat.key` to `RAW` to decode raw keys with the latest key subject
schema. Decoded Avro, Protobuf, and JSON object key fields are added to each
row. The original Kafka key is also stored as base64 in `cflt_key`, including
scalar keys.

Nullable Avro fields and optional JSON or Protobuf fields become optional table
fields. New nullable top-level value fields with a null default are added
automatically, and historical records fill those fields with null during an
additive rollout. Tableflow checks each intervening subject version and evolves
the table to the latest compatible schema before writing an older in-flight
record. Existing Iceberg field IDs are preserved. Use
explicit schema transitions for key identity changes, nested type changes, and
Protobuf field number changes.

## APPEND and UPSERT

`APPEND` writes each non-tombstone record as a new row. A Kafka tombstone has a
null value and does not add a row.

`UPSERT` keeps the latest value for each Kafka topic, partition, and key. It
requires a Kafka key. A tombstone removes the row for that key and partition.
When a batch contains several updates for the same key, Tableflow applies the
latest record in that batch. Iceberg applies batch updates and tombstones in one
table commit. Delta uses per-file Kafka partition statistics to skip files that
cannot contain a partition being updated, and reads files when the statistics
are inconclusive.

Delta materialization checks the active protocol, table properties, and field
metadata before each write. UPSERT honors the table's `delta.appendOnly`
setting, and writes proceed when the table metadata fits the writer profile.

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
offsets before committing Kafka consumer offsets. Iceberg source offsets are
stored in snapshot summaries. Delta source offsets are stored in commit
metadata, a checkpointed table metadata property, and per-partition transaction
actions. Iceberg table properties and Delta metadata record the Kafka cluster
ID alongside the source topic. For earlier commits, recovery reads offsets from
the matching JSON commit; the next Tableflow commit persists the complete
offset state in table metadata. Retain the matching JSON commit through that
transition.

Delta materialization targets the classic V1-compatible protocol profile, with
`timestampNtz` support. At startup, Delta loads complete V1 Parquet checkpoints
and applies later JSON commits. Iceberg resumes from the active snapshot's
source offset summary. Its table properties also record the source topic so an
empty restored snapshot can resume from the beginning of available history.
Iceberg maintenance workflows should retain the source offset summary on the
active snapshot. Delta stores the source topic in `_tableflow_source.json` and
the source topic and cluster ID in `_tableflow_source_cluster.json` at the table
root; retain both markers when moving or copying a Delta location. The cluster
marker preserves the source binding when a Delta restore returns to metadata
created before Tableflow recorded the cluster ID.

On each consumer assignment, Tableflow seeks every partition to its active
table checkpoint before fetching records. The active Iceberg snapshot or Delta
version remains the source of truth after a rollback or restart. Delta RESTORE
uses the offsets saved with its target version. When a restored version has no
source checkpoint, Tableflow reports the version so the offsets can be
recovered before processing continues.

Use one stable Kafka cluster and topic for each output table. An Iceberg table
and Delta location keep their saved Kafka offsets paired with that source.
On first startup, a legacy checkpoint without a recorded cluster ID binds to
the configured cluster; later cluster changes are detected before materializing
more records.
Restoring either format to an empty Tableflow snapshot resumes the assigned
partitions from the beginning of their available history.
An empty output table with no saved checkpoint also starts from available
history. Set `table.allowUncheckpointedExistingTable` to initialize an existing
table from the configured Kafka group position when it has no saved Tableflow
checkpoint.

`TableflowMaterializer.status` reports `starting`, `running`, `stopped`, or
`failed`, plus record counts, tombstone counts, the output table, the latest
commit time, skipped record details when `table.recordFailureStrategy` is
`SKIP`, and an error message when a run fails.
