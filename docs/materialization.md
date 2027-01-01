# Materialization

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](usage.md)

[Schema mapping](#schema-mapping) · [APPEND and UPSERT](#append-and-upsert) · [Debezium Avro](#debezium-avro) · [Debezium JSON](#debezium-json) · [Checkpoints and restart](#checkpoints-and-restart)

Tableflow reads one Kafka topic, decodes records with inline JSON schemas or
Schema Registry, and writes them to Iceberg or Delta. A table stores the decoded
value fields, an encoded Kafka key, and source metadata.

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

Use each field name once per JSON object. The same name can appear in separate
objects, such as `before.id` and `after.id`. Tableflow checks decoded names,
including Unicode escapes, and routes duplicates through `recordFailureStrategy`.
The default `FAIL` keeps the last committed checkpoint for a corrected retry.

For a nullable JSON field, use `"type": ["string", "null"]` or pair one
typed branch with `{"type": "null"}` in `anyOf` or `oneOf`. Tableflow applies
the same mapping to nested records, list elements and map values. A required
property can still accept an explicit null. Field descriptions and Connect
column positions carry through to the table schema.

When the root schema allows both an object and null, send an object for each
row. A Kafka tombstone is a message with a null value at the protocol level.
JSON numbers such as `0e+12` and `-0.0e-9` map to zero in double columns.

For backward-compatible additions under a strict registry policy, start with
`"additionalProperties": false` on the record. A later schema can then add
an optional typed field with a null default. The original schema guarantees
that earlier records used only the fields declared at the time.

Before each write, rows are checked against Iceberg integer ranges, decimal
precision and scale, required nested values, fixed byte lengths, and the
precision supported by their timestamp types.

For a Kafka Connect Decimal field with `"connect.type": "bytes"`, send the
signed, big-endian unscaled integer as base64. At scale 2, `"BNI="` represents
`12.34` and `"1234"` represents `-26588.24`. For plain decimal strings, use
the Decimal logical type with the precision and scale alone.

For keys, `AUTO` decodes Confluent-framed keys and keeps unframed keys as bytes.
Set `wireFormat.key` to `RAW` to decode raw keys with the latest key subject
schema. Decoded Avro, Protobuf, and JSON object key fields are added to each
row. The key supplies omitted JSON fields and absent Protobuf fields with
explicit presence, including children of a shared struct. For example, a key
with `identity.tenant` and a value with `identity.name` supply both fields.
An explicit JSON or Avro `null`, a Protobuf scalar with an implicit default,
and an empty collection each supply a value. Lists and maps stay intact.
The original Kafka key is also stored as base64 in `cflt_key`, including
scalar keys. A configured key decoder validates empty bytes on upserts and
tombstones too. For opaque keys, empty bytes identify the base64 key `""`.

Nullable Avro fields and optional JSON or Protobuf fields become optional table
fields. New nullable top-level value fields with a null default are added
automatically, and historical records fill those fields with null during an
additive rollout. Tableflow checks each intervening subject version and evolves
the table to the latest compatible schema before writing an older in-flight
record. Each observed version transition is checked against the registry's
compatibility policy and Tableflow's table projection rules. Existing Iceberg
field IDs are preserved. Use
explicit schema transitions for key identity changes, nested type changes, and
Protobuf field number changes.

## APPEND and UPSERT

`APPEND` writes a new row for each record with a value. A null Kafka key
leaves key-only columns and `cflt_key` null. The value can still supply shared
columns. An inline key schema defines these columns from the first row.
After a restart, Tableflow can also recover a matching registered key schema
from the key subject, including Protobuf schemas with one top-level message.
It skips Kafka tombstones, which carry a null value.

`UPSERT` keeps the latest value for each Kafka topic, partition, and key. It
requires a Kafka key. A tombstone removes the row for that key and partition.
When a batch contains several updates for the same key, Tableflow applies the
latest record in that batch. Iceberg applies batch updates and tombstones in one
table commit. Delta groups UPSERT output into bounded files by a stable key
bucket. It uses bucket tags and file statistics to select files for updates.
If a file's partition bounds are ambiguous, Delta reads the file to find matches.
For a large tagged file with only pending deletes, a range-capable storage
adapter reads the key and partition columns first. A matching delete triggers
a full read to preserve the other rows.
For files with a v1 bucket tag and up to 10,000 rows, a scan can keep
the file intact when it finds zero matching key and partition pairs.
Delta keeps full files in place and packs smaller files with incoming
rows for the same bucket.
Unmatched tombstones can therefore advance the Kafka checkpoint while
preserving those files. Selected files with absent or invalid legacy tags
and files larger than 10,000 rows stream through the rewrite.

For Iceberg UPSERT, set `table.icebergMergeOnRead` to `true` to use
merge-on-read on format version 2 or later. New tables use version 2 and
existing tables receive the `write.merge.mode` property. This property also
applies to other writers using the table. Merge-on-read keeps existing data
files and records changes in delete files. Schedule compaction to keep reads
efficient. Readers should support Iceberg position deletes.

UPSERT collects ready polls for up to 25 ms by default. Use `table.batch` to
group more polls into larger commits and choose the maximum wait. Larger
batches reduce the number of rewrites for both Iceberg and Delta.

Delta materialization checks the active protocol, table properties, and field
metadata before each write. UPSERT honors the table's `delta.appendOnly`
setting, and writes proceed when the table metadata fits the writer profile.
Tableflow reads unmapped Delta files and checkpoints by column name, including
nested fields. This keeps keys and values aligned when compaction reorders
Parquet columns or assigns new field IDs. Use unique names within each struct.
A table may list features such as `appendOnly`, `invariants`,
`checkConstraints`, `changeDataFeed`, `generatedColumns`, `columnMapping`, or
`identityColumns` as long as its properties and columns leave them unused.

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

## Debezium Avro

Set `table.valueEnvelope` to `DEBEZIUM`, `table.writeMode` to `UPSERT`, and
`schemaRegistry.baseUrl` to your registry. Tableflow decodes the registered
envelope and projects its `after` record for both current and historical
schema versions. Nullable additions with a null default flow into the table
with the same field ID and compatibility checks as ordinary Avro records.
See [PostgreSQL changes to Iceberg](postgres-iceberg.md) for a complete configuration.

## Debezium JSON

Use one keyed table topic to keep a current-state Iceberg or Delta table. Add
these settings to the [Iceberg configuration](configuration.md#basic-iceberg-configuration).
Describe the row inside `after` with an inline JSON Schema or `JSON_SAMPLE`.

```json
{
  "sourceSchemas": {
    "value": { "type": "JSON_SAMPLE", "samples": [{ "id": 5, "name": "Ada" }] }
  },
  "table": {
    "namespace": ["analytics"],
    "name": "customers",
    "writeMode": "UPSERT",
    "valueEnvelope": "DEBEZIUM"
  }
}
```

Send raw JSON values such as `{"op":"u","after":{"id":5,"name":"Ada"}}` or
a Kafka Connect object with the change under `payload`. Snapshot reads (`r`),
creates (`c`) and updates (`u`) publish the complete after image. A delete
(`d`) with a null or omitted after image removes the keyed row. An optional
Kafka tombstone for the same key is safe to repeat. Other operations and
malformed images follow `recordFailureStrategy`.

Keep the Kafka key bytes and partition stable for each row. Use an old-key
delete and a new-key create when a primary key changes. For both JSON and
Avro, Tableflow compares decoded key fields with the after image on writes
and the supplied before image on deletes. It compares shared fields using
their Iceberg types. Within a struct, Tableflow compares the children present
in both records, including explicit nulls. A partial before image can supply
just one nested key field. Binary fields match by byte content across formats.
A conflict follows `recordFailureStrategy`.
With `SKIP` or `DEAD_LETTER`, the last valid change for that key still applies.
Each Kafka tombstone is a separate delete by key. Opaque keys identify
rows by their bytes and partition.

Each batch publishes the last change per key and partition together with its
Kafka offsets. A restart resumes from that checkpoint even if the consumer
acknowledgement was lost.

## Checkpoints and restart

### Rebuild Avro rows written by 0.2.1

Compare stored strings with the original Kafka records. For example, version
0.2.1 could write `Paris` as `84,10,80,97,114,105,115` while reporting a
successful commit. Version 0.3.0 resumes at the saved checkpoint, so earlier
rows keep their stored values.

1. Confirm that Kafka retains the required history for each partition and that
   the original schemas are available. Recover any missing history from an
   archive or the source system before rebuilding.
2. Run 0.3.0 with a fresh `kafka.groupId` and a separate empty destination
   with its own storage location. Keep the original topic, schema settings,
   and write mode. The new materializer starts at the earliest available offsets.
3. Compare both outputs at the same partition offsets. Verify strings against
   the source by partition and offset for APPEND, or by partition and key for
   UPSERT, accounting for updates and tombstones.
4. Switch readers once the replacement has caught up and passed verification.
   Keep the original table available for rollback.

### Restart behavior

Tableflow writes table data and its per-partition source offsets before
committing Kafka consumer offsets. Polls are committed in batches within the
record and estimated byte limits. UPSERT also collects ready polls for up to
25 ms. Set `table.batch` to choose the size or age limits.
`maxBufferedBytes` limits the estimated size of retained Kafka records to
256 MiB by default. An oversized batch stops the materializer before its
offsets are committed. Adjust consumer fetch and poll sizes or raise the limit
to accommodate larger records. The Kafka client, decoding and table writers
use additional memory beyond the buffered-record estimate.
Iceberg stores source offsets in snapshot summaries. Delta stores them in
per-partition transaction actions and commit metadata. Iceberg table properties
and Delta metadata record the Kafka cluster ID alongside the source topic.
For older Delta commits, recovery can read offsets from table metadata or the
matching JSON commit. Retain the matching JSON commit until a newer checkpoint
contains the transaction offsets.

Each saved offset list identifies one next offset per topic and partition.
Tableflow checks field names and exact partition numbers before it seeks.
If the checkpoint needs repair, restore the verified positions for that
table version and restart the materializer.

Delta materialization targets the classic V1-compatible protocol profile, with
`timestampNtz` support. It writes a V1 Parquet checkpoint every ten versions and
loads complete checkpoints followed by later JSON commits. Checkpoint write
failures are available through the `checkpoint_failed` observer event.
Removed file entries are retained for `delta.deletedFileRetentionDuration`
(seven days by default) and expire from new checkpoints after that period.
Manage physical file and log cleanup with Delta maintenance tools, retaining
the history needed by readers and restore operations. Data commits leave
table metadata in place.

Iceberg uses the Kafka offsets on the active snapshot. After compaction,
Tableflow follows parent links through consecutive `replace` snapshots to
find the nearest checkpoint. Iceberg uses `replace` for operations that
preserve the table's rows. The next write checks the current snapshot ID
and saves the updated offsets. When expiring snapshots, keep the checkpoint
and the snapshots linking it to the active snapshot until the next Tableflow
commit. An empty restored table can resume from the beginning of available
history using the topic recorded in its table properties.

Delta stores the source topic in `_tableflow_source.json` and
the source topic and cluster ID in `_tableflow_source_cluster.json` at the table
root; retain both markers when moving or copying a Delta location. The cluster
marker preserves the source binding when a Delta restore returns to metadata
created before Tableflow recorded the cluster ID.

On reassignment, Tableflow refreshes the active table checkpoint and seeks
both newly assigned and retained partitions. This also restores idle partitions
when the table moves back to an earlier offset. The active Iceberg snapshot or Delta
version remains the source of truth after a rollback or restart. Each commit
also saves the starting offsets of assigned partitions still waiting for
their first record, so an idle partition resumes where it began. If a tombstone
or rejected record advances Kafka before the first data row, Tableflow carries
that progress into the first table checkpoint. Reading idle positions uses
`kafka-platform` 0.3 or later. When the client exposes partition positions,
Tableflow retries temporary lookup failures before writing the batch. A
permanent lookup error stops the worker and preserves both checkpoints.
With older clients, or if a worker stops before its first commit, a partition
starts at the earliest available offset until its first saved checkpoint. Delta RESTORE
uses the offsets saved with its target version. When the source checkpoint is
missing, Tableflow reports the restored version so you can recover the offsets
before processing continues.
Use `RESTORE TO VERSION AS OF` for automatic Delta checkpoint recovery.
Timestamp restores also need a target version in the Delta commit history.
When replay reaches the same Kafka offset as the earlier run, Tableflow saves
that progress again. A restart picks up at the next record. Idle partitions
keep their restored positions through schema updates and Parquet checkpoints.

Use one stable Kafka cluster and topic for each output table. An Iceberg table
and Delta location keep their saved Kafka offsets paired with that source.
Several workers can share the same Kafka consumer group and output table.
Each worker refreshes the table checkpoint before writing and rewinds affected
batches when a concurrent commit advances their offsets. Use the same group
ID and source configuration on every worker.
On first startup, a legacy checkpoint with an unset cluster ID binds to
the configured cluster; later cluster changes are detected before materializing
more records.
Restoring either format to an empty Tableflow snapshot resumes the assigned
partitions from the beginning of their available history.
If a checkpoint moves backward during a retry or a schema change, Tableflow
discards buffered records and seeks every assigned partition again, including
idle partitions. A transient seek failure retries the rewind before the next
poll or write.

An empty output table starts from available history before its first checkpoint.
To initialize an existing table from the configured Kafka group position,
set `table.allowUncheckpointedExistingTable` when the Tableflow checkpoint is
missing. After the first commit establishes a checkpoint, turn this option off
to require checkpoint recovery on future starts.

`TableflowMaterializer.status` reports `starting`, `running`, `stopped`, or
`failed`, plus record counts, tombstone counts, the output table, the latest
commit time, skipped record details when `table.recordFailureStrategy` is
`SKIP` or [`DEAD_LETTER`](configuration.md#dead-letter-topic), and an error message and cause when a run fails. Transient failures
retry with capped backoff until the worker is stopped. Pass an observer as the
second constructor argument to receive events and counters:

```ts
const materializer = new TableflowMaterializer(config, {
  onEvent: (event) => console.log(event),
  onMetric: (metric) => console.log(metric),
});
```

When a batch waits five minutes for commit progress, Tableflow emits a
`stalled` event, a `stalls` metric and a process warning. Retrying continues.
The event and status include a `stall` snapshot with the pending operation, retry
attempt, local assignment revision and pending record count. For each pending
partition, `nextOffset` is one past the highest pending offset and `checkpoint`
is the known table resume offset, when available. Both use decimal strings.
These observations use local state. The table checkpoint can
advance before Kafka commits and before a `committed` callback arrives.
The status exposes `stalledSince` until the next successful commit, which
emits a `resumed` event. Set `stallTimeoutMs` to adjust the interval or use
zero to disable reporting. Warnings apply only to pending work.

Status counters and offsets are `bigint` values in the TypeScript API.
`JSON.stringify(materializer.status)` and `materializer.status.toJSON()` return
decimal strings for these values. The JSON form summarizes the last error cause
as text. The original cause remains available on the status object.

Iceberg stores the next Kafka offset for each partition in the same snapshot
as the rows. A restart reads the active snapshot before seeking the consumer.
When a commit response is lost, restarting reconciles against that snapshot.
Concurrent workers use the same group and refresh the checkpoint before writing.
After a rebalance, the table checkpoint preserves progress until a later Kafka
offset commit catches up.
Unknown commit and file-write results stop automatic retries. Review the
checkpoint and storage state before restarting the worker.

Delta checks the retained table creation, last materializer commit and current
head while looking for the next version. After staging data it verifies the
predecessor again before publication. A repeated batch uses the latest table
offsets so a later RESTORE can bring records back into the replay.
After log cleanup, the writer can resume from a newer complete checkpoint.
If the commit response is lost, the writer compares the saved entry with the
proposed commit and finishes any due Parquet checkpoint on an exact match.
When verification needs another attempt, confirm storage access and restart
the worker. Concurrent appends to independent partitions can reuse an uploaded
Parquet file while its schema and the table identity stay the same.

Use `getTableflowErrorCode` from `tableflow/errors` to read a typed
materialization error code across package boundaries.
