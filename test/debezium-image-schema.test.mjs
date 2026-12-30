import assert from 'node:assert/strict';
import { mkdtemp, readFile, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { RestCatalog } from 'iceberg-typescript';
import { decodeParquet } from 'iceberg-typescript/parquet';
import { LocalTable } from 'iceberg-typescript/table';
import { TableflowMaterializer } from '../dist/index.js';
import { icebergSchemaForSources } from '../dist/schema/schema-mapping.js';
import { metadataNames } from '../dist/schema/table-schema.js';
import { envelope, keySchema, registry } from './support/debezium-avro.mjs';
import { installPartitionedKafka } from './support/partitioned-kafka.mjs';
import { mockCatalogConnect } from './support/transactional-catalog.mjs';

test('Iceberg applies partial composite deletes and retains the row on a conflicting component', async (t) => {
  const location = await mkdtemp(join(tmpdir(), 'tableflow-delete-'));
  t.after(() => rm(location, { recursive: true, force: true }));
  mockCatalogConnect(t, RestCatalog, async () => ({
    namespaceExists: async () => true,
    tableExists: async () => false,
    createTable: async (_, schema) => LocalTable.create(location, schema),
    loadTable: async () => LocalTable.open(location),
    async transaction(_, work) {
      return work({
        table: await this.loadTable(),
        async mergeInto(...args) {
          this.table = await this.table.mergeInto(...args);
        },
      });
    },
  }));
  const message = (id, change) => () => ({
    key: Buffer.from(JSON.stringify({ id, region: 'west' })),
    value: Buffer.from(JSON.stringify(change)),
  });
  const create = (id) => message(id, { op: 'c', after: { id, region: 'west', amount: 10 } });
  const records = [
    create(1),
    create(2),
    message(1, { op: 'd', before: { region: 'west' } }),
    message(2, { op: 'd', before: { id: 2, region: 'east' } }),
  ];
  const controller = new AbortController();
  const kafka = installPartitionedKafka(t, { logs: new Map([[0, records]]), assignment: [0], controller });
  const worker = new TableflowMaterializer({
    kafka: { brokers: ['localhost:9092'], topic: 'orders', groupId: 'orders' },
    catalog: { url: 'http://catalog.test/v1' },
    sourceSchemas: {
      key: { type: 'JSON_SAMPLE', samples: [{ id: 1, region: 'west' }] },
      value: { type: 'JSON_SAMPLE', samples: [{ id: 1, region: 'west', amount: 10 }] },
    },
    table: {
      namespace: ['orders'],
      format: 'ICEBERG',
      writeMode: 'UPSERT',
      valueEnvelope: 'DEBEZIUM',
      recordFailureStrategy: 'SKIP',
      batch: { maxWaitMs: 0 },
    },
  });
  await worker.run({ signal: controller.signal });
  assert.equal(worker.status.recordsSkipped, 1n);
  assert.match(worker.status.lastSkippedRecord.error, /'region'.*before/u);
  assert.equal(kafka.committed.get(0), 4n);
  const table = await LocalTable.open(location);
  assert.match(table.currentSnapshot().summary['tableflow.kafka.offsets'], /"nextOffset":"4"/u);
  const rows = await Array.fromAsync(table.scan());
  assert.deepEqual(
    rows.map((r) => [r.id, r.region, r.cflt_metadata_offset]),
    [[2n, 'west', 1n]],
  );
});

test('registered deletes compare the old timestamp in milliseconds with the Kafka key in microseconds', async (t) => {
  const location = await mkdtemp(join(tmpdir(), 'tableflow-delete-'));
  t.after(() => rm(location, { recursive: true, force: true }));
  const row = (name, unit) => ({
    type: 'record',
    name,
    fields: [{ name: 'at', type: { type: 'long', logicalType: 'timestamp-' + unit } }],
  });
  const key = row('Key', 'micros');
  const after = row('Current', 'micros');
  const schema = JSON.parse(envelope(1).schema);
  schema.fields[0].type = ['null', row('Previous', 'millis')];
  schema.fields[1].type = ['null', after];
  const source = registry(1, { ...keySchema(), schema: JSON.stringify(key) });
  const schemaRegistry = {
    ...source,
    async fetch(input) {
      const entry = await (await source.fetch(input)).json();
      if (entry.subject === 'orders-value') entry.schema = JSON.stringify(schema);
      return Response.json(entry);
    },
  };

  // Confluent IDs 9 and 1. Avro positive longs use zigzag encoding.
  const thousand = [0xd0, 0x0f];
  const twoThousand = [0xa0, 0x1f];
  const change = (micros, before) => () => ({
    key: Buffer.from([0, 0, 0, 0, 9, ...micros]),
    value: Buffer.from([
      0,
      0,
      0,
      0,
      1,
      ...(before ? [2, ...before, 0] : [0, 2, ...micros]),
      2,
      (before ? 'd' : 'c').charCodeAt(0),
    ]),
  });
  const records = [
    change(thousand),
    change(twoThousand),
    change(thousand, [2]), // 1 ms matches 1,000 µs
    change(twoThousand, twoThousand), // 2,000 ms differs from 2,000 µs
  ];
  const controller = new AbortController();
  const kafka = installPartitionedKafka(t, { logs: new Map([[0, records]]), assignment: [0], controller });
  const worker = new TableflowMaterializer({
    kafka: { brokers: ['localhost:9092'], topic: 'orders', groupId: 'orders' },
    schemaRegistry,
    delta: { location, allowLocalFileIO: true },
    table: {
      namespace: ['orders'],
      format: 'DELTA',
      writeMode: 'UPSERT',
      valueEnvelope: 'DEBEZIUM',
      recordFailureStrategy: 'SKIP',
      batch: { maxWaitMs: 0 },
    },
  });
  await worker.run({ signal: controller.signal });
  assert.equal(worker.status.recordsSkipped, 1n);
  assert.equal(worker.status.lastSkippedRecord.offset, 3n);
  assert.equal(worker.status.tombstonesDeleted, 1n);
  assert.equal(kafka.committed.get(0), 4n);
  const files = (await readdir(location)).filter((name) => name.endsWith('.parquet'));
  assert.equal(files.length, 1);
  const tableSchema = icebergSchemaForSources(
    { format: 'AVRO', schema: key },
    { format: 'AVRO', schema: after },
    metadataNames('PORTABLE'),
  );
  const rows = await decodeParquet(await readFile(join(location, files[0])), tableSchema);
  assert.deepEqual(
    rows.map((r) => [r.at, r.cflt_metadata_offset]),
    [[2000n, 1n]],
  );
});
