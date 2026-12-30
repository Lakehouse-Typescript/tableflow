import assert from 'node:assert/strict';
import test from 'node:test';
import { RestCatalog } from 'iceberg-typescript';
import { decodeParquet } from 'iceberg-typescript/parquet';
import { KafkaBrokerError, KafkaClient } from 'kafka-platform/client';
import { DeltaTableWriter } from '../dist/delta/delta-table.js';
import { TableflowMaterializer } from '../dist/materializer.js';
import { icebergSchemaForSources } from '../dist/schema/schema-mapping.js';
import { metadataNames } from '../dist/schema/table-schema.js';
import { change, keySchema, registry } from './support/debezium-avro.mjs';
import { installPartitionedKafka } from './support/partitioned-kafka.mjs';
import { mockCatalogConnect } from './support/transactional-catalog.mjs';

const location = '/warehouse/orders';
const jsonSchema = {
  type: 'object',
  properties: { id: { type: 'integer' } },
  required: ['id'],
  additionalProperties: false,
};

function memoryFileIO() {
  const files = new Map();
  return {
    files,
    async read(path) {
      if (!files.has(path)) throw Object.assign(new Error(`ENOENT: ${path}`), { code: 'ENOENT' });
      return Uint8Array.from(files.get(path));
    },
    async write(path, bytes) {
      files.set(path, Uint8Array.from(bytes));
    },
    async writeIfAbsent(path, bytes) {
      if (files.has(path)) return false;
      files.set(path, Uint8Array.from(bytes));
      return true;
    },
    async delete(path) {
      files.delete(path);
    },
    async *listFiles(directory) {
      const found = [...files.keys()].filter((path) => path.startsWith(`${directory}/`));
      if (found.length === 0) throw Object.assign(new Error(`ENOENT: ${directory}`), { code: 'ENOENT' });
      for (const path of found) yield { path, lastModifiedMs: 0 };
    },
  };
}

function config(fileIO, { kafka = {}, table = {}, ...overrides } = {}) {
  return {
    kafka: { brokers: ['localhost:9092'], topic: 'orders', groupId: 'orders-table', ...kafka },
    sourceSchemas: { value: { type: 'JSON', schema: jsonSchema } },
    delta: { location, fileIO },
    table: { namespace: ['kafka'], format: 'DELTA', ...table },
    ...overrides,
  };
}

function writer(fileIO, groupId = 'orders-table') {
  return new DeltaTableWriter({
    location,
    fileIO,
    appId: `tableflow:orders:${groupId}`,
    sourceTopic: 'orders',
    sourceClusterId: 'cluster',
    allowUncheckpointedExistingTable: true,
  });
}

const rowSchema = icebergSchemaForSources(
  undefined,
  { format: 'JSON', schema: jsonSchema },
  metadataNames('PORTABLE'),
  true,
);

function row(partition, offset, id) {
  return {
    id: BigInt(id),
    cflt_key: null,
    cflt_metadata_topic: 'orders',
    cflt_metadata_partition: partition,
    cflt_metadata_offset: BigInt(offset),
    cflt_metadata_timestamp: null,
    cflt_metadata_leader_epoch: null,
  };
}

const offsets = (entries) =>
  new Map(
    Object.entries(entries).map(([partition, nextOffset]) => [
      `orders\u0000${partition}`,
      { topic: 'orders', partition: Number(partition), nextOffset: BigInt(nextOffset) },
    ]),
  );

/** Read every row back from the table, as `partition:offset`. */
async function tableCoordinates(fileIO) {
  const snapshot = await writer(fileIO).load();
  const coordinates = [];
  for (const file of snapshot.activeFiles) {
    for (const item of await decodeParquet(await fileIO.read(`${location}/${file.path}`), rowSchema)) {
      coordinates.push(`${item.cflt_metadata_partition}:${item.cflt_metadata_offset}`);
    }
  }
  return coordinates.sort();
}

/** An Iceberg catalog holding one table, which a test can recreate or commit to directly. */
function icebergWarehouse(t) {
  let table;
  let created = 0;
  const summaryKey = 'tableflow.kafka.offsets';
  const createTable = (schema) => {
    const properties = {};
    const rows = [];
    created += 1;
    return {
      schema,
      rows,
      metadata: { 'format-version': 2, 'table-uuid': `table-${created}`, snapshots: [] },
      properties: () => properties,
      async updateProperties(values) {
        Object.assign(properties, values);
        return this;
      },
      async updateSchema(update) {
        update({ unionByNameWith: (next) => (this.schema = next) });
        return this;
      },
      async append(added, { snapshotSummary = {} } = {}) {
        rows.push(...added);
        const id = this.metadata.snapshots.length + 1;
        const summary = { ...snapshotSummary, 'total-records': String(rows.length) };
        this.metadata = {
          ...this.metadata,
          snapshots: [...this.metadata.snapshots, { 'snapshot-id': id, summary }],
          'current-snapshot-id': id,
        };
        return this;
      },
    };
  };
  mockCatalogConnect(t, RestCatalog, async () => ({
    async namespaceExists() {
      return true;
    },
    async tableExists() {
      return table !== undefined;
    },
    async createTable(_identifier, schema) {
      return (table = createTable(schema));
    },
    async loadTable() {
      return table;
    },
  }));
  return {
    recreate: () => (table = createTable(rowSchema)),
    commit: (rows, checkpoint) =>
      table.append(rows, {
        snapshotSummary: {
          [summaryKey]: JSON.stringify(
            Object.entries(checkpoint).map(([partition, nextOffset]) => ({
              topic: 'orders',
              partition: Number(partition),
              nextOffset: String(nextOffset),
            })),
          ),
        },
      }),
    coordinates: () =>
      table.rows.map((item) => `${item.cflt_metadata_partition}:${item.cflt_metadata_offset}`).sort(),
    checkpoint: () =>
      Object.fromEntries(
        JSON.parse(table.metadata.snapshots.at(-1).summary[summaryKey]).map((offset) => [
          offset.partition,
          offset.nextOffset,
        ]),
      ),
  };
}

function icebergConfig(kafka = {}) {
  return {
    kafka: { brokers: ['localhost:9092'], topic: 'orders', groupId: 'orders-table', ...kafka },
    sourceSchemas: { value: { type: 'JSON', schema: jsonSchema } },
    catalog: { url: 'http://catalog.test/v1', token: 'token' },
    table: { namespace: ['kafka'], format: 'ICEBERG' },
  };
}

const log = (count, base = 0) => Array.from({ length: count }, (_, index) => ({ id: base + index }));

test('an ambiguous Iceberg checkpoint stops before seeking and resumes from the repaired offset', async (t) => {
  const warehouse = icebergWarehouse(t);
  const table = warehouse.recreate();
  await warehouse.commit([row(0, 0, 0)], { 0: 1 });
  const summary = table.metadata.snapshots[0].summary;
  const saved = summary['tableflow.kafka.offsets'];
  const committed = new Map([[0, 3n]]);
  const run = () => {
    const controller = new AbortController();
    const kafka = installPartitionedKafka(t, {
      logs: new Map([[0, log(3)]]),
      assignment: [0],
      committed,
      controller,
    });
    const worker = new TableflowMaterializer(icebergConfig());
    return { kafka, done: worker.run({ signal: controller.signal }) };
  };
  for (const encoded of [
    '[{"topic":"orders","partition":0,"nextOffset":"1","next\\u004fffset":"3"}]',
    '[{"topic":"orders","partition":1e-400,"nextOffset":"3"}]',
  ]) {
    summary['tableflow.kafka.offsets'] = encoded;
    const { kafka, done } = run();
    await assert.rejects(done, { code: 'KAFKA_RECORD_INVALID' });
    assert.deepEqual(kafka.seeks, []);
    assert.deepEqual(kafka.commits, []);
    assert.deepEqual(warehouse.coordinates(), ['0:0']);
  }
  summary['tableflow.kafka.offsets'] = saved;
  const { kafka, done } = run();
  await done;
  assert.deepEqual(kafka.seeks[0], { partition: 0, offset: 1n });
  assert.deepEqual(warehouse.coordinates(), ['0:0', '0:1', '0:2']);
});

test('after Delta RESTORE a new worker resumes both replayed and newly added partitions', async (t) => {
  const fileIO = memoryFileIO();
  const initial = writer(fileIO);
  await initial.ensureSchema(rowSchema);
  await initial.append([row(0, 0, 0)], offsets({ 0: 1 }));
  const second = await initial.append([row(0, 1, 1), row(1, 0, 100)], offsets({ 0: 2, 1: 1 }));
  const restore = [
    { commitInfo: { operation: 'RESTORE', operationParameters: { version: '1' } } },
    { remove: { path: second.activeFiles[1].path, dataChange: true } },
  ];
  await fileIO.write(
    location + '/_delta_log/00000000000000000003.json',
    Buffer.from(restore.map((action) => JSON.stringify(action)).join('\n') + '\n'),
  );
  const committed = new Map([
    [0, 2n],
    [1, 1n],
  ]);
  const logs = new Map([
    [0, log(2)],
    [1, log(1, 100)],
  ]);
  async function run(assignment) {
    const controller = new AbortController();
    const kafka = installPartitionedKafka(t, { logs, assignment, committed, controller });
    const worker = new TableflowMaterializer(config(fileIO));
    await worker.run({ signal: controller.signal });
    t.mock.restoreAll();
    assert.equal(worker.status.recordsWritten, 1n);
    return kafka.seeks.slice(0, assignment.length);
  }
  assert.deepEqual(await run([0]), [{ partition: 0, offset: 1n }]);
  assert.deepEqual(await run([0, 1]), [
    { partition: 0, offset: 2n },
    { partition: 1, offset: 0n },
  ]);
  assert.deepEqual(await tableCoordinates(fileIO), ['0:0', '0:1', '1:0']);
});

for (const assignment of ['initial assignment', 'reassignment']) {
  test(
    assignment + ' replays idle Delta partitions after a restore without a new Kafka record',
    async (t) => {
      const fileIO = memoryFileIO();
      const original = writer(fileIO);
      await original.ensureSchema(rowSchema);
      await original.append([row(0, 0, 0)], offsets({ 0: 1 }));
      const current = await original.append([row(0, 1, 1), row(1, 0, 100)], offsets({ 0: 2, 1: 1 }));
      const controller = new AbortController();
      const kafka = installPartitionedKafka(t, {
        logs: new Map([
          [0, log(2)],
          [1, log(1, 100)],
        ]),
        assignment: [0, 1],
        committed: new Map([
          [0, 2n],
          [1, 1n],
        ]),
        controller,
        idlePolls: 2,
        async beforePoll(poll) {
          if (poll !== (assignment === 'initial assignment' ? 1 : 2)) return;
          const restore = [
            { commitInfo: { operation: 'RESTORE', operationParameters: { version: '1' } } },
            { remove: { path: current.activeFiles[1].path, dataChange: true } },
          ];
          await fileIO.write(
            location + '/_delta_log/00000000000000000003.json',
            Buffer.from(restore.map((action) => JSON.stringify(action)).join('\n') + '\n'),
          );
          if (assignment === 'reassignment') {
            await kafka.reassign([1], { immediately: true });
            await kafka.reassign([0, 1]);
          }
        },
      });
      const worker = new TableflowMaterializer(config(fileIO));
      await worker.run({ signal: controller.signal });
      assert.equal(worker.status.recordsWritten, 2n);
      assert.ok(kafka.seeks.some(({ partition, offset }) => partition === 0 && offset === 1n));
      assert.ok(kafka.seeks.some(({ partition, offset }) => partition === 1 && offset === 0n));
      assert.deepEqual(await tableCoordinates(fileIO), ['0:0', '0:1', '1:0']);
      assert.deepEqual((await writer(fileIO).load()).sourceOffsets, offsets({ 0: 2, 1: 1 }));
    },
  );
}

test('a partial seek retries both retained and new Iceberg partitions after an idle rollback', async (t) => {
  const warehouse = icebergWarehouse(t);
  const table = warehouse.recreate();
  await warehouse.commit([row(0, 0, 0)], { 0: 1, 1: 0 });
  await warehouse.commit([row(0, 1, 1), row(1, 0, 100)], { 0: 2, 1: 1 });
  const controller = new AbortController();
  let failed = false;
  const kafka = installPartitionedKafka(t, {
    logs: new Map([
      [0, log(2)],
      [1, log(1, 100)],
    ]),
    assignment: [0],
    committed: new Map([
      [0, 2n],
      [1, 1n],
    ]),
    controller,
    idlePolls: 2,
    async beforePoll(poll) {
      if (poll !== 2) return;
      table.rows.splice(1);
      table.metadata['current-snapshot-id'] = 1;
      await kafka.reassign([0, 1]);
    },
    beforeSeek(partition, offset) {
      if (!failed && partition === 1 && offset === 0n) {
        failed = true;
        throw Object.assign(new Error('position unavailable'), { code: 'ECONNRESET' });
      }
    },
  });
  const worker = new TableflowMaterializer(icebergConfig());
  await worker.run({ signal: controller.signal });
  assert.equal(failed, true);
  assert.equal(worker.status.recordsWritten, 2n);
  assert.deepEqual(warehouse.coordinates(), ['0:0', '0:1', '1:0']);
  assert.deepEqual(warehouse.checkpoint(), { 0: '2', 1: '1' });
});

test('takes over a partition that another worker advanced after the last refresh', async (t) => {
  const fileIO = memoryFileIO();
  const other = writer(fileIO);
  await other.ensureSchema(rowSchema);
  await other.append([row(1, 0, 100)], offsets({ 0: 0, 1: 1 }));

  const controller = new AbortController();
  const logs = new Map([
    [0, log(1)],
    [1, log(4, 100)],
  ]);
  // One record per poll puts a partition 0 batch ahead of the partition 1 batch.
  const kafka = installPartitionedKafka(t, {
    logs,
    assignment: [0],
    maxPollRecords: 1,
    controller,
    async beforePoll(poll) {
      if (poll !== 2) return;
      // The other worker commits two more partition 1 records, then leaves the group.
      await other.append([row(1, 1, 101), row(1, 2, 102)], offsets({ 1: 3 }));
      logs.get(0).push({ id: 1 });
      kafka.reassign([0, 1]);
    },
  });

  const materializer = new TableflowMaterializer(config(fileIO));
  await materializer.run({ signal: controller.signal });

  assert.equal(materializer.status.state, 'stopped');
  assert.deepEqual(await tableCoordinates(fileIO), ['0:0', '0:1', '1:0', '1:1', '1:2', '1:3']);
});

test('keeps the starting position of a partition that had no records in the first commit', async (t) => {
  for (const scenario of [
    {
      name: 'group position for an existing table',
      committed: { 0: 2n, 1: 3n },
      options: { table: { allowUncheckpointedExistingTable: true } },
    },
    { name: 'latest', committed: {}, options: { kafka: { autoOffsetReset: 'latest' } } },
  ]) {
    await t.test(scenario.name, async (t) => {
      const fileIO = memoryFileIO();
      const committed = new Map(
        Object.entries(scenario.committed).map(([partition, offset]) => [Number(partition), offset]),
      );
      const logs = new Map([
        [0, log(2)],
        [1, log(3, 100)],
      ]);

      const first = new AbortController();
      installPartitionedKafka(t, {
        logs,
        assignment: [0, 1],
        committed,
        controller: first,
        idlePolls: 2,
        beforePoll: (poll) => {
          // Only partition 0 receives a record while the first worker runs.
          if (poll === 2) logs.get(0).push({ id: 2 });
        },
      });
      await new TableflowMaterializer(config(fileIO, scenario.options)).run({ signal: first.signal });
      assert.deepEqual(await tableCoordinates(fileIO), ['0:2']);
      t.mock.restoreAll();

      logs.get(1).push({ id: 103 });
      const second = new AbortController();
      installPartitionedKafka(t, { logs, assignment: [0, 1], committed, controller: second });
      await new TableflowMaterializer(config(fileIO, scenario.options)).run({ signal: second.signal });
      assert.deepEqual(await tableCoordinates(fileIO), ['0:2', '1:3']);
    });
  }
});

test('repeats the first commit from the starting position after a rebalance', async (t) => {
  const fileIO = memoryFileIO();
  const { write } = fileIO;
  const logs = new Map([
    [0, log(3)],
    [1, []],
  ]);
  const controller = new AbortController();
  let failures = 0;
  const kafka = installPartitionedKafka(t, {
    logs,
    assignment: [0, 1],
    controller,
    idlePolls: 2,
    beforePoll: (poll) => {
      if (poll === 2) logs.get(0).push({ id: 3 });
    },
  });
  // The group rebalances during staging, before the first data commit can be published.
  fileIO.write = async (path, bytes) => {
    if (path.endsWith('.parquet') && failures++ === 0) {
      await kafka.reassign([0], { immediately: true });
      throw Object.assign(new Error('storage unavailable'), { code: 'ECONNRESET' });
    }
    return write(path, bytes);
  };
  await new TableflowMaterializer(config(fileIO, { kafka: { autoOffsetReset: 'latest' } })).run({
    signal: controller.signal,
  });
  assert.ok(failures > 1);
  assert.deepEqual(await tableCoordinates(fileIO), ['0:3']);
});

test('an uncertain first Delta commit stops the worker and a restart seeks its saved offset', async (t) => {
  const fileIO = memoryFileIO();
  const { writeIfAbsent, read } = fileIO;
  const logs = new Map([[0, log(3)]]);
  const controller = new AbortController();
  const kafka = installPartitionedKafka(t, {
    logs,
    assignment: [0],
    controller,
    idlePolls: 2,
    beforePoll(poll) {
      if (poll === 2) logs.get(0).push({ id: 3 });
    },
  });
  const firstCommit = location + '/_delta_log/00000000000000000001.json';
  let attempts = 0;
  fileIO.writeIfAbsent = async (path, bytes) => {
    const created = await writeIfAbsent(path, bytes);
    if (path === firstCommit && ++attempts === 1)
      throw Object.assign(new Error('response lost'), { code: 'ECONNRESET' });
    return created;
  };
  fileIO.read = async (path) => {
    if (attempts && path === firstCommit)
      throw Object.assign(new Error('commit temporarily hidden'), { code: 'ENOENT' });
    return read(path);
  };
  const options = config(fileIO, { kafka: { autoOffsetReset: 'latest' } });
  const first = new TableflowMaterializer(options);
  await assert.rejects(first.run({ signal: controller.signal }), (error) => {
    assert.equal(error.cause.deltaCode, 'COMMIT_STATE_UNKNOWN');
    return true;
  });
  assert.equal(first.status.state, 'failed');
  assert.equal(attempts, 1);
  assert.deepEqual(kafka.commits, []);
  t.mock.restoreAll();
  fileIO.read = read;
  fileIO.writeIfAbsent = writeIfAbsent;
  assert.deepEqual(await tableCoordinates(fileIO), ['0:3']);
  logs.get(0).push({ id: 4 });
  const restarted = new AbortController();
  const next = installPartitionedKafka(t, { logs, assignment: [0], controller: restarted });
  await new TableflowMaterializer(options).run({ signal: restarted.signal });
  assert.ok(next.seeks.some(({ partition, offset }) => partition === 0 && offset === 4n));
  assert.deepEqual(await tableCoordinates(fileIO), ['0:3', '0:4']);
  assert.equal(next.committed.get(0), 5n);
});

test('reloads idle partitions from the beginning after an Iceberg table is recreated', async (t) => {
  const warehouse = icebergWarehouse(t);
  const logs = new Map([
    [0, log(3)],
    [1, log(2, 100)],
  ]);
  const controller = new AbortController();
  const kafka = installPartitionedKafka(t, {
    logs,
    assignment: [0, 1],
    committed: new Map([
      [0, 2n],
      [1, 2n],
    ]),
    maxPollRecords: 1,
    controller,
    idlePolls: 2,
    beforePoll(poll) {
      if (poll !== 3) return;
      assert.deepEqual(warehouse.coordinates(), ['0:2']);
      assert.deepEqual(warehouse.checkpoint(), { 0: '3', 1: '2' });
      warehouse.recreate();
      logs.get(0).push({ id: 3 });
    },
  });
  await new TableflowMaterializer(icebergConfig({ autoOffsetReset: 'latest' })).run({
    signal: controller.signal,
  });
  assert.ok(kafka.seeks.some(({ partition, offset }) => partition === 1 && offset === 0n));
  assert.deepEqual(warehouse.coordinates(), ['0:0', '0:1', '0:2', '0:3', '1:0', '1:1']);
});

test('replays every assigned partition after an Iceberg rollback mid-batch', async (t) => {
  for (const scenario of ['schema update', 'partial seek failure', 'source marker retry']) {
    await t.test(scenario, async (t) => {
      const warehouse = icebergWarehouse(t);
      const table = warehouse.recreate();
      const retained = [row(0, 0, 0), row(0, 1, 1)];
      await warehouse.commit(retained, { 0: 2, 1: 0 });
      await warehouse.commit([row(0, 2, 2), row(0, 3, 3), row(1, 0, 100)], { 0: 4, 1: 1 });
      const rollback = () => {
        table.rows.splice(retained.length);
        table.metadata['current-snapshot-id'] = 1;
      };
      const options = icebergConfig();
      const transient = Object.assign(new Error('temporary failure'), { code: 'ECONNRESET' });
      if (scenario === 'schema update') {
        options.sourceSchemas.value.schema = {
          ...jsonSchema,
          properties: { ...jsonSchema.properties, note: { type: 'string' } },
        };
        const update = table.updateSchema.bind(table);
        table.updateSchema = async (change) => {
          rollback();
          return update(change);
        };
      }
      const controller = new AbortController();
      let failedSeek = false;
      const kafka = installPartitionedKafka(t, {
        // Partition 1 is idle at the old checkpoint. Only a full rewind can recover it.
        logs: new Map([
          [0, log(6)],
          [1, log(1, 100)],
        ]),
        assignment: [0, 1],
        controller,
        async beforePoll(poll) {
          if (poll !== 2) return;
          if (scenario === 'partial seek failure') rollback();
          if (scenario === 'source marker retry') {
            const replacement = warehouse.recreate();
            await warehouse.commit(retained, { 0: 2, 1: 0 });
            t.mock.method(
              replacement,
              'updateProperties',
              async () => {
                throw transient;
              },
              { times: 1 },
            );
          }
        },
        beforeSeek(partition, offset) {
          if (scenario === 'partial seek failure' && partition === 1 && offset === 0n && !failedSeek) {
            failedSeek = true;
            throw transient;
          }
        },
      });
      const retries = [];
      const worker = new TableflowMaterializer(options, {
        onEvent: (event) => {
          if (event.type === 'retry') retries.push(event);
        },
      });
      await worker.run({ signal: controller.signal });
      assert.equal(retries.length, scenario === 'schema update' ? 0 : 1);
      assert.deepEqual(warehouse.coordinates(), ['0:0', '0:1', '0:2', '0:3', '0:4', '0:5', '1:0']);
      assert.deepEqual(warehouse.checkpoint(), { 0: '6', 1: '1' });
      assert.deepEqual(
        kafka.committed,
        new Map([
          [0, 6n],
          [1, 1n],
        ]),
      );
      assert.equal(worker.status.recordsWritten, 5n);
    });
  }
});

test('keeps checkpoint-only progress when another partition creates the Delta table', async (t) => {
  const fileIO = memoryFileIO();
  const logs = new Map([
    [0, [() => ({ value: null })]],
    [1, log(1, 100)],
  ]);
  const options = config(fileIO, { table: { batch: { maxRecords: 1, maxWaitMs: 0 } } });
  const first = new AbortController();
  const kafka = installPartitionedKafka(t, { logs, assignment: [0, 1], controller: first });
  const worker = new TableflowMaterializer(options);
  await worker.run({ signal: first.signal });
  assert.equal(worker.status.tombstonesSkipped, 1n);
  assert.deepEqual((await writer(fileIO).load()).sourceOffsets, offsets({ 0: 1, 1: 1 }));
  t.mock.restoreAll();
  const second = new AbortController();
  installPartitionedKafka(t, { logs, assignment: [0, 1], committed: kafka.committed, controller: second });
  const restart = new TableflowMaterializer(options);
  await restart.run({ signal: second.signal });
  assert.equal(restart.status.recordsRead, 0n);
});

test('waits for idle Kafka positions before the first Delta checkpoint', async (t) => {
  const fileIO = memoryFileIO();
  const logs = new Map([
    [0, []],
    [1, log(3, 100)],
  ]);
  const options = config(fileIO, { kafka: { autoOffsetReset: 'latest' } });
  const first = new AbortController();
  let attempts = 0;
  installPartitionedKafka(t, {
    logs,
    assignment: [0, 1],
    controller: first,
    idlePolls: 2,
    beforePoll(poll) {
      if (poll === 2) logs.get(0).push({ id: 0 });
    },
    beforePosition(partition) {
      if (partition === 1 && ++attempts <= 2) throw new KafkaBrokerError(7, 'position timeout');
    },
  });
  await new TableflowMaterializer(options).run({ signal: first.signal });
  t.mock.restoreAll();
  logs.get(1).push({ id: 103 });
  const second = new AbortController();
  installPartitionedKafka(t, { logs, assignment: [0, 1], controller: second });
  await new TableflowMaterializer(options).run({ signal: second.signal });
  assert.deepEqual(await tableCoordinates(fileIO), ['0:0', '1:3']);
});

test('fails before writing if Kafka denies a partition position lookup', async (t) => {
  const fileIO = memoryFileIO();
  const controller = new AbortController();
  const denied = new KafkaBrokerError(29, 'denied');
  const kafka = installPartitionedKafka(t, {
    logs: new Map([
      [0, log(1)],
      [1, []],
    ]),
    assignment: [0, 1],
    controller,
    beforePosition(partition) {
      if (partition === 1) throw denied;
    },
  });
  const worker = new TableflowMaterializer(config(fileIO));
  await assert.rejects(worker.run({ signal: controller.signal }), (error) => error === denied);
  assert.equal(kafka.commits.length, 0);
  assert.equal(fileIO.files.size, 0);
});

test('keeps its starting position when another worker makes the first commit', async (t) => {
  const warehouse = icebergWarehouse(t);
  const logs = new Map([[1, log(3, 100)]]);
  const controller = new AbortController();
  installPartitionedKafka(t, {
    logs,
    assignment: [1],
    controller,
    idlePolls: 2,
    beforePoll(poll) {
      if (poll !== 2) return;
      logs.get(1).push({ id: 103 });
      // Another worker creates the table and commits its own partition first.
      warehouse.recreate();
      warehouse.commit([{ cflt_metadata_partition: 0, cflt_metadata_offset: 7n }], { 0: 8 });
    },
  });
  await new TableflowMaterializer(icebergConfig({ autoOffsetReset: 'latest' })).run({
    signal: controller.signal,
  });
  assert.deepEqual(warehouse.coordinates(), ['0:7', '1:3']);
  assert.deepEqual(warehouse.checkpoint(), { 0: '8', 1: '4' });
});

test('rereads buffered records when a rebalance interrupts a commit before the table exists', async (t) => {
  const fileIO = memoryFileIO();
  const keyed = (key, value) => () => ({
    key: Buffer.from(key),
    value: value && Buffer.from(JSON.stringify(value)),
  });
  // A tombstone creates no table, so its batch leaves only a Kafka group position behind.
  const logs = new Map([
    [0, [keyed('gone', null)]],
    [1, [keyed('kept', { id: 100 })]],
  ]);
  const controller = new AbortController();
  let commitAttempts = 0;
  installPartitionedKafka(t, {
    logs,
    assignment: [0, 1],
    controller,
    idlePolls: 2,
    beforeCommit() {
      commitAttempts += 1;
      if (commitAttempts === 1) {
        throw new KafkaBrokerError(27, 'Consumer group membership changed');
      }
    },
  });
  await new TableflowMaterializer(
    config(fileIO, { table: { writeMode: 'UPSERT', batch: { maxRecords: 1, maxWaitMs: 0 } } }),
  ).run({ signal: controller.signal });
  assert.ok(commitAttempts > 1);
  assert.deepEqual(await tableCoordinates(fileIO), ['1:0']);
});

test('reports a table commit that a rebalance overtakes', async (t) => {
  const fileIO = memoryFileIO();
  const { writeIfAbsent } = fileIO;
  const controller = new AbortController();
  const kafka = installPartitionedKafka(t, {
    logs: new Map([
      [0, log(2)],
      [1, log(2, 100)],
    ]),
    assignment: [0, 1],
    controller,
    idlePolls: 2,
  });
  // The group moves partition 1 away while the first data commit is being written.
  let rebalanced = false;
  fileIO.writeIfAbsent = async (path, bytes) => {
    const written = await writeIfAbsent(path, bytes);
    if (path.endsWith('/00000000000000000001.json') && !rebalanced) {
      rebalanced = true;
      await kafka.reassign([0], { immediately: true });
    }
    return written;
  };
  const committed = [];
  const metrics = new Map();
  const materializer = new TableflowMaterializer(config(fileIO), {
    onEvent: (event) => event.type === 'committed' && committed.push([event.records, event.written]),
    onMetric: ({ name, value }) => metrics.set(name, (metrics.get(name) ?? 0) + value),
  });
  await materializer.run({ signal: controller.signal });

  assert.deepEqual(await tableCoordinates(fileIO), ['0:0', '0:1', '1:0', '1:1']);
  assert.deepEqual(committed, [[4, 4]]);
  assert.equal(metrics.get('commits'), 1);
  assert.equal(metrics.get('records_written'), 4);
  assert.notEqual(materializer.status.lastCommittedAt, undefined);
  // Partition 1 belongs to another worker now, so its group offset is not touched.
  assert.deepEqual(kafka.commits, []);
});

const deadLetters = { recordFailureStrategy: 'DEAD_LETTER', deadLetterTopic: 'orders.rejected' };
const receipt = (partition) => ({ topic: deadLetters.deadLetterTopic, partition, baseOffset: 0n });

function installDeadLetterProducer(t, send) {
  t.mock.method(KafkaClient.prototype, 'fetchMetadata', async (topics, _timeout, autoCreate) => {
    assert.deepEqual(topics, [deadLetters.deadLetterTopic]);
    assert.equal(autoCreate, false);
    return {
      topics: [{ name: topics[0], errorCode: 0, partitions: [{ partitionIndex: 0 }, { partitionIndex: 1 }] }],
    };
  });
  return t.mock.method(KafkaClient.prototype, 'send', send);
}

test('dead-letters only invalid records, preserving exact bytes and source positions', async (t) => {
  const fileIO = memoryFileIO();
  const controller = new AbortController();
  const offset = 9007199254740993n;
  const invalid = () => ({
    offset,
    timestamp: -1n,
    key: new Uint8Array([1, 2, 3]).subarray(1),
    value: Buffer.from([0xff, 0]),
    headers: [
      { key: 'x', value: null },
      { key: 'x', value: Buffer.alloc(0) },
      { key: 'y', value: Buffer.from([255]) },
    ],
  });
  const kafka = installPartitionedKafka(t, {
    logs: new Map([
      [0, [{ id: 5 }, () => ({ value: null }), { id: 'bad' }]],
      [3, [{ id: 6 }, invalid]],
    ]),
    assignment: [0, 3],
    controller,
  });
  const send = installDeadLetterProducer(t, async ({ topic, messages, acks }) => {
    assert.equal(topic, deadLetters.deadLetterTopic);
    assert.equal(acks, -1);
    assert.equal(kafka.commits.length, 0);
    assert.equal((await writer(fileIO).load()).sourceOffsets.size, 0);
    assert.deepEqual(
      messages.map((message) => message.partition),
      [0, 1],
    );
    const expectedKey = ['cluster', 'orders-table', 'orders', 3, String(offset)];
    assert.deepEqual(JSON.parse(messages[1].key), expectedKey);
    const envelope = JSON.parse(messages[1].value);
    assert.equal(envelope.error.code, 'KAFKA_RECORD_INVALID');
    assert.ok(envelope.error.message.length);
    assert.deepEqual(envelope, {
      version: 1,
      clusterId: 'cluster',
      groupId: 'orders-table',
      topic: 'orders',
      partition: 3,
      offset: String(offset),
      timestamp: '-1',
      leaderEpoch: 0,
      keyBase64: 'AgM=',
      valueBase64: '/wA=',
      headers: [
        { key: 'x', valueBase64: null },
        { key: 'x', valueBase64: '' },
        { key: 'y', valueBase64: '/w==' },
      ],
      error: envelope.error,
    });
    return [receipt(1), receipt(0)];
  });
  const events = [];
  const worker = new TableflowMaterializer(config(fileIO, { table: deadLetters }), {
    onEvent: (event) => events.push(event),
  });
  await worker.run({ signal: controller.signal });
  assert.equal(send.mock.callCount(), 1);
  assert.deepEqual(
    kafka.committed,
    new Map([
      [0, 3n],
      [3, offset + 1n],
    ]),
  );
  assert.deepEqual(await tableCoordinates(fileIO), ['0:0', '3:0']);
  assert.equal(worker.status.recordsSkipped, 2n);
  assert.equal(worker.status.tombstonesSkipped, 1n);
  assert.equal(worker.status.toJSON().lastSkippedRecord.deadLetterTopic, deadLetters.deadLetterTopic);
  assert.equal(
    events.filter(
      (event) => event.type === 'skipped' && event.deadLetterTopic === deadLetters.deadLetterTopic,
    ).length,
    2,
  );
});

test('does not advance either checkpoint on incomplete or invalid dead-letter delivery', async (t) => {
  for (const [name, receipts] of [
    ['missing', [receipt(0)]],
    ['duplicate', [receipt(0), receipt(0)]],
    ['other topic', [receipt(0), { ...receipt(1), topic: 'orders' }]],
    ['other partition', [receipt(0), receipt(2)]],
    ['unknown offset', [receipt(0), { ...receipt(1), baseOffset: null }]],
    ['negative offset', [receipt(0), { ...receipt(1), baseOffset: -1n }]],
    ['permission denied', undefined],
  ]) {
    await t.test(name, async (t) => {
      const fileIO = memoryFileIO();
      const controller = new AbortController();
      const kafka = installPartitionedKafka(t, {
        logs: new Map([
          [0, [{ id: 1 }, {}]],
          [1, [{}]],
        ]),
        assignment: [0, 1],
        controller,
      });
      installDeadLetterProducer(t, async () => {
        if (!receipts) throw new KafkaBrokerError(29, 'denied');
        return receipts;
      });
      const worker = new TableflowMaterializer(config(fileIO, { table: deadLetters }));
      await assert.rejects(worker.run({ signal: controller.signal }), {
        code: 'MATERIALIZATION_FAILED',
        message: /orders.rejected/u,
      });
      assert.equal(kafka.commits.length, 0);
      assert.equal(worker.status.recordsSkipped, 0n);
      assert.equal(worker.status.recordsWritten, 0n);
      assert.equal((await writer(fileIO).load()).sourceOffsets.size, 0);
      assert.deepEqual(await tableCoordinates(fileIO), []);
    });
  }
});

test('retries transient dead-letter failures with the same key before the first table exists', async (t) => {
  const fileIO = memoryFileIO();
  const controller = new AbortController();
  let commitAttempts = 0;
  const kafka = installPartitionedKafka(t, {
    logs: new Map([[0, [() => ({ key: null, value: null })]]]),
    assignment: [0],
    controller,
    beforeCommit() {
      if (++commitAttempts === 1) throw new KafkaBrokerError(7, 'timeout');
    },
  });
  const sent = [];
  installDeadLetterProducer(t, async ({ messages }) => {
    sent.push(messages);
    if (sent.length === 1) throw new KafkaBrokerError(7, 'timeout');
    return [receipt(0)];
  });
  const worker = new TableflowMaterializer(
    config(fileIO, {
      table: { ...deadLetters, writeMode: 'UPSERT', batch: { maxWaitMs: 0 } },
    }),
  );
  await worker.run({ signal: controller.signal });
  assert.equal(sent.length, 2);
  assert.deepEqual(sent[0], sent[1]);
  assert.equal(JSON.parse(sent[0][0].value).valueBase64, null);
  assert.equal(worker.status.recordsSkipped, 1n);
  assert.equal(fileIO.files.size, 0);
  assert.equal(commitAttempts, 2);
  assert.equal(kafka.committed.get(0), 1n);
});

test('abandons a dead-letter batch if ownership changes during delivery', async (t) => {
  const controller = new AbortController();
  const fileIO = memoryFileIO();
  const kafka = installPartitionedKafka(t, {
    logs: new Map([[0, [{}]]]),
    assignment: [0],
    controller,
  });
  const send = installDeadLetterProducer(t, async () => {
    await kafka.reassign([], { immediately: true });
    return [receipt(0)];
  });
  const worker = new TableflowMaterializer(config(fileIO, { table: deadLetters }));
  await worker.run({ signal: controller.signal });
  assert.equal(send.mock.callCount(), 1);
  assert.equal(worker.status.recordsSkipped, 0n);
  assert.equal(kafka.commits.length, 0);
});

test('replays a partially delivered batch before committing an empty Iceberg checkpoint', async (t) => {
  const warehouse = icebergWarehouse(t);
  warehouse.recreate();
  await warehouse.commit([row(0, 0, 10)], { 0: 1 });
  const invalid = () => ({ value: Buffer.alloc(220_000, 0xff) });
  const logs = new Map([[0, [{ id: 10 }, invalid, invalid]]]);
  const options = icebergConfig();
  Object.assign(options.table, deadLetters);
  const originalKeys = [];
  const controller = new AbortController();
  const kafka = installPartitionedKafka(t, { logs, assignment: [0], controller });
  let failing = true;
  const producer = installDeadLetterProducer(t, async ({ messages }) => {
    assert.deepEqual(warehouse.checkpoint(), { 0: '1' });
    assert.equal(messages.length, 1);
    if (failing) {
      originalKeys.push(messages[0].key);
      if (originalKeys.length === 2) throw new Error('publisher unavailable');
    } else {
      assert.equal(messages[0].key, originalKeys.shift());
    }
    return [receipt(0)];
  });
  const first = new TableflowMaterializer(options);
  await assert.rejects(first.run({ signal: controller.signal }), { code: 'MATERIALIZATION_FAILED' });
  assert.equal(kafka.commits.length, 0);
  assert.equal(first.status.recordsSkipped, 0n);
  assert.deepEqual(warehouse.checkpoint(), { 0: '1' });
  assert.equal(originalKeys.length, 2);

  failing = false;
  // Drop the old consumer's in-memory poll position on restart.
  await kafka.reassign([], { immediately: true });
  await kafka.reassign([0]);
  const restarted = new TableflowMaterializer(options);
  await restarted.run({ signal: controller.signal });
  assert.equal(producer.mock.callCount(), 4);
  assert.equal(originalKeys.length, 0);
  assert.equal(restarted.status.recordsSkipped, 2n);
  assert.deepEqual(warehouse.coordinates(), ['0:0']);
  assert.deepEqual(warehouse.checkpoint(), { 0: '3' });
  assert.equal(kafka.committed.get(0), 3n);
});

test('stopping while waiting for Kafka leaves the batch uncommitted', async (t) => {
  const fileIO = memoryFileIO();
  const controller = new AbortController();
  const kafka = installPartitionedKafka(t, {
    logs: new Map([[0, [{}]]]),
    assignment: [0],
    controller,
  });
  const send = installDeadLetterProducer(t, async () => {
    queueMicrotask(() => controller.abort());
    return new Promise(() => {});
  });
  const worker = new TableflowMaterializer(config(fileIO, { table: deadLetters }));
  await worker.run({ signal: controller.signal });
  assert.equal(send.mock.callCount(), 1);
  assert.equal(worker.status.state, 'stopped');
  assert.equal(worker.status.recordsSkipped, 0n);
  assert.equal(kafka.commits.length, 0);
});

const cdcTable = { writeMode: 'UPSERT', valueEnvelope: 'DEBEZIUM', batch: { maxWaitMs: 0 } };
const jsonChange = (key, id) => () => ({
  key: Buffer.from(`{"id":${key}}`),
  value: Buffer.from(`{"op":"u","after":{"id":${id}}}`),
});
const jsonSources = {
  key: { type: 'JSON', schema: jsonSchema },
  value: { type: 'JSON', schema: jsonSchema },
};

for (const mode of ['APPEND', 'UPSERT', 'DEBEZIUM']) {
  test(mode + ' keeps a decoded key when the JSON value omits its optional column', async (t) => {
    const fileIO = memoryFileIO();
    const controller = new AbortController();
    const key = Buffer.from('{"id":9007199254740993}');
    const record = (value) => () => ({
      key,
      value: Buffer.from(JSON.stringify(mode === 'DEBEZIUM' ? { op: 'u', after: value } : value)),
    });
    const logs = new Map([
      [0, [record({ note: 'first' })]],
      [1, [record({ note: 'second' })]],
      [2, [record({ note: 'explicit', id: null })]],
    ]);
    const kafka = installPartitionedKafka(t, { logs, assignment: [0, 1, 2], controller });
    const sourceSchemas = {
      key: jsonSources.key,
      value: {
        type: 'JSON',
        schema: {
          type: 'object',
          properties: { id: { type: ['null', 'integer'] }, note: { type: 'string' } },
          required: ['note'],
        },
      },
    };
    const table =
      mode === 'DEBEZIUM'
        ? { ...cdcTable, recordFailureStrategy: 'SKIP' }
        : { writeMode: mode, batch: { maxWaitMs: 0 } };
    const worker = new TableflowMaterializer(config(fileIO, { table, sourceSchemas }));
    await worker.run({ signal: controller.signal });
    const snapshot = await writer(fileIO).load();
    assert.equal(worker.status.recordsSkipped, mode === 'DEBEZIUM' ? 1n : 0n);
    const rows = [];
    for (const file of snapshot.activeFiles) {
      rows.push(...(await decodeParquet(await fileIO.read(`${location}/${file.path}`), snapshot.schema)));
    }
    assert.deepEqual(rows.map((row) => [row.cflt_metadata_partition, row.id, row.note]).sort(), [
      [0, 9007199254740993n, 'first'],
      [1, 9007199254740993n, 'second'],
      ...(mode === 'DEBEZIUM' ? [] : [[2, null, 'explicit']]),
    ]);
    for (const partition of logs.keys()) {
      assert.equal(kafka.committed.get(partition), 1n);
      assert.equal(snapshot.sourceOffsets.get(`orders\u0000${partition}`).nextOffset, 1n);
    }
  });
}

test('Debezium matches binary keys across Protobuf and JSON byte views before replacing or deleting rows', async (t) => {
  const fileIO = memoryFileIO();
  const controller = new AbortController();
  const key = {
    ...keySchema(),
    schemaType: 'PROTOBUF',
    schema: 'syntax = "proto3"; message Key { bytes id = 1; }',
  };
  const sourceSchemas = {
    value: {
      type: 'JSON',
      schema: {
        type: 'object',
        properties: { id: { type: 'string', 'connect.type': 'bytes' } },
        required: ['id'],
      },
    },
  };
  // A sliced Kafka payload with the first Confluent message and a two-byte field.
  const raw = Uint8Array.from([255, 0, 0, 0, 0, 9, 0, 10, 2, 6, 7, 255]).subarray(1, -1);
  const event =
    (body, bytes = raw) =>
    () => ({ key: bytes, value: Buffer.from(JSON.stringify(body)) });
  const create = { op: 'c', after: { id: 'Bgc=' } };
  const logs = new Map([
    [0, [event(create), event({ op: 'd', before: { id: 'Bgg=' } })]],
    [1, [event(create, Buffer.from(raw)), event({ op: 'd', before: { id: 'Bgc=' } })]],
  ]);
  const kafka = installPartitionedKafka(t, { logs, assignment: [0, 1], controller });
  const worker = new TableflowMaterializer(
    config(fileIO, {
      table: { ...cdcTable, recordFailureStrategy: 'SKIP' },
      sourceSchemas,
      schemaRegistry: registry(1, key),
    }),
  );
  await worker.run({ signal: controller.signal });
  assert.equal(worker.status.recordsSkipped, 1n);
  assert.equal(worker.status.tombstonesDeleted, 1n);
  const snapshot = await writer(fileIO).load();
  assert.equal(snapshot.activeFiles.length, 1);
  const rows = await decodeParquet(
    await fileIO.read(`${location}/${snapshot.activeFiles[0].path}`),
    snapshot.schema,
  );
  assert.equal(rows.length, 1);
  assert.equal(rows[0].cflt_metadata_partition, 0);
  assert.deepEqual([...rows[0].id], [6, 7]);
  for (const partition of logs.keys()) {
    assert.equal(kafka.committed.get(partition), 2n);
    assert.equal(snapshot.sourceOffsets.get(`orders\u0000${partition}`).nextOffset, 2n);
  }
});

for (const tombstone of [false, true]) {
  test('empty JSON keys follow the key schema on ' + (tombstone ? 'tombstones' : 'upserts'), async (t) => {
    const fileIO = memoryFileIO();
    const controller = new AbortController();
    const records = [9, 10].map((id) => () => ({
      key: Buffer.alloc(0),
      value: tombstone ? null : jsonChange(id, id)().value,
    }));
    const kafka = installPartitionedKafka(t, { logs: new Map([[0, records]]), assignment: [0], controller });
    const worker = new TableflowMaterializer(config(fileIO, { table: cdcTable, sourceSchemas: jsonSources }));
    await assert.rejects(worker.run({ signal: controller.signal }), {
      code: 'KAFKA_RECORD_INVALID',
      message: /partition 0 offset 0: .*JSON/u,
    });
    assert.equal(fileIO.files.size, 0);
    assert.equal(kafka.commits.length, 0);
  });
}

test('APPEND keeps nullable key columns across nulls, batches and restarts', async (t) => {
  const schema = { type: 'object', properties: { region: { type: 'string' } }, required: ['region'] };
  for (const type of ['inline', 'JSON', 'AVRO', 'PROTOBUF']) {
    await t.test(type, async (t) => {
      const fileIO = memoryFileIO();
      const options = config(fileIO);
      let key = Buffer.from('{"region":"west"}');
      if (type === 'inline') {
        options.sourceSchemas.key = { type: 'JSON', schema };
      } else {
        const subject = 'order-locations';
        const schemas = {
          JSON: JSON.stringify(schema),
          AVRO: JSON.stringify({
            name: 'Location',
            type: 'record',
            fields: [{ name: 'region', type: 'string' }],
          }),
          PROTOBUF: 'syntax = "proto3"; message Location { string region = 1; }',
        };
        const payload =
          type === 'JSON'
            ? key
            : Buffer.concat([Buffer.from(type === 'AVRO' ? [8] : [0, 10, 4]), Buffer.from('west')]);
        key = Buffer.concat([Buffer.from([0, 0, 0, 0, 7]), payload]);
        options.schemaSubjects = { key: subject };
        options.schemaRegistry = {
          baseUrl: 'http://registry.test',
          async fetch(input) {
            const path = new URL(input.url ?? input).pathname;
            if (path === '/schemas/ids/7/versions') return Response.json([{ subject, version: 1 }]);
            assert.ok(['/schemas/ids/7', '/subjects/order-locations/versions/latest'].includes(path), path);
            return Response.json({ id: 7, subject, version: 1, schemaType: type, schema: schemas[type] });
          },
        };
      }
      const event = (id, bytes) => () => ({ key: bytes, value: Buffer.from(JSON.stringify({ id })) });
      const entries = type === 'inline' ? [event(0, null)] : [event(0, key)];
      const run = async () => {
        const controller = new AbortController();
        const kafka = installPartitionedKafka(t, {
          logs: new Map([[0, entries]]),
          assignment: [0],
          controller,
        });
        await new TableflowMaterializer(options).run({ signal: controller.signal });
        assert.equal(kafka.committed.get(0), BigInt(entries.length));
        t.mock.restoreAll();
      };
      await run();
      const initial = await writer(fileIO).load();
      assert.equal(initial.schema.fields.find((field) => field.name === 'region').required, false);
      entries.push(event(1, null), event(2, key), event(3, null));
      await run();
      const snapshot = await writer(fileIO).load();
      const rows = [];
      for (const file of snapshot.activeFiles) {
        rows.push(...(await decodeParquet(await fileIO.read(location + '/' + file.path), snapshot.schema)));
      }
      assert.deepEqual(
        rows.map(({ id, region, cflt_key }) => [id, region, cflt_key]),
        [
          [0n, type === 'inline' ? null : 'west', type === 'inline' ? null : key.toString('base64')],
          [1n, null, null],
          [2n, 'west', key.toString('base64')],
          [3n, null, null],
        ],
      );
      assert.deepEqual(snapshot.sourceOffsets, offsets({ 0: 4 }));
    });
  }
});

test('a null key cannot drop an existing column or guess a Protobuf message on restart', async (t) => {
  const fileIO = memoryFileIO();
  const schema = { type: 'object', properties: { region: { type: 'string' } } };
  const options = config(fileIO);
  options.sourceSchemas.key = { type: 'JSON', schema };
  const controller = new AbortController();
  const entries = [() => ({ key: Buffer.from('{"region":"west"}'), value: Buffer.from('{"id":0}') })];
  const logs = new Map([[0, entries]]);
  installPartitionedKafka(t, { logs, assignment: [0], controller });
  await new TableflowMaterializer(options).run({ signal: controller.signal });
  t.mock.restoreAll();
  entries.push({ id: 1 });
  for (const candidate of [
    undefined,
    {
      schemaType: 'JSON',
      schema: JSON.stringify({ type: 'object', properties: { region: { type: 'integer' } } }),
    },
    {
      schemaType: 'JSON',
      schema: JSON.stringify({ type: 'object', properties: { country: { type: 'string' } } }),
    },
    {
      schemaType: 'PROTOBUF',
      schema: 'syntax = "proto3"; message A { string region = 1; } message B { int32 region = 1; }',
    },
  ]) {
    const stop = new AbortController();
    const kafka = installPartitionedKafka(t, { logs, assignment: [0], controller: stop });
    const registry = {
      baseUrl: 'http://registry.test',
      async fetch(input) {
        assert.equal(new URL(input.url ?? input).pathname, '/subjects/orders-key/versions/latest');
        return candidate
          ? Response.json({ ...candidate, subject: 'orders-key', id: 7, version: 1 })
          : Response.json({ error_code: 40401, message: 'Subject missing' }, { status: 404 });
      },
    };
    const worker = new TableflowMaterializer(config(fileIO, { schemaRegistry: registry }));
    await assert.rejects(worker.run({ signal: stop.signal }), { code: 'SCHEMA_EVOLUTION_REQUIRED' });
    assert.deepEqual(kafka.commits, []);
    assert.deepEqual((await writer(fileIO).load()).sourceOffsets, offsets({ 0: 1 }));
    t.mock.restoreAll();
  }
});

test('nullable APPEND keys preserve shared value columns and UPSERT still requires a key', async (t) => {
  const warehouse = icebergWarehouse(t);
  const table = warehouse.recreate();
  const options = icebergConfig();
  options.sourceSchemas.key = {
    type: 'JSON',
    schema: {
      ...jsonSchema,
      properties: { ...jsonSchema.properties, region: { type: 'string' } },
    },
  };
  const logs = new Map([
    [
      0,
      [() => ({ key: Buffer.from('{"id":0,"region":"west"}'), value: Buffer.from('{"id":0}') }), { id: 1 }],
    ],
  ]);
  const controller = new AbortController();
  installPartitionedKafka(t, { logs, assignment: [0], controller, maxPollRecords: 1 });
  await new TableflowMaterializer(options).run({ signal: controller.signal });
  assert.deepEqual(
    table.rows.map(({ id, region }) => [id, region]),
    [
      [0n, 'west'],
      [1n, null],
    ],
  );
  assert.deepEqual(warehouse.checkpoint(), { 0: '2' });

  const upsert = config(memoryFileIO(), {
    table: { writeMode: 'UPSERT', batch: { maxRecords: 1, maxWaitMs: 0 } },
    sourceSchemas: options.sourceSchemas,
  });
  const stop = new AbortController();
  const kafka = installPartitionedKafka(t, {
    logs: new Map([[0, log(1)]]),
    assignment: [0],
    controller: stop,
  });
  await assert.rejects(new TableflowMaterializer(upsert).run({ signal: stop.signal }), {
    code: 'KAFKA_RECORD_INVALID',
    message: /require a Kafka key/u,
  });
  assert.deepEqual(kafka.commits, []);
});

test('opaque empty key bytes identify a single upsert row', async (t) => {
  const fileIO = memoryFileIO();
  const controller = new AbortController();
  const records = [9, 10].map((id) => () => ({ key: Buffer.alloc(0), value: jsonChange(id, id)().value }));
  const kafka = installPartitionedKafka(t, { logs: new Map([[0, records]]), assignment: [0], controller });
  const worker = new TableflowMaterializer(config(fileIO, { table: cdcTable }));
  await worker.run({ signal: controller.signal });
  assert.equal(kafka.committed.get(0), 2n);
  assert.deepEqual(await tableCoordinates(fileIO), ['0:1']);
});

test('a Debezium key conflict fails before table creation or offset acknowledgement', async (t) => {
  const fileIO = memoryFileIO();
  const controller = new AbortController();
  const kafka = installPartitionedKafka(t, {
    logs: new Map([[0, [jsonChange(9007199254740992n, 9007199254740993n)]]]),
    assignment: [0],
    controller,
  });
  const worker = new TableflowMaterializer(config(fileIO, { table: cdcTable, sourceSchemas: jsonSources }));
  await assert.rejects(worker.run({ signal: controller.signal }), {
    code: 'KAFKA_RECORD_INVALID',
    message: /partition 0 offset 0: .*key.*'id'.*after/u,
  });
  assert.equal(fileIO.files.size, 0);
  assert.equal(kafka.commits.length, 0);
});

const jsonDelete = (key, before) => () => ({
  key: Buffer.from(`{"id":${key}}`),
  value: Buffer.from(`{"payload":{"op":"d","before":${before},"after":null}}`),
});

for (const avro of [false, true]) {
  test(`Debezium ${avro ? 'Avro' : 'JSON'} rejects a contradictory delete and resumes at that offset`, async (t) => {
    const fileIO = memoryFileIO();
    const settings = config(fileIO, { table: cdcTable, sourceSchemas: jsonSources });
    const rows = [jsonChange(7, 7)];
    let remove = (id) => jsonDelete(7, `{"id":${id}}`);
    if (avro) {
      const key = keySchema();
      key.schema = JSON.stringify({ type: 'record', name: 'Key', fields: [{ name: 'id', type: 'long' }] });
      delete settings.sourceSchemas;
      settings.schemaRegistry = registry(1, key);
      const bytes = Buffer.from([0, 0, 0, 0, 9, 14]);
      rows[0] = () => ({ key: bytes, value: change('', 'c', 7)().value });
      remove = (id) => () => ({
        key: bytes,
        // Confluent schema 1, before record, null after, operation d.
        value: Buffer.from([0, 0, 0, 0, 1, 2, 2 * id, 0, 2, 100]),
      });
    }
    const logs = new Map([[0, rows]]);
    const committed = new Map();
    for (const id of [8, 7]) {
      t.mock.restoreAll();
      rows[1] = remove(id);
      const controller = new AbortController();
      installPartitionedKafka(t, { logs, assignment: [0], controller, committed, maxPollRecords: 1 });
      const run = new TableflowMaterializer(settings).run({ signal: controller.signal });
      if (id === 8)
        await assert.rejects(run, {
          code: 'KAFKA_RECORD_INVALID',
          message: /partition 0 offset 1: .*key.*'id'.*before/u,
        });
      else await run;
      const snapshot = await writer(fileIO).load();
      assert.equal(committed.get(0), id === 8 ? 1n : 2n);
      assert.equal(snapshot.sourceOffsets.get('orders\u00000').nextOffset, committed.get(0));
      assert.equal(snapshot.activeFiles.length, id === 8 ? 1 : 0);
    }
  });
}

test('Debezium accepts key-only deletes with a partial or absent before image', async (t) => {
  const fileIO = memoryFileIO();
  const controller = new AbortController();
  const logs = new Map([
    [0, [jsonChange(1, 1), jsonChange(2, 2), jsonDelete(1, '{}'), jsonDelete(2, 'null')]],
  ]);
  const kafka = installPartitionedKafka(t, { logs, assignment: [0], controller, maxPollRecords: 2 });
  const worker = new TableflowMaterializer(config(fileIO, { table: cdcTable, sourceSchemas: jsonSources }));
  await worker.run({ signal: controller.signal });
  assert.equal(kafka.committed.get(0), 4n);
  assert.equal((await writer(fileIO).load()).activeFiles.length, 0);
});

for (const strategy of ['SKIP', 'DEAD_LETTER']) {
  for (const image of ['before', 'after'])
    test(`Debezium ${strategy} retains the last valid change for a conflicting ${image} image`, async (t) => {
      const fileIO = memoryFileIO();
      const controller = new AbortController();
      const key = 9007199254740992n;
      const conflict = image === 'after' ? jsonChange(key, key + 1n) : jsonDelete(key, `{"id":${key + 1n}}`);
      const kafka = installPartitionedKafka(t, {
        logs: new Map([[0, [jsonChange(key, key), conflict]]]),
        assignment: [0],
        controller,
      });
      const policy = strategy === 'SKIP' ? { recordFailureStrategy: strategy } : deadLetters;
      const rejected = [];
      if (strategy === 'DEAD_LETTER') {
        installDeadLetterProducer(t, async ({ messages }) => {
          rejected.push(...messages.map((m) => JSON.parse(m.value)));
          return [receipt(0)];
        });
      }
      const worker = new TableflowMaterializer(
        config(fileIO, { table: { ...cdcTable, ...policy }, sourceSchemas: jsonSources }),
      );
      await worker.run({ signal: controller.signal });
      const snapshot = await writer(fileIO).load();
      assert.equal(snapshot.sourceOffsets.get('orders\u00000').nextOffset, 2n);
      assert.equal(kafka.committed.get(0), 2n);
      assert.equal(worker.status.recordsSkipped, 1n);
      assert.equal(worker.status.recordsWritten, 1n);
      assert.equal(snapshot.activeFiles.length, 1);
      const rows = await decodeParquet(
        await fileIO.read(`${location}/${snapshot.activeFiles[0].path}`),
        snapshot.schema,
      );
      assert.deepEqual(
        rows.map((r) => [r.id, r.cflt_metadata_offset]),
        [[key, 0n]],
      );
      if (strategy === 'DEAD_LETTER') {
        assert.equal(rejected.length, 1);
        assert.equal(rejected[0].valueBase64, conflict().value.toString('base64'));
        assert.equal(rejected[0].offset, '1');
        assert.equal(rejected[0].error.code, 'KAFKA_RECORD_INVALID');
      }
    });
}

test('registered Debezium Avro checks shared fields before evolving the table', async (t) => {
  const fileIO = memoryFileIO();
  const key = keySchema();
  key.schema = JSON.stringify({ type: 'record', name: 'Key', fields: [{ name: 'id', type: 'long' }] });
  const message = (id, version) => () => ({
    key: Buffer.from([0, 0, 0, 0, 9, 2]), // Avro long 1
    value: change('', 'u', id, version)().value,
  });
  const logs = new Map([[0, [message(1, 1)]]]);
  for (const version of [1, 2]) {
    t.mock.restoreAll();
    const controller = new AbortController();
    const kafka = installPartitionedKafka(t, { logs, assignment: [0], controller });
    const settings = config(fileIO, { table: cdcTable, schemaRegistry: registry(version, key) });
    delete settings.sourceSchemas;
    const worker = new TableflowMaterializer(settings);
    const run = worker.run({ signal: controller.signal });
    if (version === 1) {
      await run;
      assert.equal(worker.status.recordsWritten, 1n);
      logs.get(0).push(message(2, 2));
    } else {
      await assert.rejects(run, { code: 'KAFKA_RECORD_INVALID', message: /key.*'id'.*after/u });
      assert.equal(kafka.commits.length, 0);
      const snapshot = await writer(fileIO).load();
      assert.equal(
        snapshot.schema.fields.some((field) => field.name === 'note'),
        false,
      );
      assert.equal(snapshot.sourceOffsets.get('orders\u00000').nextOffset, 1n);
    }
  }
});

for (const format of ['DELTA', 'ICEBERG']) {
  for (const avro of [true, false])
    test(
      format +
        (avro ? ' registered Avro' : ' inline JSON') +
        ' applies Debezium images, resumes after lost acknowledgement and handles deletes with or without tombstones',
      async (t) => {
        const fileIO = memoryFileIO();
        const settings = format === 'DELTA' ? config(fileIO) : icebergConfig();
        Object.assign(settings.table, {
          writeMode: 'UPSERT',
          valueEnvelope: 'DEBEZIUM',
          batch: { maxWaitMs: 0 },
        });
        const key = (id, value) => () => ({
          key: Buffer.from(id),
          value: value === null ? null : Buffer.from(value),
        });
        const logs = new Map([
          [
            0,
            [
              key('a', '{"op":"r","after":{"id":1}}'),
              key('a', '{"op":"u","before":{"id":1},"after":{"id":2}}'),
            ],
          ],
          [
            1,
            [
              key('b', '{"schema":{},"payload":{"op":"c","after":{"id":3}}}'),
              key('c', '{"op":"c","after":{"id":4}}'),
            ],
          ],
        ]);
        if (avro) {
          delete settings.sourceSchemas;
          settings.schemaRegistry = registry(1);
          settings.wireFormat = { key: 'CONFLUENT', value: 'CONFLUENT' };
          logs.set(0, [change('a', 'r', 1)]);
          logs.set(1, [change('b', 'c', 3)]);
        }
        const { LocalTable } = await import('iceberg-typescript/table');
        const { mkdtemp, rm } = await import('node:fs/promises');
        const { tmpdir } = await import('node:os');
        const { join } = await import('node:path');
        const root = await mkdtemp(join(tmpdir(), 'tableflow-cdc-'));
        t.after(() => rm(root, { recursive: true, force: true }));
        let created = false;
        const catalog = {
          namespaceExists: async () => true,
          tableExists: async () => created,
          createTable: async (_, schema) => {
            const local = await LocalTable.create(root, schema);
            created = true;
            return local;
          },
          loadTable: async () => LocalTable.open(root),
          async transaction(_, work) {
            const tx = {
              table: await this.loadTable(),
              async mergeInto(...args) {
                this.table = await this.table.mergeInto(...args);
              },
              async append(...args) {
                this.table = await this.table.append(...args);
              },
            };
            return work(tx);
          },
        };
        const read = async () => {
          if (format === 'ICEBERG') return Array.fromAsync((await catalog.loadTable()).scan());
          const snapshot = await writer(fileIO).load();
          const rows = [];
          for (const file of snapshot.activeFiles)
            rows.push(
              ...(await decodeParquet(await fileIO.read(`${location}/${file.path}`), snapshot.schema)),
            );
          return rows;
        };
        const run = async (fail = false) => {
          t.mock.restoreAll();
          if (format === 'ICEBERG') mockCatalogConnect(t, RestCatalog, async () => catalog);
          const controller = new AbortController();
          const kafka = installPartitionedKafka(t, {
            logs,
            assignment: [0, 1],
            controller,
            beforeCommit: () => {
              if (fail) throw new Error('lost acknowledgement');
            },
          });
          const materializer = new TableflowMaterializer(settings);
          const done = materializer.run({ signal: controller.signal });
          if (fail) await assert.rejects(done, /lost acknowledgement/u);
          else await done;
          return { kafka, status: materializer.status };
        };
        if (avro) {
          await run();
          const initial = await read();
          assert.deepEqual(initial.map((row) => row.order_key).sort(), ['a', 'b']);
          assert.ok(initial.every((row) => !Object.hasOwn(row, 'note')));
          settings.schemaRegistry = registry(2);
          logs.get(0).push(change('a', 'u', 2, 2, 'paid'));
          logs.get(1).push(change('c', 'c', 4));
        }
        await run(true);
        const first = await read();
        assert.deepEqual(first.map((r) => r.id).sort(), [2n, 3n, 4n]);
        assert.equal(first.find((r) => r.id === 2n).cflt_metadata_offset, 1n);
        assert.ok(first.every((r) => !Object.hasOwn(r, 'op') && !Object.hasOwn(r, 'after')));
        if (avro) {
          assert.equal(first.find((row) => row.id === 2n).note, 'paid');
          assert.equal(first.find((row) => row.id === 3n).note, null);
        }
        const replay = await run();
        assert.equal(replay.status.recordsWritten, 0n);
        assert.deepEqual(replay.kafka.seeks, [
          { partition: 0, offset: 2n },
          { partition: 1, offset: 2n },
        ]);
        if (avro) {
          logs.get(0).push(change('a', 'd', null, 2));
          logs.get(1).push(change('b', 'd', null), change('b', null), change('c', 'u', 5, 2));
        } else {
          logs.get(0).push(key('a', '{"op":"d","before":{"id":2},"after":null}'));
          logs
            .get(1)
            .push(
              key('b', '{"op":"d","after":null}'),
              key('b', null),
              key('c', '{"op":"u","after":{"id":9007199254740993}}'),
            );
        }
        const delta = await run();
        assert.equal(delta.status.tombstonesDeleted, 2n);
        assert.deepEqual(
          (await read()).map((r) => r.id),
          [avro ? 5n : 9007199254740993n],
        );
        assert.deepEqual((await run()).kafka.seeks, [
          { partition: 0, offset: 3n },
          { partition: 1, offset: 5n },
        ]);
      },
    );
}

test('Debezium compares optional JSON fields only when supplied on both sides', async (t) => {
  const fileIO = memoryFileIO();
  const controller = new AbortController();
  const fields = {
    type: 'JSON',
    schema: {
      type: 'object',
      properties: { id: { type: 'integer' }, region: { type: ['null', 'integer'] } },
      required: ['id'],
    },
  };
  const event = (key, body) => () => ({
    key: Buffer.from(JSON.stringify(key)),
    value: Buffer.from(JSON.stringify(body)),
  });
  const key = { id: 1 };
  const explicit = { id: 1, region: null };
  const image = { id: 1, region: 42 };
  const logs = new Map([
    [0, [event(key, { op: 'c', after: image })]],
    [1, [event(key, { op: 'c', after: key }), event(key, { op: 'd', before: image })]],
    [
      2,
      [
        event(explicit, { op: 'c', after: explicit }),
        event(explicit, { op: 'u', after: image }),
        event(explicit, { op: 'd', before: image }),
      ],
    ],
  ]);
  const kafka = installPartitionedKafka(t, { logs, assignment: [0, 1, 2], controller });
  const worker = new TableflowMaterializer(
    config(fileIO, {
      table: { ...cdcTable, recordFailureStrategy: 'SKIP' },
      sourceSchemas: { key: fields, value: fields },
    }),
  );
  await worker.run({ signal: controller.signal });
  const snapshot = await writer(fileIO).load();
  const rows = [];
  for (const file of snapshot.activeFiles)
    rows.push(...(await decodeParquet(await fileIO.read(`${location}/${file.path}`), snapshot.schema)));
  assert.deepEqual(rows.map((row) => [row.cflt_metadata_partition, row.id, row.region]).sort(), [
    [0, 1n, 42n],
    [2, 1n, null],
  ]);
  assert.equal(worker.status.recordsSkipped, 2n);
  for (const [partition, events] of logs) assert.equal(kafka.committed.get(partition), BigInt(events.length));
});
