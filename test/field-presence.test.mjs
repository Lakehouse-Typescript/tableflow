import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { decodeParquet } from 'iceberg-typescript/parquet';
import { localFileIO } from 'iceberg-typescript/storage';
import { TableflowMaterializer } from 'tableflow';
import { DeltaTableWriter } from '../dist/delta/delta-table.js';
import { installPartitionedKafka } from './support/partitioned-kafka.mjs';
import { keySchema, registry } from './support/debezium-avro.mjs';

const json = (properties) => ({ type: 'JSON', schema: { type: 'object', properties } });
const source = json({
  identity: {
    type: ['null', 'object'],
    properties: {
      account: {
        type: ['null', 'object'],
        properties: {
          tenant: { type: ['null', 'integer'] },
          name: { type: 'string' },
          active: { type: 'boolean' },
        },
      },
      labels: { type: 'object', additionalProperties: { type: 'string' } },
      tags: { type: 'array', items: { type: 'string' } },
    },
  },
});
const account = (fields) => ({ identity: { account: fields } });
const bytes = (value) => (Buffer.isBuffer(value) ? value : Buffer.from(JSON.stringify(value)));
const event = (key, value) => () => ({ key: bytes(key), value: bytes(value) });
const create = (key, after) => event(key, { op: 'c', after });
const remove = (key, before) => event(key, { op: 'd', before });

async function fixture(
  t,
  partitions,
  { mode = 'DEBEZIUM', key = source, value = source, schemaRegistry, strategy = 'FAIL' } = {},
) {
  const location = await mkdtemp(join(tmpdir(), 'tableflow-presence-'));
  t.after(() => rm(location, { recursive: true, force: true }));
  const table = new DeltaTableWriter({
    location,
    fileIO: { ...localFileIO, writeIfAbsent: assert.fail },
    appId: 'tableflow:orders:orders',
    sourceTopic: 'orders',
    sourceClusterId: 'cluster',
  });
  const logs = new Map(partitions.entries());
  const committed = new Map();
  const run = async () => {
    t.mock.restoreAll();
    const controller = new AbortController();
    const kafka = installPartitionedKafka(t, { logs, assignment: [...logs.keys()], committed, controller });
    const worker = new TableflowMaterializer({
      kafka: { brokers: ['localhost:9092'], topic: 'orders', groupId: 'orders' },
      delta: { location, allowLocalFileIO: true },
      sourceSchemas: { ...(key && { key }), ...(value && { value }) },
      ...(schemaRegistry && { schemaRegistry }),
      table: {
        namespace: ['orders'],
        format: 'DELTA',
        batch: { maxWaitMs: 0 },
        recordFailureStrategy: strategy,
        writeMode: mode === 'APPEND' ? 'APPEND' : 'UPSERT',
        ...(mode === 'DEBEZIUM' && { valueEnvelope: mode }),
      },
    });
    await worker.run({ signal: controller.signal });
    const snapshot = await table.load();
    for (const [partition, records] of logs) {
      assert.equal(committed.get(partition), BigInt(records.length));
      assert.equal(snapshot.sourceOffsets.get('orders\u0000' + partition).nextOffset, BigInt(records.length));
    }
    const rows = [];
    for (const file of snapshot.activeFiles) {
      rows.push(...(await decodeParquet(await localFileIO.read(join(location, file.path)), snapshot.schema)));
    }
    rows.sort((a, b) => a.cflt_metadata_partition - b.cflt_metadata_partition);
    return { rows, status: worker.status, seeks: kafka.seeks };
  };
  return { run, committed, table };
}

for (const mode of ['APPEND', 'UPSERT']) {
  test(
    mode + ' combines supplied nested fields and keeps explicit values and collections intact',
    async (t) => {
      const key = {
        identity: {
          account: { tenant: 7, active: true, name: 'old' },
          labels: { from: 'key' },
          tags: ['key'],
        },
      };
      const { run } = await fixture(
        t,
        [
          [event(key, { identity: { account: { name: '', active: false }, labels: {}, tags: [] } })],
          [event(key, account({ tenant: null }))],
          [event(key, account(null))],
          [event(key, { identity: null })],
          [event(key, {})],
          [event({}, account({ tenant: 0 }))],
        ],
        { mode },
      );
      const { rows } = await run();
      assert.equal(rows.length, 6);
      assert.deepEqual(rows[0].identity, {
        account: { tenant: 7n, active: false, name: '' },
        labels: new Map(),
        tags: [],
      });
      assert.deepEqual(rows[1].identity.account, { tenant: null, active: true, name: 'old' });
      assert.equal(rows[2].identity.account, null);
      assert.equal(rows[3].identity, null);
      assert.deepEqual(rows[4].identity, {
        account: { tenant: 7n, active: true, name: 'old' },
        labels: new Map([['from', 'key']]),
        tags: ['key'],
      });
      assert.deepEqual(rows[5].identity.account, { tenant: 0n, active: null, name: null });
    },
  );
}

test('Debezium compares only supplied struct children and keeps lists, maps and explicit nulls atomic', async (t) => {
  const key = account({ tenant: 7 });
  const rich = {
    identity: { account: { tenant: 7, active: true }, labels: { a: '1', b: '2' }, tags: ['a', 'b'] },
  };
  const insert = create(rich, rich);
  const { run } = await fixture(
    t,
    [
      [create(key, account({ name: 'west' }))],
      [create({}, account({ tenant: 5 }))],
      [insert, remove(rich, account({ tenant: 7 }))],
      [insert, remove(rich, account({ tenant: null }))],
      [insert, remove(rich, { identity: { labels: { a: '1' } } })],
      [insert, remove(rich, { identity: { tags: ['a'] } })],
      [insert, create(rich, { identity: null })],
      [insert, create(rich, account({ active: false }))],
      [create(account({}), account({ tenant: 4 })), remove(account({}), account({ tenant: 4 }))],
    ],
    { strategy: 'SKIP' },
  );
  const { rows, status } = await run();
  assert.equal(status.recordsSkipped, 5n);
  assert.equal(status.tombstonesDeleted, 2n);
  assert.deepEqual(
    rows.map((r) => r.cflt_metadata_partition),
    [0, 1, 3, 4, 5, 6, 7],
  );
  assert.deepEqual(rows[0].identity.account, { tenant: 7n, name: 'west', active: null });
  assert.equal(rows[1].identity.account.tenant, 5n);
  for (const row of rows.slice(2)) assert.equal(row.cflt_metadata_offset, 0n);
});

test('a before image can include old non-key columns beside a nested key', async (t) => {
  const key = account({ tenant: 7 });
  const { run } = await fixture(
    t,
    [
      [create(key, { id: 1 }), remove(key, account({ tenant: 7, previousLabel: 'old' }))],
      [create(key, { id: 2 }), remove(key, account({ tenant: 8, previousLabel: 'old' }))],
    ],
    { value: json({ id: { type: 'integer' } }), strategy: 'SKIP' },
  );
  const { rows, status } = await run();
  assert.equal(status.recordsSkipped, 1n);
  assert.deepEqual(
    rows.map((row) => row.id),
    [2n],
  );
});

test('a contradictory nested delete leaves both checkpoints intact for a corrected partial retry', async (t) => {
  const key = account({ tenant: 7, name: 'west' });
  const records = [create(key, account({ active: false }))];
  const { run, committed, table } = await fixture(t, [records]);
  assert.equal((await run()).rows.length, 1);
  const initial = await table.load();
  for (const [before, path] of [
    [account({ tenant: 8 }), 'identity.account.tenant'],
    [account({ name: '' }), 'identity.account.name'],
    [account(null), 'identity.account'],
    [{ identity: null }, 'identity'],
  ]) {
    records[1] = remove(key, before);
    await assert.rejects(run(), (error) => {
      assert.equal(error.code, 'KAFKA_RECORD_INVALID');
      assert.ok(error.message.includes("key field '" + path + "' differs from the before image"));
      return true;
    });
    assert.equal(committed.get(0), 1n);
    assert.deepEqual(await table.load(), initial);
  }
  records[1] = remove(key, account({ tenant: 7 }));
  const { rows, seeks } = await run();
  assert.deepEqual(seeks[0], { partition: 0, offset: 1n });
  assert.deepEqual(rows, []);
});

function valueRegistry(schemaType, schema) {
  const subject = 'orders-value';
  return {
    baseUrl: 'http://registry.test',
    async fetch(input) {
      const p = new URL(input.url ?? input).pathname;
      if (p === '/schemas/ids/1/versions') return Response.json([{ subject, version: 1 }]);
      if (p === '/subjects/orders-value/versions') return Response.json([1]);
      return Response.json({ subject, version: 1, id: 1, schemaType, schema });
    },
  };
}

for (const [kind, type, encoded] of [
  ['binary', 'bytes', [2, 42]],
  ['map', { type: 'map', values: 'long' }, [2, 2, 120, 42, 0]],
]) {
  test('an Avro ' + kind + ' before value cannot stand in for a partial struct key', async (t) => {
    const record = (name, fields) => ({ name, type: 'record', fields });
    const schema = record('Envelope', [
      { name: 'before', type: ['null', record('Before', [{ name: 'identity', type }])] },
      { name: 'after', type: ['null', record('After', [{ name: 'id', type: 'long' }])] },
      { name: 'op', type: 'string' },
    ]);
    const frame = (...data) => event(account({ tenant: 7 }), Buffer.from([0, 0, 0, 0, 1, ...data]));
    const { run } = await fixture(t, [[frame(0, 2, 14, 2, 99), frame(2, ...encoded, 0, 2, 100)]], {
      value: null,
      schemaRegistry: valueRegistry('AVRO', JSON.stringify(schema)),
      strategy: 'SKIP',
    });
    const { rows, status } = await run();
    assert.equal(status.recordsSkipped, 1n);
    assert.equal(status.tombstonesDeleted, 0n);
    assert.equal(rows[0].identity.account.tenant, 7n);
  });
}

test('Avro nullable fields carry an explicit null even when a matching key supplies a value', async (t) => {
  const schema = {
    name: 'Row',
    type: 'record',
    fields: [{ name: 'id', type: ['null', 'long'], default: null }],
  };
  const { run } = await fixture(t, [[event({ id: 5 }, Buffer.from([0, 0, 0, 0, 1, 0]))]], {
    mode: 'UPSERT',
    key: json({ id: { type: 'integer' } }),
    value: null,
    schemaRegistry: valueRegistry('AVRO', JSON.stringify(schema)),
  });
  const { rows } = await run();
  assert.equal(rows[0].id, null);
});

test('a Protobuf value inherits omitted key fields while implicit defaults and explicit zero still win', async (t) => {
  const schemaRegistry = valueRegistry(
    'PROTOBUF',
    `syntax="proto3"; message Row {
      message Account { optional int64 tenant=1; optional string label=2; }
      optional int64 id=1; Account account=2; int64 count=3;
    }`,
  );
  const key = json({
    id: { type: 'integer' },
    count: { type: 'integer' },
    account: { type: 'object', properties: { tenant: { type: 'integer' }, label: { type: 'string' } } },
  });
  const send = (...payload) =>
    event(
      { id: 5, account: { tenant: 7, label: 'old' }, count: 2 },
      Buffer.from([0, 0, 0, 0, 1, 0, ...payload]),
    );
  const { run } = await fixture(t, [[send()], [send(8, 0, 18, 2, 18, 0)], [send(18, 2, 8, 0)]], {
    mode: 'UPSERT',
    key,
    value: null,
    schemaRegistry,
  });
  const { rows } = await run();
  assert.deepEqual(
    rows.map((row) => [row.id, row.count, row.account.tenant, row.account.label]),
    [
      [5n, 0n, 7n, 'old'],
      [0n, 0n, 7n, ''],
      [5n, 0n, 0n, 'old'],
    ],
  );
});

test('an unset optional Protobuf key field accepts JSON images, and an explicit zero still guards deletes', async (t) => {
  const schema = {
    ...keySchema(),
    schemaType: 'PROTOBUF',
    schema: 'syntax="proto3"; message Key { optional int64 id=1; }',
  };
  const absent = Buffer.from([0, 0, 0, 0, 9, 0]);
  const zero = Buffer.from([0, 0, 0, 0, 9, 0, 8, 0]);
  const { run } = await fixture(
    t,
    [
      [create(absent, { id: 4 })],
      [create(absent, { id: 5 }), remove(absent, { id: 5 })],
      [create(zero, { id: 0 }), remove(zero, { id: 1 })],
    ],
    {
      key: null,
      value: json({ id: { type: 'integer' } }),
      schemaRegistry: registry(1, schema),
      strategy: 'SKIP',
    },
  );
  const { rows, status } = await run();
  assert.equal(status.recordsSkipped, 1n);
  assert.deepEqual(
    rows.map((r) => [r.cflt_metadata_partition, r.id]),
    [
      [0, 4n],
      [2, 0n],
    ],
  );
});
