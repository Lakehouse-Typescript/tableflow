import assert from 'node:assert/strict';
import test from 'node:test';
import { RestCatalog, defineSchema } from 'iceberg-typescript';
import { KafkaClient } from 'kafka-platform/client';
import { SchemaRegistryClient } from '../dist/schema-registry-client.js';
import { TableflowMaterializer } from '../dist/materializer.js';

const tableLocation = '/warehouse/orders';

function memoryFileIO() {
  const files = new Map();
  return {
    files,
    io: {
      async read(path, signal) {
        signal?.throwIfAborted();
        if (!files.has(path)) throw new Error(`ENOENT: ${path}`);
        return Uint8Array.from(files.get(path));
      },
      async write(path, value, signal) {
        signal?.throwIfAborted();
        if (files.has(path)) throw new Error(`already exists: ${path}`);
        files.set(path, Uint8Array.from(value));
      },
      async delete(path) {
        files.delete(path);
      },
      async *listFiles(directory, signal) {
        signal?.throwIfAborted();
        const found = [...files.keys()].filter((path) => path.startsWith(`${directory}/`));
        if (found.length === 0) throw new Error(`ENOENT: ${directory}`);
        for (const path of found) yield { path, lastModifiedMs: 0 };
      },
    },
  };
}

function baseConfig(fileIO, overrides = {}) {
  return {
    kafka: { brokers: ['localhost:9092'], topic: 'orders', groupId: 'tableflow-test' },
    schemaRegistry: { baseUrl: 'http://registry.test' },
    wireFormat: { value: 'RAW' },
    delta: { location: tableLocation, fileIO },
    table: { namespace: ['kafka'], format: 'DELTA', writeMode: 'APPEND' },
    ...overrides,
  };
}

function record({ offset = 0n, value = Buffer.from('{"id":1}'), key = Buffer.from('key'), ...overrides } = {}) {
  return {
    topic: 'orders', partition: 0, offset: BigInt(offset), leaderEpoch: 4,
    timestamp: 1_700_000_000n, key, value, headers: [], ...overrides,
  };
}

const jsonSchema = {
  type: 'object', properties: { id: { type: 'integer' }, name: { type: 'string' } }, required: ['id'],
};

function jsonLatest(overrides = {}) {
  return {
    schema: JSON.stringify(jsonSchema), schemaType: 'JSON', id: 1,
    subject: 'orders-value', version: 1, ...overrides,
  };
}

function installKafka(t, { batches = [], controller, pollError, commitError, abortAfterCommits = 1, onPoll } = {}) {
  const subscriptions = [];
  const polls = [];
  const commits = [];
  let closes = 0;
  let disconnects = 0;
  let pollIndex = 0;
  const consumer = {
    subscribe(topics) { subscriptions.push(topics); },
    async poll(options) {
      polls.push(options);
      if (pollError) throw pollError;
      if (onPoll) return onPoll(polls.length, options);
      return batches[pollIndex++] ?? [];
    },
    async commit(offsets) {
      commits.push(offsets);
      if (commitError) throw commitError;
      if (controller && commits.length >= abortAfterCommits) controller.abort();
    },
    async close() { closes += 1; },
  };
  t.mock.method(KafkaClient.prototype, 'consumer', () => consumer);
  t.mock.method(KafkaClient.prototype, 'disconnect', () => { disconnects += 1; });
  return {
    consumer, subscriptions, polls, commits,
    get closes() { return closes; },
    get disconnects() { return disconnects; },
  };
}

function installRegistry(t, { latest = jsonLatest(), schemas = new Map(), versions = new Map(), subjects = new Map() } = {}) {
  const latestCalls = [];
  const schemaCalls = [];
  const versionCalls = [];
  const subjectCalls = [];
  t.mock.method(SchemaRegistryClient.prototype, 'getLatestSchemaBySubject', async (subject) => {
    latestCalls.push(subject);
    return typeof latest === 'function' ? latest(subject, latestCalls.length) : latest;
  });
  t.mock.method(SchemaRegistryClient.prototype, 'getSchemaById', async (id) => {
    schemaCalls.push(id);
    if (!schemas.has(id)) throw new Error(`missing schema ${id}`);
    return schemas.get(id);
  });
  t.mock.method(SchemaRegistryClient.prototype, 'getVersionsById', async (id) => {
    versionCalls.push(id);
    return versions.get(id) ?? [];
  });
  t.mock.method(SchemaRegistryClient.prototype, 'getSchemaBySubjectVersion', async (subject, version) => {
    subjectCalls.push([subject, version]);
    const value = subjects.get(`${subject}:${version}`);
    if (!value) throw new Error(`missing subject ${subject}:${version}`);
    return value;
  });
  return { latestCalls, schemaCalls, versionCalls, subjectCalls };
}

function lineActions(files, version) {
  const path = `${tableLocation}/_delta_log/${String(version).padStart(20, '0')}.json`;
  return new TextDecoder().decode(files.get(path)).trim().split(/\r?\n/u).map((line) => JSON.parse(line));
}

test('runs the Delta JSON append loop, skips tombstones, and reports committed offsets', async (t) => {
  const storage = memoryFileIO();
  const controller = new AbortController();
  const kafka = installKafka(t, {
    controller,
    batches: [[record({ offset: 0n }), record({ offset: 1n, value: null })]],
  });
  const registry = installRegistry(t);
  const materializer = new TableflowMaterializer(baseConfig(storage.io));
  assert.equal(materializer.status.state, 'starting');
  assert.equal(materializer.status.table, tableLocation);
  await materializer.run({ signal: controller.signal });

  assert.deepEqual(kafka.subscriptions, [['orders']]);
  assert.equal(kafka.polls.length, 1);
  assert.deepEqual(kafka.commits, [[{
    topic: 'orders', partition: 0, offset: 2n, leaderEpoch: 4,
  }]]);
  assert.deepEqual(registry.latestCalls, ['orders-value']);
  assert.deepEqual(materializer.status, {
    state: 'stopped', topic: 'orders', table: tableLocation, recordsRead: 2n,
    recordsWritten: 1n, tombstonesSkipped: 1n, tombstonesDeleted: 0n,
    lastCommittedAt: materializer.status.lastCommittedAt, lastError: undefined,
  });
  assert.ok(materializer.status.lastCommittedAt);
  assert.equal(lineActions(storage.files, 1)[0].commitInfo.operation, 'APPEND');
  assert.equal(kafka.closes, 1);
  assert.equal(kafka.disconnects, 1);
  await assert.rejects(materializer.run(), { code: 'INVALID_CONFIG' });
  assert.strictEqual(materializer.close(), materializer.close());
});

test('loads Delta checkpoints on restart and skips Kafka records already written', async (t) => {
  const storage = memoryFileIO();
  const firstController = new AbortController();
  installKafka(t, { controller: firstController, batches: [[record({ offset: 0n })]] });
  installRegistry(t);
  const first = new TableflowMaterializer(baseConfig(storage.io));
  await first.run({ signal: firstController.signal });
  const logCount = [...storage.files.keys()].filter((path) => path.includes('/_delta_log/')).length;

  t.mock.restoreAll();
  const replayController = new AbortController();
  const replayKafka = installKafka(t, {
    controller: replayController,
    batches: [[record({ offset: 0n })]],
  });
  installRegistry(t);
  const replay = new TableflowMaterializer(baseConfig(storage.io));
  await replay.run({ signal: replayController.signal });

  assert.equal(replay.status.recordsWritten, 0n);
  assert.equal(replayKafka.commits[0][0].offset, 1n);
  assert.equal([...storage.files.keys()].filter((path) => path.includes('/_delta_log/')).length, logCount);
});

test('materializes nested Avro records, maps, arrays, decimals, and timestamps', async (t) => {
  const storage = memoryFileIO();
  const controller = new AbortController();
  const avro = {
    type: 'record', name: 'Order', fields: [
      { name: 'id', type: 'long' },
      { name: 'tags', type: { type: 'array', items: 'string' } },
      { name: 'props', type: { type: 'map', values: 'int' } },
      { name: 'amount', type: { type: 'bytes', logicalType: 'decimal', precision: 8, scale: 2 } },
      { name: 'created', type: { type: 'long', logicalType: 'timestamp-millis' } },
    ],
  };
  const datum = Buffer.from([2, 4, 2, 97, 2, 98, 0, 2, 2, 120, 14, 0, 4, 4, 0xd2, 0x08]);
  installKafka(t, { controller, batches: [[record({ value: datum, timestamp: -1n })]] });
  installRegistry(t, { latest: {
    schema: JSON.stringify(avro), id: 5,
    subject: 'orders-value', version: 1,
  } });
  const materializer = new TableflowMaterializer(baseConfig(storage.io));
  await materializer.run({ signal: controller.signal });
  assert.equal(materializer.status.recordsWritten, 1n);
  assert.equal(storage.files.size, 3);
  const commit = lineActions(storage.files, 1);
  assert.equal(commit[1].add.dataChange, true);
});

test('evolves a Delta table for a nullable JSON field and normalizes complex values', async (t) => {
  const storage = memoryFileIO();
  const controller = new AbortController();
  const firstSchema = {
    type: 'object', properties: {
      id: { type: 'integer' }, amount: { type: 'string', title: 'com.acme.Decimal', 'connect.parameters': { precision: 8, scale: 2 } },
      happened: { type: 'string', format: 'date-time' },
      tags: { type: 'array', items: { type: 'string', nullable: true } },
      attributes: { type: 'object', additionalProperties: { type: 'integer' } },
    }, required: ['id'],
  };
  const evolvedSchema = { ...firstSchema, properties: { ...firstSchema.properties, note: { type: 'string' } } };
  let latestNumber = 0;
  installKafka(t, {
    controller,
    batches: [[
      record({ offset: 0n, value: Buffer.from(JSON.stringify({
        id: 1, amount: '12.34', happened: '2025-01-01T00:00:00Z', tags: ['new', null], attributes: { size: 2 },
      })) }),
      record({ offset: 1n, value: Buffer.from(JSON.stringify({
        id: 2, amount: '-4.50', happened: '2025-01-02T00:00:00Z', tags: [], attributes: { size: 3 }, note: 'added',
      })) }),
    ]],
  });
  installRegistry(t, { latest: () => ({
    schema: JSON.stringify(++latestNumber === 1 ? firstSchema : evolvedSchema), schemaType: 'JSON',
    id: latestNumber, subject: 'orders-value', version: latestNumber,
  }) });
  const materializer = new TableflowMaterializer(baseConfig(storage.io));
  await materializer.run({ signal: controller.signal });
  assert.equal(materializer.status.recordsWritten, 2n);
  assert.equal(materializer.status.recordsRead, 2n);
  const log = [...storage.files.entries()].find(([path]) => path.endsWith('00000000000000000001.json'));
  assert.ok(log);
  const actions = new TextDecoder().decode(log[1]).trim().split(/\r?\n/u).map((line) => JSON.parse(line));
  assert.ok(actions.some((action) => action.metaData?.schemaString.includes('"name":"note"')));
});

test('decodes framed Protobuf schemas with references and caches registry versions', async (t) => {
  const storage = memoryFileIO();
  const controller = new AbortController();
  const rootSchema = 'syntax = "proto3"; package shop; import "common.proto"; message Order { int64 id = 1; Common common = 2; map<string, int32> counts = 3; }';
  const commonSchema = 'syntax = "proto3"; package shop; message Common { string tag = 1; }';
  const framed = Buffer.from([
    0, 0, 0, 0, 9, 0, 8, 1, 18, 3, 10, 1, 120,
    26, 5, 10, 1, 97, 16, 7,
  ]);
  const kafka = installKafka(t, { controller, batches: [[
    record({ offset: 0n, value: framed, key: Buffer.from([0, 0, 0, 0, 8, 0, 10, 1, 120]) }),
    record({ offset: 1n, value: framed, key: Buffer.from([0, 0, 0, 0, 8, 0, 10, 1, 120]) }),
  ]] });
  const registry = installRegistry(t, {
    schemas: new Map([[9, {
      schema: rootSchema, schemaType: 'PROTOBUF',
      references: [
        { name: 'common.proto', subject: 'common', version: 1 },
        { name: 'common.proto', subject: 'common', version: 1 },
      ],
    }], [8, { schema: commonSchema, schemaType: 'PROTOBUF' }]]),
    versions: new Map([
      [9, [
        { subject: 'orders-value', version: 2 },
        { subject: 'orders-value', version: 4 },
        { subject: 'orders-value', version: 3 },
      ]],
      [8, [{ subject: 'orders-key', version: 1 }]],
    ]),
    subjects: new Map([['common:1', {
      id: 8, subject: 'common', version: 1, schema: commonSchema, schemaType: 'PROTOBUF',
      references: [{ name: 'common.proto', subject: 'alias', version: 1 }],
    }], ['alias:1', {
      id: 8, subject: 'alias', version: 1, schema: commonSchema, schemaType: 'PROTOBUF',
    }]]),
  });
  const materializer = new TableflowMaterializer(baseConfig(storage.io, {
    wireFormat: { value: 'AUTO' },
  }));
  await materializer.run({ signal: controller.signal });
  assert.equal(kafka.commits.length, 1);
  assert.deepEqual(registry.schemaCalls, [9, 8]);
  assert.deepEqual(registry.versionCalls, [9, 8]);
  assert.deepEqual(registry.subjectCalls, [['common', 1], ['alias', 1]]);
  assert.equal(materializer.status.recordsWritten, 2n);
});

test('runs Delta UPSERTs, keeps the latest duplicate key, and deletes tombstones', async (t) => {
  const storage = memoryFileIO();
  const controller = new AbortController();
  const kafka = installKafka(t, {
    controller,
    abortAfterCommits: 2,
    batches: [
      [record({ offset: 0n, value: Buffer.from('{"id":1,"name":"old"}') }),
        record({ offset: 1n, value: Buffer.from('{"id":1,"name":"new"}') })],
      [record({ offset: 2n, value: null })],
    ],
  });
  installRegistry(t);
  const materializer = new TableflowMaterializer(baseConfig(storage.io, {
    table: { namespace: ['kafka'], format: 'DELTA', writeMode: 'UPSERT' },
  }));
  await materializer.run({ signal: controller.signal });
  assert.equal(kafka.commits.length, 2);
  assert.equal(materializer.status.recordsWritten, 1n);
  assert.equal(materializer.status.tombstonesDeleted, 1n);
  assert.equal(materializer.status.state, 'stopped');
});

test('rejects an UPSERT value record without a Kafka key', async (t) => {
  const kafka = installKafka(t, { batches: [[record({ key: null })]] });
  installRegistry(t);
  const materializer = new TableflowMaterializer(baseConfig(memoryFileIO().io, {
    table: { namespace: ['kafka'], format: 'DELTA', writeMode: 'UPSERT' },
  }));
  await assert.rejects(materializer.run(), {
    code: 'KAFKA_RECORD_INVALID', message: 'UPSERT records require a Kafka key',
  });
  assert.equal(kafka.disconnects, 1);
});

test('handles pre-abort, poll errors, commit errors, and invalid records with accurate status', async (t) => {
  const storage = memoryFileIO();
  const controller = new AbortController();
  controller.abort();
  const preabortedKafka = installKafka(t, { controller });
  installRegistry(t);
  const preaborted = new TableflowMaterializer(baseConfig(storage.io));
  await preaborted.run({ signal: controller.signal });
  assert.equal(preaborted.status.state, 'stopped');
  assert.equal(preabortedKafka.closes, 1);

  const pollFailure = new Error('poll failure');
  const pollKafka = installKafka(t, { pollError: pollFailure });
  const failedPoll = new TableflowMaterializer(baseConfig(memoryFileIO().io));
  await assert.rejects(failedPoll.run(), (error) => error === pollFailure);
  assert.equal(failedPoll.status.state, 'failed');
  assert.equal(failedPoll.status.lastError, 'poll failure');
  assert.equal(pollKafka.disconnects, 1);

  t.mock.restoreAll();
  const stringPollKafka = installKafka(t, { pollError: 'string poll failure' });
  const stringPollFailure = new TableflowMaterializer(baseConfig(memoryFileIO().io));
  await assert.rejects(stringPollFailure.run(), (error) => error === 'string poll failure');
  assert.equal(stringPollFailure.status.lastError, 'string poll failure');
  assert.equal(stringPollKafka.disconnects, 1);

  t.mock.restoreAll();
  const commitKafka = installKafka(t, {
    batches: [[record()]], commitError: new Error('commit failure'),
  });
  installRegistry(t);
  const commitFailure = new TableflowMaterializer(baseConfig(memoryFileIO().io));
  await assert.rejects(commitFailure.run(), /commit failure/u);
  assert.equal(commitFailure.status.state, 'failed');
  assert.equal(commitFailure.status.recordsWritten, 1n);
  assert.equal(commitKafka.closes, 1);

  const invalidKafka = installKafka(t, { batches: [[record({ key: null, value: null })]] });
  const invalidRecord = new TableflowMaterializer(baseConfig(memoryFileIO().io, {
    table: { namespace: ['kafka'], format: 'DELTA', writeMode: 'UPSERT' },
  }));
  await assert.rejects(invalidRecord.run(), { code: 'KAFKA_RECORD_INVALID' });
  assert.equal(invalidRecord.status.state, 'failed');
  assert.equal(invalidRecord.status.lastError, 'UPSERT tombstones require a Kafka key');
  assert.equal(invalidKafka.disconnects, 1);
});

test('handles empty polls, empty batches, tombstone-only inputs, and key schemas', async (t) => {
  const emptyController = new AbortController();
  const emptyKafka = installKafka(t, {
    controller: emptyController,
    onPoll: (count) => { emptyController.abort(); return count === 1 ? [] : []; },
  });
  installRegistry(t);
  const empty = new TableflowMaterializer(baseConfig(memoryFileIO().io));
  await empty.run({ signal: emptyController.signal });
  assert.equal(emptyKafka.polls.length, 1);
  assert.equal(empty.status.state, 'stopped');
  t.mock.restoreAll();

  const storage = memoryFileIO();
  const appendController = new AbortController();
  const appendKafka = installKafka(t, { controller: appendController, batches: [[record({ value: null })]] });
  installRegistry(t);
  const append = new TableflowMaterializer(baseConfig(storage.io));
  await append.run({ signal: appendController.signal });
  assert.equal(append.status.recordsWritten, 0n);
  assert.equal(append.status.tombstonesSkipped, 1n);
  assert.equal(storage.files.size, 0);
  assert.equal(appendKafka.commits[0][0].offset, 1n);
  t.mock.restoreAll();

  const upsertController = new AbortController();
  const upsertKafka = installKafka(t, {
    controller: upsertController,
    batches: [[record({ value: null })]],
  });
  const upsert = new TableflowMaterializer(baseConfig(memoryFileIO().io, {
    table: { namespace: ['kafka'], format: 'DELTA', writeMode: 'UPSERT' },
  }));
  await upsert.run({ signal: upsertController.signal });
  assert.equal(upsert.status.tombstonesDeleted, 0n);
  assert.equal(upsertKafka.commits[0][0].offset, 1n);
  t.mock.restoreAll();

  const keyController = new AbortController();
  const keyKafka = installKafka(t, {
    controller: keyController,
    batches: [[record({ key: Buffer.from('{"key_id":"source-key"}') })]],
  });
  const latestCalls = [];
  installRegistry(t, { latest: (subject) => {
    latestCalls.push(subject);
    return subject === 'custom-key'
      ? { schema: JSON.stringify({ type: 'object', properties: { key_id: { type: 'string' } } }), schemaType: 'JSON', id: 2, subject, version: 1 }
      : jsonLatest({ subject });
  } });
  const keyMaterializer = new TableflowMaterializer(baseConfig(memoryFileIO().io, {
    schemaSubjects: { key: 'custom-key', value: 'custom-value' },
    wireFormat: { key: 'RAW', value: 'RAW' },
  }));
  await keyMaterializer.run({ signal: keyController.signal });
  assert.deepEqual(latestCalls, ['custom-value', 'custom-key']);
  assert.equal(keyKafka.commits.length, 1);
});

test('materializes a scalar JSON key without treating it as a record', async (t) => {
  const controller = new AbortController();
  const kafka = installKafka(t, {
    controller,
    batches: [[record({ key: Buffer.from('7') })]],
  });
  const latestCalls = [];
  installRegistry(t, { latest: (subject) => {
    latestCalls.push(subject);
    return subject === 'orders-key'
      ? { schema: JSON.stringify({ type: 'integer' }), schemaType: 'JSON', id: 2, subject, version: 1 }
      : jsonLatest({ subject });
  } });
  const materializer = new TableflowMaterializer(baseConfig(memoryFileIO().io, {
    schemaSubjects: { key: 'orders-key', value: 'orders-value' },
    wireFormat: { key: 'RAW', value: 'RAW' },
  }));
  await materializer.run({ signal: controller.signal });
  assert.deepEqual(latestCalls, ['orders-value', 'orders-key']);
  assert.equal(kafka.commits.length, 1);
  assert.equal(materializer.status.recordsWritten, 1n);
});

test('rejects incompatible JSON and Protobuf schemas during materialization', async (t) => {
  for (const [schemaText, expected] of [['{', 'KAFKA_RECORD_INVALID'], ['[]', 'SCHEMA_UNSUPPORTED']]) {
    const kafka = installKafka(t, { batches: [[record()]] });
    installRegistry(t, { latest: jsonLatest({ schema: schemaText }) });
    const materializer = new TableflowMaterializer(baseConfig(memoryFileIO().io));
    await assert.rejects(materializer.run(), { code: expected });
    assert.equal(materializer.status.state, 'failed');
    assert.equal(kafka.disconnects, 1);
    t.mock.restoreAll();
  }

  const invalidValueKafka = installKafka(t, {
    batches: [[record({ value: Buffer.from('[]') })]],
  });
  installRegistry(t);
  const invalidValue = new TableflowMaterializer(baseConfig(memoryFileIO().io));
  await assert.rejects(invalidValue.run(), {
    code: 'KAFKA_RECORD_INVALID', message: /Kafka value must decode to a record/u,
  });
  assert.equal(invalidValueKafka.disconnects, 1);
  t.mock.restoreAll();

  const missingVersionKafka = installKafka(t, {
    batches: [[record({
      value: Buffer.concat([Buffer.from([0, 0, 0, 0, 1]), Buffer.from('{"id":1}')]),
    })]],
  });
  installRegistry(t, { schemas: new Map([[1, {
    schema: JSON.stringify(jsonSchema), schemaType: 'JSON',
  }]]) });
  const missingVersion = new TableflowMaterializer(baseConfig(memoryFileIO().io, {
    wireFormat: { value: 'AUTO' },
  }));
  await assert.rejects(missingVersion.run(), {
    code: 'SCHEMA_UNSUPPORTED', message: /not registered under subject/u,
  });
  assert.equal(missingVersionKafka.disconnects, 1);
  t.mock.restoreAll();

  const controller = new AbortController();
  const kafka = installKafka(t, {
    controller,
    batches: [[record({ value: Buffer.from([0, 0, 0, 0, 4, 0, 8, 1]) })]],
  });
  installRegistry(t, {
    schemas: new Map([[4, {
      schema: 'syntax = "proto3"; package p; import "ref.proto"; message Order { Ref ref = 1; }',
      schemaType: 'PROTOBUF', references: [{ name: 'ref.proto', subject: 'ref', version: 1 }],
    }]]),
    versions: new Map([[4, [{ subject: 'orders-value', version: 1 }]]]),
    subjects: new Map([['ref:1', {
      id: 5, subject: 'ref', version: 1, schemaType: 'JSON', schema: '{"type":"object"}',
    }]]),
  });
  const materializer = new TableflowMaterializer(baseConfig(memoryFileIO().io, {
    wireFormat: { value: 'CONFLUENT' },
  }));
  await assert.rejects(materializer.run({ signal: controller.signal }), { code: 'SCHEMA_UNSUPPORTED' });
  assert.equal(kafka.disconnects, 1);
});

test('rejects malformed nested records, arrays, maps, and missing required values', async (t) => {
  const cases = [
    {
      schema: { type: 'object', properties: { person: { type: 'object', properties: { name: { type: 'string' } } } } },
      value: { person: 'not-an-object' },
      message: /Avro struct/u,
    },
    {
      schema: { type: 'object', properties: { person: { type: 'object', properties: { name: { type: 'string' } }, required: ['name'] } } },
      value: { person: {} },
      message: /Required field 'name' is null/u,
    },
    {
      schema: { type: 'object', properties: { items: { type: 'array', items: { type: 'integer' } } } },
      value: { items: 'not-an-array' },
      message: /Avro list/u,
    },
    {
      schema: { type: 'object', properties: { attributes: { type: 'object', additionalProperties: { type: 'integer' } } } },
      value: { attributes: 'not-a-map' },
      message: /Avro map/u,
    },
    {
      schema: { type: 'object', properties: { id: { type: 'integer' } }, required: ['id'] },
      value: {},
      message: /Required field 'id' is null/u,
    },
  ];
  for (const item of cases) {
    const kafka = installKafka(t, { batches: [[record({ value: Buffer.from(JSON.stringify(item.value)) })]] });
    installRegistry(t, { latest: jsonLatest({ schema: JSON.stringify(item.schema) }) });
    const materializer = new TableflowMaterializer(baseConfig(memoryFileIO().io));
    await assert.rejects(materializer.run(), { code: 'KAFKA_RECORD_INVALID', message: item.message });
    assert.equal(materializer.status.state, 'failed');
    assert.equal(kafka.disconnects, 1);
    t.mock.restoreAll();
  }
});

function icebergTable(initialSchema, { properties = {}, snapshots = [] } = {}) {
  const table = {
    schema: initialSchema,
    metadata: { snapshots },
    properties: () => properties,
    append: async (rows) => { table.rows.push(...rows); return table; },
    mergeInto: async (rows, options) => { table.rows.push(...rows); table.merges.push({ rows, options }); return table; },
    deleteEqual: async (_keys, rows, options) => { table.deleted.push(...rows); table.deletes.push({ rows, options }); return table; },
    updateProperties: async (values) => { Object.assign(properties, values); return table; },
    updateSchema: async (update) => {
      const operations = { unionByNameWith: (next) => { table.schema = next; return operations; } };
      update(operations);
      return table;
    },
    rows: [], deleted: [], merges: [], deletes: [],
  };
  return table;
}

function icebergConfig() {
  return {
    kafka: { brokers: ['localhost:9092'], topic: 'orders', groupId: 'iceberg-test' },
    schemaRegistry: { baseUrl: 'http://registry.test' },
    wireFormat: { value: 'RAW' },
    catalog: { url: 'http://catalog.test/v1', token: 'token' },
    table: { namespace: ['kafka'], name: 'orders', format: 'ICEBERG' },
  };
}

function icebergConfigWithUpsert() {
  return {
    ...icebergConfig(),
    table: { namespace: ['kafka'], name: 'orders', format: 'ICEBERG', writeMode: 'UPSERT' },
  };
}

test('creates Iceberg namespace and table, appends rows, and persists source checkpoints', async (t) => {
  const initialSchema = defineSchema([{ name: 'id', type: 'long', required: true }]);
  const table = icebergTable(initialSchema);
  let namespaceExists = false;
  let createdOptions;
  const catalog = {
    async namespaceExists() { return namespaceExists; },
    async createNamespace() { namespaceExists = true; },
    async tableExists() { return false; },
    async createTable(_identifier, schema) { table.schema = schema; return table; },
    async loadTable() { return table; },
  };
  t.mock.method(RestCatalog, 'connect', async (_url, options) => { createdOptions = options; return catalog; });
  const controller = new AbortController();
  installKafka(t, { controller, batches: [[record()]] });
  installRegistry(t, { latest: jsonLatest({ schema: JSON.stringify(jsonSchema), schemaType: 'JSON' }) });
  const materializer = new TableflowMaterializer(icebergConfig());
  await materializer.run({ signal: controller.signal });
  assert.equal(createdOptions.token, 'token');
  assert.equal(table.rows.length, 1);
  assert.ok(table.properties()['tableflow.kafka.offsets']);
  assert.equal(materializer.status.recordsWritten, 1n);
});

test('recovers concurrent Iceberg namespace and table creation', async (t) => {
  const table = icebergTable(defineSchema([{ name: 'id', type: 'long', required: true }]));
  let namespaceCalls = 0;
  let tableCalls = 0;
  const catalog = {
    async namespaceExists() { namespaceCalls += 1; return namespaceCalls >= 3; },
    async createNamespace() { throw new Error('namespace already exists'); },
    async tableExists() { tableCalls += 1; return tableCalls >= 2; },
    async createTable(_identifier, schema) { table.schema = schema; throw new Error('table already exists'); },
    async loadTable() { return table; },
  };
  t.mock.method(RestCatalog, 'connect', async () => catalog);
  const controller = new AbortController();
  installKafka(t, { controller, batches: [[record()]] });
  installRegistry(t);
  const materializer = new TableflowMaterializer(icebergConfig());
  await materializer.run({ signal: controller.signal });
  assert.equal(namespaceCalls, 3);
  assert.equal(tableCalls, 2);
  assert.equal(table.rows.length, 1);
});

test('loads an Iceberg table that appears after startup checks', async (t) => {
  const table = icebergTable(defineSchema([{ name: 'id', type: 'long', required: true }]));
  let namespaceCalls = 0;
  const catalog = {
    async namespaceExists() { namespaceCalls += 1; return namespaceCalls > 1; },
    async tableExists() { return true; },
    async loadTable() { return table; },
  };
  t.mock.method(RestCatalog, 'connect', async () => catalog);
  const controller = new AbortController();
  installKafka(t, { controller, batches: [[record()]] });
  installRegistry(t);
  const materializer = new TableflowMaterializer(icebergConfig());
  await materializer.run({ signal: controller.signal });
  assert.equal(namespaceCalls, 2);
  assert.equal(table.rows.length, 1);
});

test('uses DEFAULT metadata names and preserves null Kafka metadata in Iceberg rows', async (t) => {
  const table = icebergTable(defineSchema([{ name: 'id', type: 'long', required: true }]));
  table.metadata.snapshots = undefined;
  const catalog = {
    async namespaceExists() { return true; },
    async tableExists() { return false; },
    async createTable(_identifier, schema) { table.schema = schema; return table; },
    async loadTable() { return table; },
  };
  let catalogOptions;
  t.mock.method(RestCatalog, 'connect', async (_url, options) => {
    catalogOptions = options;
    return catalog;
  });
  const controller = new AbortController();
  installKafka(t, {
    controller,
    batches: [[record({
      key: null,
      value: Buffer.from('{"id":1,"person":{}}'),
      timestamp: -1n,
      leaderEpoch: undefined,
    })]],
  });
  installRegistry(t, { latest: jsonLatest({
    schema: JSON.stringify({
      type: 'object',
      properties: {
        id: { type: 'integer' },
        person: { type: 'object', properties: { name: { type: 'string' } } },
      },
      required: ['id'],
    }),
  }) });
  const materializer = new TableflowMaterializer({
    ...icebergConfig(),
    catalog: { url: 'http://catalog.test/v1' },
    table: {
      namespace: ['kafka'], format: 'ICEBERG',
      metadataColumnNamingScheme: 'DEFAULT',
    },
  });
  await materializer.run({ signal: controller.signal });

  const row = table.rows[0];
  assert.deepEqual(catalogOptions, {});
  assert.equal(materializer.status.table, 'orders');
  assert.equal(row.cflt_key, null);
  assert.deepEqual(row.person, { name: null });
  assert.equal(row['$$topic'], 'orders');
  assert.equal(row['$$timestamp'], null);
  assert.equal(row['$$leader-epoch'], null);
  assert.ok(table.schema.fields.some((field) => field.name === '$$partition'));
  assert.ok(table.schema.fields.some((field) => field.name === '$$offset'));
});

test('wraps Iceberg write failures and reports failed schema evolution', async (t) => {
  for (const mode of ['APPEND', 'UPSERT']) {
    t.mock.restoreAll();
    const table = icebergTable(defineSchema([]));
    const failure = new Error(`${mode.toLowerCase()} denied`);
    if (mode === 'APPEND') {
      table.append = async () => { throw failure; };
    } else {
      table.mergeInto = async () => { throw failure; };
    }
    const catalog = {
      async namespaceExists() { return true; },
      async tableExists() { return false; },
      async createTable(_identifier, schema) { table.schema = schema; return table; },
    };
    t.mock.method(RestCatalog, 'connect', async () => catalog);
    installKafka(t, { batches: [[record()]] });
    installRegistry(t);
    const materializer = new TableflowMaterializer({
      ...icebergConfig(),
      table: { namespace: ['kafka'], name: 'orders', format: 'ICEBERG', writeMode: mode },
    });
    await assert.rejects(materializer.run(), (error) =>
      error.code === 'MATERIALIZATION_FAILED' && error.cause === failure);
  }

  t.mock.restoreAll();
  const failure = new Error('schema updates are disabled');
  const table = icebergTable(defineSchema([{ name: 'id', type: 'long', required: true }]));
  table.updateSchema = async () => { throw failure; };
  const catalog = {
    async namespaceExists() { return true; },
    async tableExists() { return true; },
    async loadTable() { return table; },
  };
  t.mock.method(RestCatalog, 'connect', async () => catalog);
  installKafka(t, { batches: [[record()]] });
  installRegistry(t);
  const materializer = new TableflowMaterializer(icebergConfig());
  await assert.rejects(materializer.run(), (error) =>
    error.code === 'SCHEMA_EVOLUTION_REQUIRED' && error.cause === failure);
});

test('loads Iceberg checkpoints and evolves an existing table', async (t) => {
  const oldSchema = defineSchema([{ name: 'id', type: 'long', required: false }]);
  const table = icebergTable(oldSchema, {
    properties: { 'tableflow.kafka.offsets': '[{"topic":"orders","partition":0,"nextOffset":"1"}]' },
    snapshots: [{ summary: { 'tableflow.kafka.offsets': '[{"topic":"orders","partition":0,"nextOffset":"2"}]' } }],
  });
  let namespaceCalls = 0;
  let existsCalls = 0;
  const catalog = {
    async namespaceExists() { namespaceCalls += 1; return true; },
    async createNamespace() { throw new Error('already created by another writer'); },
    async tableExists() { existsCalls += 1; return true; },
    async createTable() { throw new Error('table race'); },
    async loadTable() { return table; },
  };
  t.mock.method(RestCatalog, 'connect', async () => catalog);
  const controller = new AbortController();
  const kafka = installKafka(t, { controller, batches: [[record({ offset: 0n }), record({ offset: 2n })]] });
  installRegistry(t, { latest: jsonLatest({
    schema: JSON.stringify({ type: 'object', properties: { id: { type: 'integer' }, note: { type: 'string' } } }),
  }) });
  const materializer = new TableflowMaterializer(icebergConfig());
  await materializer.run({ signal: controller.signal });
  assert.equal(namespaceCalls, 1);
  assert.equal(existsCalls, 1);
  assert.equal(kafka.commits[0][0].offset, 3n);
  assert.equal(table.schema.fields.some((field) => field.name === 'note'), true);
  assert.equal(table.rows.length, 1);
  assert.equal(table.rows[0].id, 1n);
});

test('performs Iceberg UPSERT merges, deletes, and checkpoints each batch', async (t) => {
  const table = icebergTable(defineSchema([{ name: 'id', type: 'long', required: true }]));
  let namespaceExists = false;
  const catalog = {
    async namespaceExists() { return namespaceExists; },
    async createNamespace() { namespaceExists = true; },
    async tableExists() { return Boolean(table.created); },
    async createTable(_identifier, schema) { table.schema = schema; table.created = true; return table; },
    async loadTable() { return table; },
  };
  t.mock.method(RestCatalog, 'connect', async () => catalog);
  const controller = new AbortController();
  const kafka = installKafka(t, {
    controller,
    abortAfterCommits: 2,
    batches: [
      [record({ offset: 0n, value: Buffer.from('{"id":1,"name":"old"}') }),
        record({ offset: 1n, value: Buffer.from('{"id":1,"name":"new"}') })],
      [record({ offset: 2n, key: Buffer.from('live'), value: Buffer.from('{"id":2}') }),
        record({ offset: 3n, key: Buffer.from('dead'), value: null })],
    ],
  });
  installRegistry(t);
  const materializer = new TableflowMaterializer(icebergConfigWithUpsert());
  await materializer.run({ signal: controller.signal });
  assert.equal(kafka.commits.length, 2);
  assert.equal(table.merges.length, 2);
  assert.ok(table.merges[0].options.snapshotSummary);
  assert.equal(table.merges[1].options.snapshotSummary, undefined);
  assert.equal(table.deletes.length, 1);
  assert.ok(table.deletes[0].options.snapshotSummary);
  assert.equal(materializer.status.recordsWritten, 2n);
  assert.equal(materializer.status.tombstonesDeleted, 1n);
});

test('rejects corrupt Iceberg checkpoints and exercises OAuth and local Delta setup', async (t) => {
  for (const encoded of ['{', '{}', '[null]', '[{"topic":"orders","partition":-1,"nextOffset":"x"}]']) {
    const table = icebergTable(defineSchema([{ name: 'id', type: 'long', required: false }]), {
      properties: { 'tableflow.kafka.offsets': encoded },
    });
    const catalog = {
      async namespaceExists() { return true; },
      async tableExists() { return true; },
      async loadTable() { return table; },
    };
    t.mock.method(RestCatalog, 'connect', async () => catalog);
    const kafka = installKafka(t, {});
    const materializer = new TableflowMaterializer(icebergConfig());
    await assert.rejects(materializer.run(), { code: 'KAFKA_RECORD_INVALID' });
    assert.equal(materializer.status.state, 'failed');
    assert.equal(kafka.closes, 1);
    t.mock.restoreAll();
  }

  const oauthConfig = icebergConfig();
  oauthConfig.catalog.oauth2 = { credential: 'secret' };
  let options;
  t.mock.method(RestCatalog, 'connect', async (_url, value) => { options = value; return {}; });
  const oauthKafka = installKafka(t, {});
  const oauthMaterializer = new TableflowMaterializer(oauthConfig);
  assert.deepEqual(options.oauth2, { credential: 'secret' });
  await oauthMaterializer.close();
  assert.equal(oauthKafka.disconnects, 1);

  const localStorage = memoryFileIO();
  const localKafka = installKafka(t, {});
  const localMaterializer = new TableflowMaterializer(baseConfig(localStorage.io, {
    delta: { location: tableLocation, allowLocalFileIO: true },
    table: { namespace: ['kafka'], format: 'DELTA' },
  }));
  assert.equal(localMaterializer.status.table, tableLocation);
  await localMaterializer.close();
  assert.equal(localKafka.disconnects, 1);
});
