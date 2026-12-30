import { mockCatalogConnect } from './support/transactional-catalog.mjs';
import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { RestCatalog, defineSchema } from 'iceberg-typescript';
import { KafkaBrokerError, KafkaClient } from 'kafka-platform/client';
import { SchemaRegistryClient } from '../dist/confluent/schema-registry-client.js';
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
      async writeIfAbsent(path, value, signal) {
        signal?.throwIfAborted();
        if (files.has(path)) return false;
        files.set(path, Uint8Array.from(value));
        return true;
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

function record({
  offset = 0n,
  value = Buffer.from('{"id":1}'),
  key = Buffer.from('key'),
  ...overrides
} = {}) {
  return {
    topic: 'orders',
    partition: 0,
    offset: BigInt(offset),
    leaderEpoch: 4,
    timestamp: 1_700_000_000n,
    key,
    value,
    headers: [],
    ...overrides,
  };
}

const jsonSchema = {
  type: 'object',
  properties: { id: { type: 'integer' }, name: { type: 'string' } },
  required: ['id'],
};

function jsonLatest(overrides = {}) {
  return {
    schema: JSON.stringify(jsonSchema),
    schemaType: 'JSON',
    id: 1,
    subject: 'orders-value',
    version: 1,
    ...overrides,
  };
}

function installKafka(
  t,
  {
    batches = [],
    controller,
    pollError,
    commitError,
    describeError,
    describeCluster,
    clusterId = 'tableflow-test-cluster',
    closeError,
    abortAfterCommits = 1,
    onPoll,
  } = {},
) {
  const subscriptions = [];
  const polls = [];
  const commits = [];
  let closes = 0;
  let disconnects = 0;
  let pollIndex = 0;
  let consumerOptions;
  let assignment = Promise.resolve();
  let assignedPartitions = [];
  const seeks = [];
  const positions = new Map();
  const consumer = {
    subscribe(topics) {
      subscriptions.push(topics);
      assignedPartitions = topics.map((topic) => ({ topic, partition: 0 }));
      assignment = Promise.resolve(
        consumerOptions.rebalanceListener.onPartitionsAssigned(assignedPartitions),
      );
    },
    async poll(options) {
      await assignment;
      polls.push(options);
      const currentPollError = typeof pollError === 'function' ? pollError(polls.length) : pollError;
      if (currentPollError) throw currentPollError;
      if (onPoll) return onPoll(polls.length, options);
      const batch = batches[pollIndex++] ?? [];
      const records = batch.filter(
        (record) => record.offset >= (positions.get(`${record.topic}\u0000${record.partition}`) ?? 0n),
      );
      if (records.length === 0 && controller) controller.abort();
      return records;
    },
    async commit(offsets) {
      commits.push(offsets);
      const currentCommitError =
        typeof commitError === 'function' ? commitError(commits.length) : commitError;
      if (currentCommitError) throw currentCommitError;
      if (controller && commits.length >= abortAfterCommits) controller.abort();
    },
    async seek(partition, offset) {
      seeks.push({ partition, offset });
      positions.set(`${partition.topic}\u0000${partition.partition}`, offset);
    },
    async close() {
      closes += 1;
      if (closeError) throw closeError;
    },
    get assignment() {
      return assignedPartitions;
    },
  };
  t.mock.method(KafkaClient.prototype, 'describeCluster', async () => {
    const currentDescribeError = typeof describeError === 'function' ? describeError() : describeError;
    if (currentDescribeError) throw currentDescribeError;
    return describeCluster ? describeCluster() : { clusterId };
  });
  t.mock.method(KafkaClient.prototype, 'consumer', (options) => {
    consumerOptions = options;
    return consumer;
  });
  t.mock.method(KafkaClient.prototype, 'disconnect', () => {
    disconnects += 1;
  });
  return {
    consumer,
    subscriptions,
    polls,
    commits,
    seeks,
    get closes() {
      return closes;
    },
    get disconnects() {
      return disconnects;
    },
    get options() {
      return consumerOptions;
    },
  };
}

function installRegistry(
  t,
  {
    latest = jsonLatest(),
    schemas = new Map(),
    versions = new Map(),
    subjects = new Map(),
    subjectVersions = new Map(),
    compatible = true,
  } = {},
) {
  const latestCalls = [];
  const schemaCalls = [];
  const versionCalls = [];
  const subjectCalls = [];
  const subjectVersionCalls = [];
  const compatibilityCalls = [];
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
  t.mock.method(SchemaRegistryClient.prototype, 'getVersionsBySubject', async (subject) => {
    subjectVersionCalls.push(subject);
    return subjectVersions.get(subject) ?? [];
  });
  t.mock.method(SchemaRegistryClient.prototype, 'getSchemaBySubjectVersion', async (subject, version) => {
    subjectCalls.push([subject, version]);
    const value = subjects.get(`${subject}:${version}`);
    if (!value) throw new Error(`missing subject ${subject}:${version}`);
    return value;
  });
  t.mock.method(SchemaRegistryClient.prototype, 'checkCompatibility', async (subject, version, schema) => {
    compatibilityCalls.push([subject, version, schema]);
    return typeof compatible === 'function' ? compatible(subject, version, schema) : compatible;
  });
  return { latestCalls, schemaCalls, versionCalls, subjectCalls, subjectVersionCalls, compatibilityCalls };
}

function lineActions(files, version) {
  const path = `${tableLocation}/_delta_log/${String(version).padStart(20, '0')}.json`;
  return new TextDecoder()
    .decode(files.get(path))
    .trim()
    .split(/\r?\n/u)
    .map((line) => JSON.parse(line));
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
  assert.deepEqual(kafka.commits, [
    [
      {
        topic: 'orders',
        partition: 0,
        offset: 2n,
        leaderEpoch: 4,
      },
    ],
  ]);
  assert.deepEqual(registry.latestCalls, ['orders-value']);
  assert.deepEqual(materializer.status, {
    state: 'stopped',
    topic: 'orders',
    table: tableLocation,
    recordsRead: 2n,
    recordsWritten: 1n,
    recordsSkipped: 0n,
    lastSkippedRecord: undefined,
    tombstonesSkipped: 1n,
    tombstonesDeleted: 0n,
    lastCommittedAt: materializer.status.lastCommittedAt,
    lastError: undefined,
    lastErrorCause: undefined,
  });
  assert.ok(materializer.status.lastCommittedAt);
  assert.equal(lineActions(storage.files, 1)[0].commitInfo.operation, 'APPEND');
  assert.equal(kafka.closes, 1);
  assert.equal(kafka.disconnects, 1);
  await assert.rejects(materializer.run(), { code: 'INVALID_CONFIG' });
  assert.strictEqual(materializer.close(), materializer.close());
});

test('retries transient startup and poll failures and reports observer events', async (t) => {
  const controller = new AbortController();
  const startupFailure = Object.assign(new Error('temporary cluster failure'), { code: 'ECONNRESET' });
  const pollFailure = Object.assign(new Error('temporary poll failure'), { code: 'ETIMEDOUT' });
  let clusterCalls = 0;
  const kafka = installKafka(t, {
    controller,
    batches: [[record()]],
    describeError: () => (++clusterCalls === 1 ? startupFailure : undefined),
    pollError: (count) => (count === 1 ? pollFailure : undefined),
  });
  installRegistry(t);
  const events = [];
  const metrics = [];
  const materializer = new TableflowMaterializer(baseConfig(memoryFileIO().io), {
    onEvent: (event) => events.push(event),
    onMetric: (metric) => metrics.push(metric),
  });
  await materializer.run({ signal: controller.signal });

  assert.equal(clusterCalls, 2);
  assert.equal(kafka.polls.length, 2);
  assert.deepEqual(
    events.filter((event) => event.type === 'retry').map((event) => event.error.cause ?? event.error),
    [startupFailure, pollFailure],
  );
  assert.deepEqual(
    events.slice(0, 3).map((event) => event.type),
    ['retry', 'started', 'retry'],
  );
  assert.equal(events.find((event) => event.type === 'committed').records, 1);
  assert.equal(events.at(-1).type, 'stopped');
  assert.equal(metrics.filter((metric) => metric.name === 'retries').length, 2);
  assert.equal(metrics.find((metric) => metric.name === 'records_written').value, 1);
  assert.equal(materializer.status.state, 'stopped');
});

test('retries a Kafka commit without writing the batch twice', async (t) => {
  const controller = new AbortController();
  const storage = memoryFileIO();
  const failure = Object.assign(new Error('commit timed out'), { code: 'ETIMEDOUT' });
  const kafka = installKafka(t, {
    controller,
    batches: [[record()]],
    commitError: (count) => (count === 1 ? failure : undefined),
  });
  installRegistry(t);
  const events = [];
  const materializer = new TableflowMaterializer(baseConfig(storage.io), {
    onEvent(event) {
      events.push(event);
    },
  });
  await materializer.run({ signal: controller.signal });
  assert.equal(kafka.commits.length, 2);
  assert.deepEqual(kafka.commits[0], kafka.commits[1]);
  assert.equal(materializer.status.recordsWritten, 1n);
  assert.equal(events.filter((event) => event.type === 'retry').length, 1);
  assert.equal(events.filter((event) => event.type === 'committed').length, 1);
  assert.equal([...storage.files.keys()].filter((path) => path.endsWith('.parquet')).length, 1);
});

test('reports a stalled commit and resumes after a retry', async (t) => {
  const controller = new AbortController();
  const failure = Object.assign(new Error('commit timed out'), { code: 'ETIMEDOUT' });
  installKafka(t, {
    controller,
    batches: [[record()]],
    commitError: (count) => (count === 1 ? failure : undefined),
  });
  installRegistry(t);
  const events = [];
  const metrics = [];
  let stalledStatus;
  const materializer = new TableflowMaterializer(baseConfig(memoryFileIO().io, { stallTimeoutMs: 30 }), {
    onEvent(event) {
      events.push(event);
      if (event.type === 'stalled') stalledStatus = materializer.status;
    },
    onMetric: (metric) => metrics.push(metric),
  });
  await materializer.run({ signal: controller.signal });
  const stalled = events.find((event) => event.type === 'stalled');
  const resumed = events.find((event) => event.type === 'resumed');
  assert.ok(stalled);
  assert.equal(stalledStatus.stalledSince, stalled.since);
  assert.deepEqual(stalledStatus.stall, stalled.stall);
  assert.equal(stalled.stall.operation, 'commit');
  assert.equal(stalled.stall.retryAttempt, 1);
  assert.equal(stalled.stall.pendingRecords, 1);
  assert.deepEqual(stalled.stall.partitions, [{ partition: 0, nextOffset: '1', checkpoint: '1' }]);
  assert.deepEqual(JSON.parse(JSON.stringify(stalledStatus)).stall, stalled.stall);
  assert.equal(materializer.status.stall, undefined);
  assert.equal(resumed.since, stalled.since);
  assert.equal(metrics.filter((metric) => metric.name === 'stalls').length, 1);
  assert.equal(materializer.status.stalledSince, undefined);
  assert.equal(materializer.status.recordsWritten, 1n);
});

test('an idle poll does not report a stall', async (t) => {
  const controller = new AbortController();
  installKafka(t, {
    controller,
    async onPoll() {
      await new Promise((resolve) => setTimeout(resolve, 50));
      controller.abort();
      return [];
    },
  });
  installRegistry(t);
  const events = [];
  const materializer = new TableflowMaterializer(baseConfig(memoryFileIO().io, { stallTimeoutMs: 10 }), {
    onEvent: (event) => events.push(event),
  });
  await materializer.run({ signal: controller.signal });
  assert.equal(
    events.some((event) => event.type === 'stalled'),
    false,
  );
});

test('stops before committing records that exceed the buffer limit', async (t) => {
  const kafka = installKafka(t, {
    batches: [[record({ offset: 0n })], [record({ offset: 1n })]],
  });
  installRegistry(t);
  const materializer = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      maxBufferedBytes: 1_500,
      table: { namespace: ['kafka'], format: 'DELTA', batch: { maxRecords: 10, maxWaitMs: 5_000 } },
    }),
  );
  await assert.rejects(materializer.run(), { code: 'MATERIALIZATION_FAILED', message: /maxBufferedBytes/u });
  assert.equal(kafka.commits.length, 0);
  assert.equal(materializer.status.state, 'failed');
});

test('reports a stall while records are waiting for a batch', async (t) => {
  const controller = new AbortController();
  installKafka(t, {
    controller,
    async onPoll(count) {
      if (count === 1) return [record()];
      await new Promise((resolve) => setTimeout(resolve, 80));
      return [];
    },
  });
  installRegistry(t);
  const events = [];
  const materializer = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      stallTimeoutMs: 10,
      table: { namespace: ['kafka'], format: 'DELTA', batch: { maxRecords: 10, maxWaitMs: 40 } },
    }),
    { onEvent: (event) => events.push(event) },
  );
  await materializer.run({ signal: controller.signal });
  const stall = events.find((event) => event.type === 'stalled').stall;
  assert.equal(stall.operation, 'poll');
  assert.deepEqual(stall.partitions, [{ partition: 0, nextOffset: '1' }]);
  assert.deepEqual(
    events.filter((event) => ['stalled', 'resumed'].includes(event.type)).map((event) => event.type),
    ['stalled', 'resumed'],
  );
});

test('batches records across polls by the configured record limit', async (t) => {
  const controller = new AbortController();
  const kafka = installKafka(t, {
    controller,
    batches: [[record({ offset: 0n })], [record({ offset: 1n })]],
  });
  installRegistry(t);
  const events = [];
  const materializer = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      table: {
        namespace: ['kafka'],
        format: 'DELTA',
        writeMode: 'APPEND',
        batch: { maxRecords: 2, maxWaitMs: 5_000 },
      },
    }),
    { onEvent: (event) => events.push(event) },
  );
  await materializer.run({ signal: controller.signal });

  assert.equal(kafka.polls.length, 2);
  assert.equal(kafka.commits.length, 1);
  assert.equal(kafka.commits[0][0].offset, 2n);
  assert.equal(materializer.status.recordsWritten, 2n);
  assert.deepEqual(
    events
      .filter((event) => event.type === 'committed')
      .map(({ records, written }) => ({ records, written })),
    [{ records: 2, written: 2 }],
  );
});

test('drains full buffered batches before polling again', async (t) => {
  const controller = new AbortController();
  const kafka = installKafka(t, {
    controller,
    abortAfterCommits: 3,
    onPoll(count) {
      if (count !== 1) throw new Error('Polled before draining the buffered records');
      return [record({ offset: 0n }), record({ offset: 1n }), record({ offset: 2n })];
    },
  });
  installRegistry(t);
  const materializer = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      table: { namespace: ['kafka'], format: 'DELTA', batch: { maxRecords: 1, maxWaitMs: 5_000 } },
    }),
  );

  await materializer.run({ signal: controller.signal });
  assert.equal(kafka.polls.length, 1);
  assert.deepEqual(
    kafka.commits.map((offsets) => offsets[0].offset),
    [1n, 2n, 3n],
  );
  assert.equal(materializer.status.recordsWritten, 3n);
});

test('flushes a batch when its age expires during a blocked poll', async (t) => {
  const now = Date.now();
  t.mock.method(Date, 'now', () => now);
  const controller = new AbortController();
  const kafka = installKafka(t, {
    controller,
    onPoll(count, { signal }) {
      if (count === 1) return [record()];
      return new Promise((_resolve, reject) => {
        signal.addEventListener('abort', () => reject(signal.reason), { once: true });
      });
    },
  });
  installRegistry(t);
  const materializer = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      table: { namespace: ['kafka'], format: 'DELTA', batch: { maxRecords: 10, maxWaitMs: 10 } },
    }),
  );
  await materializer.run({ signal: controller.signal });
  assert.equal(kafka.polls.length, 2);
  assert.equal(kafka.commits.length, 1);
  assert.equal(materializer.status.recordsWritten, 1n);
});

test('collects ready UPSERT polls within the default batch window', async (t) => {
  const now = Date.now();
  t.mock.method(Date, 'now', () => now);
  const controller = new AbortController();
  const kafka = installKafka(t, {
    controller,
    onPoll(count, { signal }) {
      if (count <= 2) return [record({ offset: BigInt(count - 1) })];
      return new Promise((_resolve, reject) => {
        signal.addEventListener('abort', () => reject(signal.reason), { once: true });
      });
    },
  });
  installRegistry(t);
  const materializer = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      table: { namespace: ['kafka'], format: 'DELTA', writeMode: 'UPSERT' },
    }),
  );
  await materializer.run({ signal: controller.signal });
  assert.equal(kafka.commits.length, 1);
  assert.equal(kafka.commits[0][0].offset, 2n);
  assert.equal(materializer.status.recordsRead, 2n);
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
  assert.deepEqual(replayKafka.seeks, [{ partition: { topic: 'orders', partition: 0 }, offset: 1n }]);
  assert.equal(replayKafka.commits.length, 0);
  assert.equal([...storage.files.keys()].filter((path) => path.includes('/_delta_log/')).length, logCount);
});

test('materializes nested Avro records, maps, arrays, decimals, and timestamps', async (t) => {
  const storage = memoryFileIO();
  const controller = new AbortController();
  const avro = {
    type: 'record',
    name: 'Order',
    fields: [
      { name: 'id', type: 'long' },
      { name: 'tags', type: { type: 'array', items: 'string' } },
      { name: 'props', type: { type: 'map', values: 'int' } },
      { name: 'amount', type: { type: 'bytes', logicalType: 'decimal', precision: 8, scale: 2 } },
      { name: 'created', type: { type: 'long', logicalType: 'timestamp-millis' } },
    ],
  };
  const datum = Uint8Array.from([0, 2, 4, 2, 97, 2, 98, 0, 2, 2, 120, 14, 0, 4, 4, 0xd2, 0x08]).subarray(1);
  installKafka(t, { controller, batches: [[record({ value: datum, timestamp: -1n })]] });
  installRegistry(t, {
    latest: {
      schema: JSON.stringify(avro),
      id: 5,
      subject: 'orders-value',
      version: 1,
    },
  });
  const materializer = new TableflowMaterializer(baseConfig(storage.io));
  await materializer.run({ signal: controller.signal });
  assert.equal(materializer.status.recordsWritten, 1n);
  assert.equal([...storage.files.keys()].filter((path) => path.endsWith('.parquet')).length, 1);
  const commit = lineActions(storage.files, 1);
  assert.equal(commit[1].add.dataChange, true);
});

test('evolves a Delta table for a nullable JSON field and normalizes complex values', async (t) => {
  const storage = memoryFileIO();
  const controller = new AbortController();
  const firstSchema = {
    type: 'object',
    properties: {
      id: { type: 'integer' },
      amount: { type: 'string', title: 'com.acme.Decimal', 'connect.parameters': { precision: 8, scale: 2 } },
      happened: { type: 'string', format: 'date-time' },
      tags: { type: 'array', items: { type: 'string', nullable: true } },
      attributes: { type: 'object', additionalProperties: { type: 'integer' } },
    },
    required: ['id'],
  };
  const evolvedSchema = {
    ...firstSchema,
    properties: { ...firstSchema.properties, note: { type: 'string' } },
  };
  let latestNumber = 0;
  installKafka(t, {
    controller,
    abortAfterCommits: 2,
    batches: [
      [
        record({
          offset: 0n,
          value: Buffer.from(
            JSON.stringify({
              id: 1,
              amount: '12.34',
              happened: '2025-01-01T00:00:00Z',
              tags: ['new', null],
              attributes: { size: 2 },
            }),
          ),
        }),
      ],
      [
        record({
          offset: 1n,
          value: Buffer.from(
            JSON.stringify({
              id: 2,
              amount: '-4.50',
              happened: '2025-01-02T00:00:00Z',
              tags: [],
              attributes: { size: 3 },
              note: 'added',
            }),
          ),
        }),
      ],
    ],
  });
  installRegistry(t, {
    latest: () => ({
      schema: JSON.stringify(++latestNumber === 1 ? firstSchema : evolvedSchema),
      schemaType: 'JSON',
      id: latestNumber,
      subject: 'orders-value',
      version: latestNumber,
    }),
  });
  const materializer = new TableflowMaterializer(baseConfig(storage.io));
  await materializer.run({ signal: controller.signal });
  assert.equal(materializer.status.recordsWritten, 2n);
  assert.equal(materializer.status.recordsRead, 2n);
  const logs = [...storage.files.entries()].filter(([path]) => path.includes('/_delta_log/'));
  assert.ok(
    logs.some(([, bytes]) =>
      new TextDecoder()
        .decode(bytes)
        .split(/\r?\n/u)
        .some((line) => line && JSON.parse(line).metaData?.schemaString.includes('"name":"note"')),
    ),
  );
});

test('projects historical JSON records through compatible nested schema versions', async (t) => {
  const storage = memoryFileIO();
  const controller = new AbortController();
  const baseSchema = {
    type: 'object',
    properties: {
      id: { type: 'integer' },
      nested: {
        type: 'object',
        properties: { tag: { type: 'string' }, count: { type: 'integer' } },
        required: ['tag', 'count'],
      },
      tags: { type: 'array', items: { type: 'string' } },
      attributes: { type: 'object', additionalProperties: { type: 'integer' } },
    },
    required: ['id', 'nested', 'tags', 'attributes'],
  };
  const version1 = baseSchema;
  const version2 = { ...baseSchema, properties: { ...baseSchema.properties, note: { type: 'string' } } };
  const version3 = { ...version2, properties: { ...version2.properties, extra: { type: 'boolean' } } };
  const schemaResponse = (schema, id, version) => ({
    schema: JSON.stringify(schema),
    schemaType: 'JSON',
    id,
    subject: 'orders-value',
    version,
  });
  const registry = installRegistry(t, {
    latest: (_subject, call) =>
      schemaResponse(call === 1 ? version2 : version3, call === 1 ? 2 : 3, call === 1 ? 2 : 3),
    schemas: new Map([
      [1, schemaResponse(version1, 1, 1)],
      [2, schemaResponse(version2, 2, 2)],
    ]),
    versions: new Map([
      [1, [{ subject: 'orders-value', version: 1 }]],
      [2, [{ subject: 'orders-value', version: 2 }]],
    ]),
    subjects: new Map([
      ['orders-value:1', schemaResponse(version1, 1, 1)],
      ['orders-value:2', schemaResponse(version2, 2, 2)],
    ]),
    subjectVersions: new Map([['orders-value', [1, 2, 3]]]),
  });
  const value = (id, decoded) =>
    Buffer.concat([Buffer.from([0, 0, 0, 0, id]), Buffer.from(JSON.stringify(decoded))]);
  installKafka(t, {
    controller,
    abortAfterCommits: 2,
    batches: [
      [
        record({
          offset: 0n,
          value: value(2, {
            id: 2,
            nested: { tag: 'current', count: 2 },
            tags: ['a'],
            attributes: { score: 2 },
            note: 'v2',
          }),
        }),
      ],
      [
        record({
          offset: 1n,
          value: value(1, {
            id: 1,
            nested: { tag: 'historical', count: 1 },
            tags: ['b'],
            attributes: { score: 1 },
          }),
        }),
      ],
    ],
  });
  const materializer = new TableflowMaterializer(
    baseConfig(storage.io, {
      wireFormat: { value: 'AUTO' },
    }),
  );
  await materializer.run({ signal: controller.signal });

  assert.equal(materializer.status.recordsWritten, 2n);
  assert.deepEqual(registry.subjectVersionCalls, ['orders-value']);
  const metadata = [...storage.files.entries()]
    .filter(([path]) => path.includes('/_delta_log/'))
    .flatMap(([, bytes]) => new TextDecoder().decode(bytes).trim().split(/\r?\n/u))
    .filter(Boolean)
    .map((line) => JSON.parse(line).metaData)
    .find((value) => value?.schemaString.includes('"name":"extra"'));
  assert.ok(metadata);
});

function replayRegistry(t, { compatible = true, advance = false } = {}) {
  const schemas = new Map();
  const versions = new Map();
  const subjects = new Map();
  const subjectVersions = new Map();
  for (const role of ['key', 'value']) {
    const subject = 'orders-' + role;
    const properties = role === 'key' ? { region: { type: 'string' } } : { id: { type: 'integer' } };
    subjectVersions.set(subject, [1, 2, 3, 4, 5]);
    for (let version = 1; version <= 5; version++) {
      const id = role === 'key' ? version + 10 : version;
      if (role === 'value' && version > 1) {
        properties['field' + version] = { type: ['null', 'string'], default: null };
      }
      const schema = {
        subject,
        id,
        version,
        schemaType: 'JSON',
        schema: JSON.stringify({ type: 'object', properties, title: 'revision ' + version }),
      };
      schemas.set(id, schema);
      versions.set(id, [{ subject, version }]);
      subjects.set(subject + ':' + version, schema);
    }
  }
  let first = true;
  const registry = installRegistry(t, {
    schemas,
    versions,
    subjects,
    subjectVersions,
    compatible,
    latest(subject) {
      const latest = subject === 'orders-value' && advance && first ? 3 : 5;
      first = false;
      subjectVersions.set(subject, [1, 2, 3, 4, 5].slice(0, latest));
      return subjects.get(subject + ':' + latest);
    },
  });
  const frame = (id, data) =>
    Buffer.concat([Buffer.from([0, 0, 0, 0, id]), Buffer.from(JSON.stringify(data))]);
  const { io } = memoryFileIO();
  const run = (order, { start = 0, nullKey = false } = {}) => {
    const controller = new AbortController();
    const batch = order.map((version, offset) =>
      record({
        offset: start + offset,
        key: nullKey ? null : frame(10 + version, { region: 'west' }),
        value: frame(version, { id: start + offset }),
      }),
    );
    const kafka = installKafka(t, { controller, batches: [batch] });
    const worker = new TableflowMaterializer(
      baseConfig(io, { wireFormat: { value: 'CONFLUENT', key: 'CONFLUENT' } }),
    );
    return { kafka, worker, done: worker.run({ signal: controller.signal }) };
  };
  return { registry, run };
}

test('a restart can recover a null key and an older value schema in the same row', async (t) => {
  const { run } = replayRegistry(t);
  await run([5]).done;
  const { worker, kafka, done } = run([1], { start: 1, nullKey: true });
  await done;
  assert.equal(worker.status.recordsWritten, 1n);
  assert.equal(kafka.commits[0][0].offset, 2n);
});

test('reuses compatible history only within one subject and checks every intervening transition', async (t) => {
  for (const order of [
    [1, 2, 3, 4, 5],
    [4, 3, 2, 1, 5],
    [2, 5, 1, 3, 4],
  ]) {
    await t.test(order.join(','), async (t) => {
      const { registry, run } = replayRegistry(t);
      const { worker, done } = run(order);
      await done;
      assert.equal(worker.status.recordsWritten, 5n);
      assert.deepEqual(registry.subjectVersionCalls, ['orders-value', 'orders-key']);
      for (const subject of ['orders-value', 'orders-key']) {
        const calls = registry.compatibilityCalls.filter(([name]) => name === subject);
        assert.deepEqual(calls.map(([, version]) => version).sort(), [1, 2, 3, 4]);
        for (const [, version, candidate] of calls) {
          assert.equal(candidate.subject, subject);
          assert.equal(candidate.version, version + 1);
        }
        if (order[0] === 1) {
          assert.deepEqual(
            registry.subjectCalls.filter(([name]) => name === subject).map(([, version]) => version),
            [2, 3, 4],
          );
        }
      }
    });
  }
});

test('refreshes the verified range when a newer record advances the latest version within a batch', async (t) => {
  const { registry, run } = replayRegistry(t, { advance: true });
  const { worker, done } = run([1, 4, 2, 5]);
  await done;
  assert.equal(worker.status.recordsWritten, 4n);
  assert.deepEqual(registry.subjectVersionCalls, ['orders-value', 'orders-key', 'orders-value']);
  assert.deepEqual(
    registry.compatibilityCalls.filter(([name]) => name === 'orders-value').map(([, version]) => version),
    [1, 2, 3, 4],
  );
});

test('a rejected future transition remains fatal when its record arrives later in the batch', async (t) => {
  for (const rejected of ['orders-key', 'orders-value']) {
    await t.test(rejected, async (t) => {
      const { run } = replayRegistry(t, {
        compatible: (subject, previous) => subject !== rejected || previous !== 3,
      });
      const { kafka, done } = run([1, 4]);
      await assert.rejects(done, { code: 'SCHEMA_EVOLUTION_REQUIRED', message: /rejected version 4/u });
      assert.deepEqual(kafka.commits, []);
    });
  }
});

test('stops an observed evolution when the registry rejects it', async (t) => {
  const old = {
    schema: '{"type":"object","properties":{"id":{"type":"integer"}}}',
    schemaType: 'JSON',
    id: 1,
    subject: 'orders-value',
    version: 1,
  };
  const latest = {
    schema:
      '{"type":"object","properties":{"id":{"type":"integer"},"note":{"type":["null","string"],"default":null}}}',
    schemaType: 'JSON',
    id: 2,
    subject: 'orders-value',
    version: 2,
  };
  const kafka = installKafka(t, {
    batches: [[record({ value: Buffer.concat([Buffer.from([0, 0, 0, 0, 2]), Buffer.from('{"id":2}')]) })]],
  });
  const registry = installRegistry(t, {
    latest,
    schemas: new Map([[2, latest]]),
    versions: new Map([[2, [{ subject: 'orders-value', version: 2 }]]]),
    subjects: new Map([['orders-value:1', old]]),
    compatible: false,
  });
  const materializer = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      wireFormat: { value: 'CONFLUENT' },
    }),
  );
  await assert.rejects(materializer.run(), {
    code: 'SCHEMA_EVOLUTION_REQUIRED',
    message: /Schema Registry rejected version 2/u,
  });
  assert.equal(registry.compatibilityCalls.length, 1);
  assert.equal(kafka.commits.length, 0);
});

test('checks historical schema versions and projects through a future incompatibility', async (t) => {
  const schemaResponse = (schema, id, version) => ({
    schema: JSON.stringify(schema),
    schemaType: 'JSON',
    id,
    subject: 'orders-value',
    version,
  });
  const frame = (id, value) =>
    Buffer.concat([Buffer.from([0, 0, 0, 0, id]), Buffer.from(JSON.stringify(value))]);

  const newerKafka = installKafka(t, {
    batches: [[record({ value: frame(2, { id: 2 }) })]],
  });
  const newerSchema = { type: 'object', properties: { id: { type: 'integer' } } };
  installRegistry(t, {
    latest: schemaResponse(newerSchema, 1, 1),
    schemas: new Map([[2, schemaResponse(newerSchema, 2, 2)]]),
    versions: new Map([[2, [{ subject: 'orders-value', version: 2 }]]]),
  });
  const newer = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      wireFormat: { value: 'CONFLUENT' },
    }),
  );
  await assert.rejects(newer.run(), {
    code: 'SCHEMA_EVOLUTION_REQUIRED',
    message: /is newer than subject/u,
  });
  assert.equal(newerKafka.disconnects, 1);

  t.mock.restoreAll();
  const oldSchema = { type: 'object', properties: { id: { type: 'integer' } } };
  const latestSchema = { type: 'object', properties: { id: { type: 'integer' }, note: { type: 'string' } } };
  const olderKafka = installKafka(t, {
    batches: [[record({ value: frame(1, { id: 1 }) })]],
  });
  installRegistry(t, {
    latest: schemaResponse(latestSchema, 3, 3),
    schemas: new Map([[1, schemaResponse(oldSchema, 1, 1)]]),
    versions: new Map([[1, [{ subject: 'orders-value', version: 1 }]]]),
    subjectVersions: new Map([['orders-value', [1, 3]]]),
  });
  const incomplete = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      wireFormat: { value: 'CONFLUENT' },
    }),
  );
  await assert.rejects(incomplete.run(), {
    code: 'SCHEMA_EVOLUTION_REQUIRED',
    message: /Cannot verify every schema version/u,
  });
  assert.equal(olderKafka.disconnects, 1);

  t.mock.restoreAll();
  const version1 = { type: 'object', properties: { id: { type: 'integer' } } };
  const version2 = {
    type: 'object',
    properties: { id: { type: 'integer' }, note: { type: 'string' } },
  };
  const version3 = {
    type: 'object',
    properties: { id: { type: 'integer' }, note: { type: 'integer' } },
  };
  const storage = memoryFileIO();
  const controller = new AbortController();
  const projectedKafka = installKafka(t, {
    controller,
    abortAfterCommits: 2,
    batches: [
      [record({ value: frame(2, { id: 2, note: 'current' }) })],
      [record({ offset: 1n, value: frame(1, { id: 1 }) })],
    ],
  });
  installRegistry(t, {
    latest: schemaResponse(version3, 3, 3),
    schemas: new Map([
      [1, schemaResponse(version1, 1, 1)],
      [2, schemaResponse(version2, 2, 2)],
    ]),
    versions: new Map([
      [1, [{ subject: 'orders-value', version: 1 }]],
      [2, [{ subject: 'orders-value', version: 2 }]],
    ]),
    subjects: new Map([
      ['orders-value:1', schemaResponse(version1, 1, 1)],
      ['orders-value:2', schemaResponse(version2, 2, 2)],
    ]),
    subjectVersions: new Map([['orders-value', [1, 2, 3]]]),
  });
  const projected = new TableflowMaterializer(
    baseConfig(storage.io, {
      wireFormat: { value: 'CONFLUENT' },
    }),
  );
  await projected.run({ signal: controller.signal });
  assert.equal(projected.status.recordsWritten, 2n);
  assert.equal(projectedKafka.commits.length, 2);
});

test('rejects a schema subject that changed format', async (t) => {
  const current = jsonLatest({ id: 2, version: 2 });
  const previous = {
    schema: JSON.stringify({ type: 'record', name: 'Order', fields: [{ name: 'id', type: 'long' }] }),
    schemaType: 'AVRO',
    id: 1,
    subject: 'orders-value',
    version: 1,
  };
  const kafka = installKafka(t, {
    batches: [[record({ value: Buffer.concat([Buffer.from([0, 0, 0, 0, 2]), Buffer.from('{"id":1}')]) })]],
  });
  installRegistry(t, {
    latest: current,
    schemas: new Map([[2, current]]),
    versions: new Map([[2, [{ subject: 'orders-value', version: 2 }]]]),
    subjects: new Map([['orders-value:1', previous]]),
  });
  const materializer = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      wireFormat: { value: 'CONFLUENT' },
    }),
  );
  await assert.rejects(materializer.run(), {
    code: 'SCHEMA_EVOLUTION_REQUIRED',
    message: /changed schema format/u,
  });
  assert.equal(kafka.commits.length, 0);
});

test('materializes an older record when a future Protobuf schema cannot be projected', async (t) => {
  const controller = new AbortController();
  const old = jsonLatest();
  const future = {
    schema: 'syntax = "proto3"; message Order { int64 id = 1; }',
    schemaType: 'PROTOBUF',
    id: 2,
    subject: 'orders-value',
    version: 2,
  };
  const kafka = installKafka(t, {
    controller,
    batches: [[record({ value: Buffer.concat([Buffer.from([0, 0, 0, 0, 1]), Buffer.from('{"id":1}')]) })]],
  });
  installRegistry(t, {
    latest: future,
    schemas: new Map([[1, old]]),
    versions: new Map([[1, [{ subject: 'orders-value', version: 1 }]]]),
    subjectVersions: new Map([['orders-value', [1, 2]]]),
  });
  const materializer = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      wireFormat: { value: 'CONFLUENT' },
    }),
  );
  await materializer.run({ signal: controller.signal });
  assert.equal(materializer.status.recordsWritten, 1n);
  assert.equal(kafka.commits.length, 1);
});

test('checks nested historical records against the current Iceberg schema', async (t) => {
  const { icebergSchemaForSources } = await import('../dist/schema/schema-mapping.js');
  const metadata = [
    'cflt_metadata_topic',
    'cflt_metadata_partition',
    'cflt_metadata_offset',
    'cflt_metadata_timestamp',
    'cflt_metadata_leader_epoch',
  ];
  const old = {
    type: 'object',
    properties: {
      id: { type: 'integer' },
      details: { type: 'object', properties: { code: { type: 'string' } }, required: ['code'] },
    },
    required: ['id', 'details'],
  };
  const latest = { ...old, properties: { ...old.properties, id: { type: 'string' } } };
  const response = (schema, id, version) => ({
    schema: JSON.stringify(schema),
    schemaType: 'JSON',
    id,
    subject: 'orders-value',
    version,
  });
  for (const mode of ['optional field', 'required field', 'changed type']) {
    await t.test(mode, async (t) => {
      const details = {
        type: 'object',
        properties: {
          code: { type: mode === 'changed type' ? 'integer' : 'string' },
          note: { type: 'string' },
        },
        required: mode === 'required field' ? ['code', 'note'] : ['code'],
      };
      const tableSchema = icebergSchemaForSources(
        undefined,
        {
          format: 'JSON',
          schema: { ...old, properties: { ...old.properties, details } },
        },
        metadata,
        true,
      );
      const table = icebergTable(tableSchema, {
        properties: {
          'tableflow.kafka.topic': 'orders',
          'tableflow.kafka.cluster.id': 'tableflow-test-cluster',
        },
      });
      mockCatalogConnect(t, RestCatalog, async () => ({
        async namespaceExists() {
          return true;
        },
        async tableExists() {
          return true;
        },
        async loadTable() {
          return table;
        },
      }));
      const controller = new AbortController();
      const kafka = installKafka(t, {
        controller,
        batches: [
          [
            record({
              value: Buffer.concat([
                Buffer.from([0, 0, 0, 0, 1]),
                Buffer.from('{"id":1,"details":{"code":"a"}}'),
              ]),
            }),
          ],
        ],
      });
      installRegistry(t, {
        latest: response(latest, 2, 2),
        schemas: new Map([[1, response(old, 1, 1)]]),
        versions: new Map([[1, [{ subject: 'orders-value', version: 1 }]]]),
        subjectVersions: new Map([['orders-value', [1, 2]]]),
      });
      const materializer = new TableflowMaterializer({
        ...icebergConfig(),
        wireFormat: { value: 'CONFLUENT' },
      });
      if (mode === 'optional field') {
        await materializer.run({ signal: controller.signal });
        assert.equal(kafka.commits.length, 1);
        assert.deepEqual(table.rows[0].details, { code: 'a', note: null });
      } else {
        await assert.rejects(materializer.run({ signal: controller.signal }), {
          code: 'SCHEMA_EVOLUTION_REQUIRED',
          message: /cannot be projected/u,
        });
        assert.equal(kafka.commits.length, 0);
      }
    });
  }
});

test('rejects historical records that cannot fill required current table fields', async (t) => {
  const { DeltaTableWriter } = await import('../dist/delta/delta-table.js');
  const { icebergSchemaForSources } = await import('../dist/schema/schema-mapping.js');
  const storage = memoryFileIO();
  const currentValueSchema = {
    type: 'object',
    properties: { id: { type: 'integer' }, required_field: { type: 'string' } },
    required: ['id', 'required_field'],
  };
  const currentTableSchema = icebergSchemaForSources(
    undefined,
    {
      format: 'JSON',
      schema: currentValueSchema,
    },
    [
      'cflt_metadata_topic',
      'cflt_metadata_partition',
      'cflt_metadata_offset',
      'cflt_metadata_timestamp',
      'cflt_metadata_leader_epoch',
    ],
    true,
  );
  await new DeltaTableWriter({
    location: tableLocation,
    fileIO: storage.io,
    appId: 'tableflow:orders:tableflow-test',
    sourceTopic: 'orders',
  }).ensureSchema(currentTableSchema);

  const version1 = { type: 'object', properties: { id: { type: 'integer' } }, required: ['id'] };
  const version2 = {
    type: 'object',
    properties: { id: { type: 'integer' }, required_field: { type: 'string' } },
    required: ['id', 'required_field'],
  };
  const response = (schema, id, version) => ({
    schema: JSON.stringify(schema),
    schemaType: 'JSON',
    id,
    subject: 'orders-value',
    version,
  });
  const frame = Buffer.concat([Buffer.from([0, 0, 0, 0, 1]), Buffer.from('{"id":1}')]);
  installKafka(t, { batches: [[record({ value: frame })]] });
  installRegistry(t, {
    latest: response(version2, 2, 2),
    schemas: new Map([[1, response(version1, 1, 1)]]),
    versions: new Map([[1, [{ subject: 'orders-value', version: 1 }]]]),
    subjects: new Map([['orders-value:2', response(version2, 2, 2)]]),
    subjectVersions: new Map([['orders-value', [1, 2]]]),
  });
  const materializer = new TableflowMaterializer(
    baseConfig(storage.io, {
      wireFormat: { value: 'CONFLUENT' },
    }),
  );
  await assert.rejects(materializer.run(), {
    code: 'SCHEMA_EVOLUTION_REQUIRED',
    message: /cannot be projected into the current table/u,
  });
});

test('keeps a historical record from dropping fields already in the table', async (t) => {
  const { DeltaTableWriter } = await import('../dist/delta/delta-table.js');
  const { icebergSchemaForSources } = await import('../dist/schema/schema-mapping.js');
  const storage = memoryFileIO();
  const old = {
    type: 'object',
    properties: {
      id: { type: 'integer' },
      details: { type: 'object', properties: { code: { type: 'string' } } },
    },
    required: ['id'],
  };
  const latest = { ...old, properties: { ...old.properties, note: { type: 'string' } } };
  const tableSchema = icebergSchemaForSources(
    undefined,
    {
      format: 'JSON',
      schema: {
        ...old,
        properties: {
          ...old.properties,
          details: {
            ...old.properties.details,
            properties: { ...old.properties.details.properties, extra: { type: 'string' } },
          },
        },
      },
    },
    [
      'cflt_metadata_topic',
      'cflt_metadata_partition',
      'cflt_metadata_offset',
      'cflt_metadata_timestamp',
      'cflt_metadata_leader_epoch',
    ],
    true,
  );
  await new DeltaTableWriter({
    location: tableLocation,
    fileIO: storage.io,
    appId: 'tableflow:orders:tableflow-test',
    sourceTopic: 'orders',
  }).ensureSchema(tableSchema);
  const response = (schema, id, version) => ({
    schema: JSON.stringify(schema),
    schemaType: 'JSON',
    id,
    subject: 'orders-value',
    version,
  });
  const kafka = installKafka(t, {
    batches: [[record({ value: Buffer.concat([Buffer.from([0, 0, 0, 0, 1]), Buffer.from('{"id":1}')]) })]],
  });
  installRegistry(t, {
    latest: response(latest, 2, 2),
    schemas: new Map([[1, response(old, 1, 1)]]),
    versions: new Map([[1, [{ subject: 'orders-value', version: 1 }]]]),
    subjectVersions: new Map([['orders-value', [1, 2]]]),
  });
  const materializer = new TableflowMaterializer(
    baseConfig(storage.io, {
      wireFormat: { value: 'CONFLUENT' },
    }),
  );
  await assert.rejects(materializer.run(), { code: 'SCHEMA_EVOLUTION_REQUIRED' });
  assert.equal(kafka.commits.length, 0);
});

test('expands namespaced Avro references in nested, array, and map fields', async (t) => {
  const storage = memoryFileIO();
  const controller = new AbortController();
  const rootSchema = JSON.stringify({
    type: 'record',
    name: 'Order',
    namespace: 'shop',
    fields: [
      { name: 'id', type: 'long' },
      { name: 'primary', type: 'Common' },
      { name: 'history', type: { type: 'array', items: 'Common' } },
      { name: 'byName', type: { type: 'map', values: 'Common' } },
    ],
  });
  const commonSchema = JSON.stringify({
    type: 'record',
    name: 'Common',
    namespace: 'shop',
    fields: [{ name: 'tag', type: 'string' }],
  });
  const conflictingSchema = JSON.stringify({
    type: 'record',
    name: 'Common',
    namespace: 'other',
    fields: [{ name: 'tag', type: 'string' }],
  });
  const references = [
    { name: 'common.proto', subject: 'common', version: 1 },
    { name: 'other.proto', subject: 'other', version: 1 },
  ];
  const latest = {
    schema: rootSchema,
    schemaType: 'AVRO',
    id: 5,
    subject: 'orders-value',
    version: 1,
    references,
  };
  const registry = installRegistry(t, {
    latest,
    schemas: new Map([[5, { ...latest }]]),
    versions: new Map([[5, [{ subject: 'orders-value', version: 1 }]]]),
    subjects: new Map([
      ['common:1', { schema: commonSchema, schemaType: 'AVRO', id: 6, references: [] }],
      ['other:1', { schema: conflictingSchema, schemaType: 'AVRO', id: 7, references: [] }],
    ]),
  });
  const datum = Buffer.from([14, 2, 120, 2, 2, 121, 0, 2, 2, 107, 2, 122, 0]);
  const value = Buffer.concat([Buffer.from([0, 0, 0, 0, 5]), datum]);
  installKafka(t, { controller, batches: [[record({ value })]] });
  const materializer = new TableflowMaterializer(
    baseConfig(storage.io, {
      wireFormat: { value: 'AUTO' },
    }),
  );
  await materializer.run({ signal: controller.signal });

  assert.equal(materializer.status.recordsWritten, 1n);
  assert.deepEqual(registry.subjectCalls, [
    ['common', 1],
    ['other', 1],
  ]);
});

test('loads nested JSON Schema references once and validates referenced properties', async (t) => {
  const storage = memoryFileIO();
  const controller = new AbortController();
  const rootSchema = {
    type: 'object',
    properties: {
      id: { type: 'integer' },
      profile: { $ref: 'common.json' },
    },
    required: ['id', 'profile'],
  };
  const commonSchema = {
    type: 'object',
    properties: {
      name: { type: 'string' },
      address: { $ref: 'address.json' },
    },
    required: ['name', 'address'],
  };
  const addressSchema = {
    type: 'object',
    properties: { city: { type: 'string' } },
    required: ['city'],
  };
  const kafka = installKafka(t, {
    controller,
    batches: [
      [
        record({
          value: Buffer.from(
            JSON.stringify({
              id: 1,
              profile: { name: 'User01', address: { city: 'City02' } },
            }),
          ),
        }),
      ],
    ],
  });
  const registry = installRegistry(t, {
    latest: jsonLatest({
      schema: JSON.stringify(rootSchema),
      references: [
        { name: 'common.json', subject: 'common', version: 1 },
        { name: 'common-alias.json', subject: 'common', version: 1 },
        { name: 'common.json', subject: 'common', version: 1 },
      ],
    }),
    subjects: new Map([
      [
        'common:1',
        {
          schema: JSON.stringify(commonSchema),
          schemaType: 'JSON',
          id: 2,
          subject: 'common',
          version: 1,
          references: [{ name: 'address.json', subject: 'address', version: 1 }],
        },
      ],
      [
        'address:1',
        {
          schema: JSON.stringify(addressSchema),
          schemaType: 'JSON',
          id: 3,
          subject: 'address',
          version: 1,
        },
      ],
    ]),
  });
  const materializer = new TableflowMaterializer(baseConfig(storage.io));
  await materializer.run({ signal: controller.signal });

  assert.equal(materializer.status.recordsWritten, 1n);
  assert.equal(kafka.commits.length, 1);
  assert.deepEqual(registry.subjectCalls, [
    ['common', 1],
    ['address', 1],
  ]);
});

test('rejects JSON Schema references with unsupported formats or invalid text', async (t) => {
  const reference = { name: 'common.json', subject: 'common', version: 1 };
  const cases = [
    { referenced: { schema: '{}', schemaType: 'AVRO', id: 2 }, code: 'SCHEMA_UNSUPPORTED' },
    { referenced: { schema: '{', schemaType: 'JSON', id: 2 }, code: 'SCHEMA_REGISTRY_INVALID' },
    { referenced: { schema: '1', schemaType: 'JSON', id: 2 }, code: 'SCHEMA_REGISTRY_INVALID' },
  ];
  for (const [index, item] of cases.entries()) {
    t.mock.restoreAll();
    installKafka(t, { batches: [[record()]] });
    installRegistry(t, {
      latest: jsonLatest({
        schema: JSON.stringify({ type: 'object', properties: { common: { $ref: 'common.json' } } }),
        references: [reference],
      }),
      subjects: new Map([['common:1', { subject: 'common', version: 1, id: 2, ...item.referenced }]]),
    });
    const materializer = new TableflowMaterializer(baseConfig(memoryFileIO().io));
    await assert.rejects(materializer.run(), { code: item.code }, `reference case ${index + 1}`);
  }
});

test('records invalid decimal scale and precision failures when configured to skip records', async (t) => {
  const controller = new AbortController();
  const decimalSchema = {
    type: 'object',
    properties: {
      id: { type: 'integer' },
      amount: {
        type: 'string',
        title: 'com.acme.Decimal',
        'connect.parameters': { precision: 4, scale: 2 },
      },
    },
    required: ['id', 'amount'],
  };
  const kafka = installKafka(t, {
    controller,
    batches: [
      [
        record({ offset: 0n, value: Buffer.from('{"id":1,"amount":"12.345"}') }),
        record({ offset: 1n, value: Buffer.from('{"id":2,"amount":"123.45"}') }),
      ],
    ],
  });
  installRegistry(t, { latest: jsonLatest({ schema: JSON.stringify(decimalSchema) }) });
  const materializer = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      table: { namespace: ['kafka'], format: 'DELTA', writeMode: 'APPEND', recordFailureStrategy: 'SKIP' },
    }),
  );
  await materializer.run({ signal: controller.signal });

  assert.equal(kafka.commits.length, 1);
  assert.equal(materializer.status.recordsSkipped, 2n);
  assert.match(materializer.status.lastSkippedRecord.error, /precision/u);
  assert.equal(materializer.status.lastSkippedRecord.offset, 1n);
});

test('rejects JSON values that do not fit their Iceberg physical types', async (t) => {
  const cases = [
    {
      name: 'int64 string value',
      field: { type: 'string', 'connect.type': 'int64' },
      value: JSON.stringify('7'),
      message: /not an exact integer/u,
    },
    {
      name: 'integer above the Iceberg long range',
      field: { type: 'integer' },
      value: '9223372036854775808',
      message: /outside the Iceberg 'long' range/u,
    },
    {
      name: 'time outside the day',
      field: { type: 'integer', title: 'com.acme.Time' },
      value: '86400000',
      message: /outside the Iceberg time-of-day range/u,
    },
    {
      name: 'string in a float32 field',
      field: { type: 'string', 'connect.type': 'float32' },
      value: JSON.stringify('not-a-number'),
      message: /not numeric for Iceberg type 'float'/u,
    },
    {
      name: 'number above the finite float32 range',
      field: { type: 'number', 'connect.type': 'float32' },
      value: '3.5e38',
      message: /exceeds the finite Iceberg 'float' range/u,
    },
    {
      name: 'array in a bytes field',
      field: { type: 'array', items: { type: 'integer' }, 'connect.type': 'bytes' },
      value: '[1,2]',
      message: /not binary for Iceberg type 'binary'/u,
    },
  ];

  for (const item of cases) {
    t.mock.restoreAll();
    const controller = new AbortController();
    const jsonSchemaForCase = {
      type: 'object',
      properties: { id: { type: 'integer' }, value: item.field },
      required: ['id', 'value'],
    };
    const kafka = installKafka(t, {
      controller,
      batches: [[record({ value: Buffer.from(`{"id":1,"value":${item.value}}`) })]],
    });
    installRegistry(t, { latest: jsonLatest({ schema: JSON.stringify(jsonSchemaForCase) }) });
    const materializer = new TableflowMaterializer(
      baseConfig(memoryFileIO().io, {
        table: {
          namespace: ['kafka'],
          format: 'DELTA',
          writeMode: 'APPEND',
          recordFailureStrategy: 'SKIP',
        },
      }),
    );
    await materializer.run({ signal: controller.signal });
    assert.equal(materializer.status.recordsSkipped, 1n, item.name);
    assert.match(materializer.status.lastSkippedRecord.error, item.message, item.name);
    assert.equal(kafka.commits.length, 1, item.name);
  }
});

test('coerces valid JSON logical types and nested values for Delta rows', async (t) => {
  const storage = memoryFileIO();
  const controller = new AbortController();
  const valueSchema = {
    type: 'object',
    properties: {
      id: { type: 'integer' },
      enabled: { type: 'boolean' },
      ratio: { type: 'number', 'connect.type': 'float32' },
      total: { type: 'number', 'connect.type': 'float64' },
      date: { type: 'string', format: 'date' },
      instant: { type: 'string', format: 'date-time' },
      clock: { type: 'integer', title: 'com.acme.Time' },
      amount: {
        type: 'string',
        title: 'com.acme.Decimal',
        'connect.parameters': { precision: 8, scale: 2 },
      },
      payload: { type: 'string', 'connect.type': 'bytes' },
      tags: { type: 'array', items: { type: 'string' } },
      counts: { type: 'object', additionalProperties: { type: 'integer' } },
    },
    required: [
      'id',
      'enabled',
      'ratio',
      'total',
      'date',
      'instant',
      'clock',
      'amount',
      'payload',
      'tags',
      'counts',
    ],
  };
  installKafka(t, {
    controller,
    batches: [
      [
        record({
          value: Buffer.from(
            JSON.stringify({
              id: 1,
              enabled: true,
              ratio: 1.25,
              total: 2.5,
              date: '2025-01-02',
              instant: '2025-01-02T03:04:05Z',
              clock: 12345,
              amount: '12.3000',
              payload: 'AQID',
              tags: ['a', 'b'],
              counts: { first: 2 },
            }),
          ),
        }),
      ],
    ],
  });
  installRegistry(t, { latest: jsonLatest({ schema: JSON.stringify(valueSchema) }) });
  const materializer = new TableflowMaterializer(baseConfig(storage.io));
  await materializer.run({ signal: controller.signal });

  const { DeltaTableWriter } = await import('../dist/delta/delta-table.js');
  const snapshot = await new DeltaTableWriter({
    location: tableLocation,
    fileIO: storage.io,
    appId: 'tableflow:orders:tableflow-test',
    sourceTopic: 'orders',
  }).load();
  assert.equal(snapshot.activeFiles.length, 1);
  assert.equal(materializer.status.recordsWritten, 1n);
  assert.equal(materializer.status.recordsSkipped, 0n);
  assert.ok(await storage.io.read(`${tableLocation}/${snapshot.activeFiles[0].path}`));
});

test('rejects invalid Avro reference schemas and reference formats', async (t) => {
  const reference = { name: 'common.proto', subject: 'common', version: 1 };
  const cases = [
    {
      response: {
        schema: '{"type":"record","name":"Order","fields":[]}',
        schemaType: 'AVRO',
        id: 5,
        references: [reference],
      },
      referenced: { schema: '{}', schemaType: 'JSON', id: 6 },
      code: 'SCHEMA_UNSUPPORTED',
    },
    {
      response: {
        schema: '{"type":"record","name":"Order","fields":[]}',
        schemaType: 'AVRO',
        id: 5,
        references: [reference],
      },
      referenced: { schema: '{', schemaType: 'AVRO', id: 6 },
      code: 'SCHEMA_REGISTRY_INVALID',
    },
    {
      response: {
        schema: '{"type":"record","name":"Order","fields":[]}',
        schemaType: 'AVRO',
        id: 5,
        references: [reference],
      },
      referenced: { schema: '[]', schemaType: 'AVRO', id: 6 },
      code: 'SCHEMA_UNSUPPORTED',
    },
    {
      response: { schema: '{', schemaType: 'AVRO', id: 5, references: [reference] },
      referenced: { schema: '{}', schemaType: 'AVRO', id: 6 },
      code: 'SCHEMA_REGISTRY_INVALID',
    },
  ];
  for (const [index, item] of cases.entries()) {
    await t.test(`rejects Avro reference case ${index + 1}`, async () => {
      const controller = new AbortController();
      const root = { ...item.response, subject: 'orders-value', version: 1 };
      installKafka(t, {
        controller,
        batches: [[record({ value: Buffer.from([0, 0, 0, 0, 5, 0]) })]],
      });
      installRegistry(t, {
        latest: root,
        schemas: new Map([[5, root]]),
        versions: new Map([[5, [{ subject: 'orders-value', version: 1 }]]]),
        subjects: new Map([['common:1', item.referenced]]),
      });
      const materializer = new TableflowMaterializer(
        baseConfig(memoryFileIO().io, {
          wireFormat: { value: 'AUTO' },
        }),
      );
      await assert.rejects(materializer.run({ signal: controller.signal }), { code: item.code });
    });
    t.mock.restoreAll();
  }
});

test('decodes framed Protobuf schemas with references and caches registry versions', async (t) => {
  const storage = memoryFileIO();
  const controller = new AbortController();
  const rootSchema =
    'syntax = "proto3"; package shop; import "common.proto"; message Order { int64 id = 1; Common common = 2; map<string, int32> counts = 3; }';
  const commonSchema = 'syntax = "proto3"; package shop; message Common { string tag = 1; }';
  const framed = Buffer.from([0, 0, 0, 0, 9, 0, 8, 1, 18, 3, 10, 1, 120, 26, 5, 10, 1, 97, 16, 7]);
  const kafka = installKafka(t, {
    controller,
    batches: [
      [
        record({ offset: 0n, value: framed, key: Buffer.from([0, 0, 0, 0, 8, 0, 10, 1, 120]) }),
        record({ offset: 1n, value: framed, key: Buffer.from([0, 0, 0, 0, 8, 0, 10, 1, 120]) }),
      ],
    ],
  });
  const registry = installRegistry(t, {
    schemas: new Map([
      [
        9,
        {
          schema: rootSchema,
          schemaType: 'PROTOBUF',
          references: [
            { name: 'common.proto', subject: 'common', version: 1 },
            { name: 'common.proto', subject: 'common', version: 1 },
          ],
        },
      ],
      [8, { schema: commonSchema, schemaType: 'PROTOBUF' }],
    ]),
    versions: new Map([
      [
        9,
        [
          { subject: 'orders-value', version: 2 },
          { subject: 'orders-value', version: 4 },
          { subject: 'orders-value', version: 3 },
        ],
      ],
      [8, [{ subject: 'orders-key', version: 1 }]],
    ]),
    subjects: new Map([
      [
        'common:1',
        {
          id: 8,
          subject: 'common',
          version: 1,
          schema: commonSchema,
          schemaType: 'PROTOBUF',
          references: [{ name: 'common.proto', subject: 'alias', version: 1 }],
        },
      ],
      [
        'alias:1',
        {
          id: 8,
          subject: 'alias',
          version: 1,
          schema: commonSchema,
          schemaType: 'PROTOBUF',
        },
      ],
      [
        'orders-value:3',
        {
          id: 9,
          subject: 'orders-value',
          version: 3,
          schema: rootSchema,
          schemaType: 'PROTOBUF',
          references: [
            { name: 'common.proto', subject: 'common', version: 1 },
            { name: 'common.proto', subject: 'common', version: 1 },
          ],
        },
      ],
    ]),
    latest: (subject) =>
      subject === 'orders-value'
        ? { schema: rootSchema, schemaType: 'PROTOBUF', id: 9, subject, version: 4 }
        : jsonLatest({ subject }),
  });
  const materializer = new TableflowMaterializer(
    baseConfig(storage.io, {
      wireFormat: { value: 'AUTO' },
    }),
  );
  await materializer.run({ signal: controller.signal });
  assert.equal(kafka.commits.length, 1);
  assert.deepEqual(registry.schemaCalls, [9, 8]);
  assert.deepEqual(registry.versionCalls, [9, 8]);
  assert.deepEqual(registry.subjectCalls, [
    ['common', 1],
    ['alias', 1],
    ['orders-value', 3],
  ]);
  assert.equal(materializer.status.recordsWritten, 2n);
});

test('runs Delta UPSERTs, keeps the latest duplicate key, and deletes tombstones', async (t) => {
  const storage = memoryFileIO();
  const controller = new AbortController();
  const kafka = installKafka(t, {
    controller,
    abortAfterCommits: 2,
    batches: [
      [
        record({ offset: 0n, value: Buffer.from('{"id":1,"name":"old"}') }),
        record({ offset: 1n, value: Buffer.from('{"id":1,"name":"new"}') }),
      ],
      [record({ offset: 2n, value: null })],
    ],
  });
  installRegistry(t);
  const materializer = new TableflowMaterializer(
    baseConfig(storage.io, {
      table: { namespace: ['kafka'], format: 'DELTA', writeMode: 'UPSERT', batch: { maxWaitMs: 0 } },
    }),
  );
  await materializer.run({ signal: controller.signal });
  assert.equal(kafka.commits.length, 2);
  assert.equal(materializer.status.recordsWritten, 1n);
  assert.equal(materializer.status.tombstonesDeleted, 1n);
  assert.equal(materializer.status.state, 'stopped');
});

test('rejects an UPSERT value record without a Kafka key', async (t) => {
  const kafka = installKafka(t, { batches: [[record({ key: null })]] });
  installRegistry(t);
  const materializer = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      table: { namespace: ['kafka'], format: 'DELTA', writeMode: 'UPSERT' },
    }),
  );
  await assert.rejects(materializer.run(), {
    code: 'KAFKA_RECORD_INVALID',
    message: /topic 'orders' partition 0 offset 0: UPSERT records require a Kafka key/u,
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
  assert.equal(preabortedKafka.closes, 0);
  assert.equal(preabortedKafka.disconnects, 1);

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
    batches: [[record()]],
    commitError: new Error('commit failure'),
  });
  installRegistry(t);
  const commitFailure = new TableflowMaterializer(baseConfig(memoryFileIO().io));
  await assert.rejects(commitFailure.run(), /commit failure/u);
  assert.equal(commitFailure.status.state, 'failed');
  assert.equal(commitFailure.status.recordsWritten, 1n);
  assert.equal(commitKafka.closes, 1);

  const invalidKafka = installKafka(t, { batches: [[record({ key: null, value: null })]] });
  const invalidRecord = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      table: { namespace: ['kafka'], format: 'DELTA', writeMode: 'UPSERT' },
    }),
  );
  await assert.rejects(invalidRecord.run(), { code: 'KAFKA_RECORD_INVALID' });
  assert.equal(invalidRecord.status.state, 'failed');
  assert.match(
    invalidRecord.status.lastError,
    /topic 'orders' partition 0 offset 0: UPSERT tombstones require a Kafka key/u,
  );
  assert.equal(invalidKafka.disconnects, 1);
});

test('preserves a materialization failure that arrives after an abort signal', async (t) => {
  const controller = new AbortController();
  const failure = new Error('record processing failed');
  installKafka(t, {
    onPoll() {
      controller.abort(new Error('stop requested'));
      throw failure;
    },
  });
  installRegistry(t);
  const materializer = new TableflowMaterializer(baseConfig(memoryFileIO().io));
  await assert.rejects(materializer.run({ signal: controller.signal }), (error) => error === failure);
  assert.equal(materializer.status.state, 'failed');
  assert.strictEqual(materializer.status.lastErrorCause, failure);
});

test('rejects an unavailable decoded value and preserves frozen errors during close', async (t) => {
  const { SourceSchemas } = await import('../dist/schema/source-schemas.js');
  installKafka(t, { batches: [[record()]] });
  t.mock.method(SourceSchemas.prototype, 'decode', async () => undefined);
  const materializer = new TableflowMaterializer(baseConfig(memoryFileIO().io));
  await assert.rejects(materializer.run(), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /Kafka value schema cannot be materialized/u,
  });

  t.mock.restoreAll();
  const failure = Object.freeze(new Error('poll failed'));
  installKafka(t, { pollError: failure, closeError: new Error('close failed') });
  const closing = new TableflowMaterializer(baseConfig(memoryFileIO().io));
  await assert.rejects(closing.run(), (error) => error === failure);
  assert.equal(closing.status.state, 'failed');
});

test('handles Kafka identity races, custom rebalance callbacks, and close failures', async (t) => {
  const clusterFailure = new Error('cluster lookup failed');
  const failedClusterKafka = installKafka(t, { describeError: clusterFailure });
  const failedCluster = new TableflowMaterializer(baseConfig(memoryFileIO().io));
  await assert.rejects(failedCluster.run(), {
    code: 'MATERIALIZATION_FAILED',
    message: /Could not identify the Kafka cluster/u,
  });
  assert.equal(failedCluster.status.state, 'failed');
  assert.equal(failedClusterKafka.disconnects, 1);

  t.mock.restoreAll();
  const emptyClusterKafka = installKafka(t, { clusterId: '  ' });
  const emptyCluster = new TableflowMaterializer(baseConfig(memoryFileIO().io));
  await assert.rejects(emptyCluster.run(), { code: 'MATERIALIZATION_FAILED', message: /empty cluster ID/u });
  assert.equal(emptyClusterKafka.disconnects, 1);

  t.mock.restoreAll();
  const controller = new AbortController();
  let resolveCluster;
  const delayedCluster = new Promise((resolve) => {
    resolveCluster = resolve;
  });
  const abortReason = new Error('cancel cluster discovery');
  const abortedKafka = installKafka(t, { describeCluster: () => delayedCluster });
  const aborted = new TableflowMaterializer(baseConfig(memoryFileIO().io));
  const run = aborted.run({ signal: controller.signal });
  await new Promise((resolve) => setImmediate(resolve));
  controller.abort(abortReason);
  await run;
  resolveCluster({ clusterId: 'tableflow-test-cluster' });
  assert.equal(aborted.status.state, 'stopped');
  assert.equal(abortedKafka.disconnects, 1);

  t.mock.restoreAll();
  const events = [];
  const listener = {
    onPartitionsAssigned(partitions) {
      events.push(['assigned', this === listener, partitions]);
    },
    onPartitionsRevoked(partitions) {
      events.push(['revoked', this === listener, partitions]);
    },
    onPartitionsLost(partitions) {
      events.push(['lost', this === listener, partitions]);
    },
  };
  const consumerController = new AbortController();
  const consumerKafka = installKafka(t, { controller: consumerController, batches: [[record()]] });
  installRegistry(t);
  const consumerMaterializer = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      kafka: {
        brokers: ['localhost:9092'],
        topic: 'orders',
        groupId: 'tableflow-test',
        autoOffsetReset: 'latest',
      },
      consumer: { isolationLevel: 'read_uncommitted', rebalanceListener: listener },
    }),
  );
  await consumerMaterializer.run({ signal: consumerController.signal });
  const partitions = [{ topic: 'orders', partition: 3 }];
  await consumerKafka.options.rebalanceListener.onPartitionsRevoked(partitions);
  await consumerKafka.options.rebalanceListener.onPartitionsLost(partitions);
  await consumerKafka.options.rebalanceListener.onPartitionsAssigned([
    { topic: 'unrelated', partition: 0 },
    { topic: 'orders', partition: 0 },
  ]);
  assert.equal(consumerKafka.options.autoOffsetReset, 'latest');
  assert.equal(consumerKafka.options.isolationLevel, 'read_uncommitted');
  assert.deepEqual(
    events.map(([event, bound]) => [event, bound]),
    [
      ['assigned', true],
      ['revoked', true],
      ['lost', true],
      ['assigned', true],
    ],
  );
  assert.deepEqual(consumerKafka.seeks, [{ partition: { topic: 'orders', partition: 0 }, offset: 1n }]);

  t.mock.restoreAll();
  const closeError = new Error('consumer close failed');
  const closeController = new AbortController();
  const closeKafka = installKafka(t, { controller: closeController, batches: [[record()]], closeError });
  installRegistry(t);
  const closeFailure = new TableflowMaterializer(baseConfig(memoryFileIO().io));
  await assert.rejects(closeFailure.run({ signal: closeController.signal }), (error) => error === closeError);
  assert.equal(closeFailure.status.state, 'failed');
  assert.equal(closeFailure.status.lastError, closeError.message);
  assert.equal(closeKafka.disconnects, 1);

  t.mock.restoreAll();
  const runError = new Error('poll still failed');
  const secondaryCloseError = new Error('close also failed');
  const combinedKafka = installKafka(t, { pollError: runError, closeError: secondaryCloseError });
  const combined = new TableflowMaterializer(baseConfig(memoryFileIO().io));
  await assert.rejects(combined.run(), (error) => error === runError);
  assert.equal(runError.closeError, secondaryCloseError);
  assert.equal(combined.status.lastError, runError.message);
  assert.equal(combinedKafka.disconnects, 1);
});

test('seeks reset partitions to zero and rejects records older than the Delta checkpoint', async (t) => {
  const storage = memoryFileIO();
  const { DeltaTableWriter } = await import('../dist/delta/delta-table.js');
  const { icebergSchemaForSources } = await import('../dist/schema/schema-mapping.js');
  const initialSchema = icebergSchemaForSources(
    undefined,
    {
      format: 'JSON',
      schema: jsonSchema,
    },
    [
      'cflt_metadata_topic',
      'cflt_metadata_partition',
      'cflt_metadata_offset',
      'cflt_metadata_timestamp',
      'cflt_metadata_leader_epoch',
    ],
    true,
  );
  const table = new DeltaTableWriter({
    location: tableLocation,
    fileIO: storage.io,
    appId: 'tests:orders',
    sourceTopic: 'orders',
  });
  await table.ensureSchema(initialSchema);

  const controller = new AbortController();
  const kafka = installKafka(t, { controller, batches: [[record({ offset: 5n })]] });
  installRegistry(t);
  const materializer = new TableflowMaterializer(baseConfig(storage.io));
  await materializer.run({ signal: controller.signal });
  assert.deepEqual(kafka.seeks, [{ partition: { topic: 'orders', partition: 0 }, offset: 0n }]);

  t.mock.restoreAll();
  const staleKafka = installKafka(t, { onPoll: () => [record({ offset: 0n })] });
  const stale = new TableflowMaterializer(baseConfig(storage.io));
  await assert.rejects(stale.run(), {
    code: 'MATERIALIZATION_FAILED',
    message: /before the table checkpoint 6/u,
  });
  assert.equal(stale.status.state, 'failed');
  assert.equal(staleKafka.commits.length, 0);
});

test('restores assigned partitions when the Delta checkpoint is rewound', async (t) => {
  const { DeltaTableWriter } = await import('../dist/delta/delta-table.js');
  const { icebergSchemaForSources } = await import('../dist/schema/schema-mapping.js');
  const storage = memoryFileIO();
  const schema = icebergSchemaForSources(
    undefined,
    { format: 'JSON', schema: jsonSchema },
    [
      'cflt_metadata_topic',
      'cflt_metadata_partition',
      'cflt_metadata_offset',
      'cflt_metadata_timestamp',
      'cflt_metadata_leader_epoch',
    ],
    true,
  );
  const writer = new DeltaTableWriter({
    location: tableLocation,
    fileIO: storage.io,
    appId: 'tableflow:orders:tableflow-test',
    sourceTopic: 'orders',
  });
  await writer.ensureSchema(schema);
  const offsets = (nextOffset) => new Map([['orders\u00000', { topic: 'orders', partition: 0, nextOffset }]]);
  await writer.append([], offsets(5n));
  const controller = new AbortController();
  const kafka = installKafka(t, {
    controller,
    onPoll(count) {
      if (count === 1) {
        const initial = lineActions(storage.files, 0).find((action) => action.metaData).metaData;
        initial.configuration['tableflow.kafka.offsets'] =
          '[{"topic":"orders","partition":0,"nextOffset":"2"}]';
        storage.files.set(
          `${tableLocation}/_delta_log/00000000000000000002.json`,
          Buffer.from(JSON.stringify({ metaData: initial }) + '\n'),
        );
        return [record({ offset: 5n })];
      }
      return [record({ offset: 2n })];
    },
  });
  installRegistry(t);
  const materializer = new TableflowMaterializer(baseConfig(storage.io));
  await materializer.run({ signal: controller.signal });
  assert.deepEqual(
    kafka.seeks.map(({ offset }) => offset),
    [5n, 2n],
  );
  assert.equal(kafka.commits.length, 1);
  assert.equal(kafka.commits[0][0].offset, 3n);
  assert.equal(materializer.status.recordsWritten, 1n);
});

test('handles empty polls, empty batches, tombstone-only inputs, and key schemas', async (t) => {
  const emptyController = new AbortController();
  const emptyKafka = installKafka(t, {
    controller: emptyController,
    onPoll: (count) => {
      emptyController.abort();
      return count === 1 ? [] : [];
    },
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
  const upsert = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      table: { namespace: ['kafka'], format: 'DELTA', writeMode: 'UPSERT', batch: { maxWaitMs: 0 } },
    }),
  );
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
  installRegistry(t, {
    latest: (subject) => {
      latestCalls.push(subject);
      return subject === 'custom-key'
        ? {
            schema: JSON.stringify({ type: 'object', properties: { key_id: { type: 'string' } } }),
            schemaType: 'JSON',
            id: 2,
            subject,
            version: 1,
          }
        : jsonLatest({ subject });
    },
  });
  const keyMaterializer = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      schemaSubjects: { key: 'custom-key', value: 'custom-value' },
      wireFormat: { key: 'RAW', value: 'RAW' },
    }),
  );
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
  installRegistry(t, {
    latest: (subject) => {
      latestCalls.push(subject);
      return subject === 'orders-key'
        ? { schema: JSON.stringify({ type: 'integer' }), schemaType: 'JSON', id: 2, subject, version: 1 }
        : jsonLatest({ subject });
    },
  });
  const materializer = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      schemaSubjects: { key: 'orders-key', value: 'orders-value' },
      wireFormat: { key: 'RAW', value: 'RAW' },
    }),
  );
  await materializer.run({ signal: controller.signal });
  assert.deepEqual(latestCalls, ['orders-value', 'orders-key']);
  assert.equal(kafka.commits.length, 1);
  assert.equal(materializer.status.recordsWritten, 1n);
});

test('projects a record key from a nullable JSON object schema', async (t) => {
  const controller = new AbortController();
  const storage = memoryFileIO();
  installKafka(t, {
    controller,
    batches: [[record({ key: Buffer.from('{"key_id":"abc"}') })]],
  });
  installRegistry(t, {
    latest: (subject) =>
      subject === 'orders-key'
        ? {
            schema: JSON.stringify({ type: ['object', 'null'], properties: { key_id: { type: 'string' } } }),
            schemaType: 'JSON',
            id: 2,
            subject,
            version: 1,
          }
        : jsonLatest({ subject }),
  });
  const materializer = new TableflowMaterializer(
    baseConfig(storage.io, {
      wireFormat: { key: 'RAW', value: 'RAW' },
    }),
  );
  await materializer.run({ signal: controller.signal });
  assert.equal(materializer.status.recordsWritten, 1n);
  const metadata = lineActions(storage.files, 0).find((action) => action.metaData).metaData;
  const key = JSON.parse(metadata.schemaString).fields.find((field) => field.name === 'key_id');
  assert.equal(key.type, 'string');
  assert.equal(key.nullable, true);
});

test('ignores a scalar Avro key schema while materializing the value record', async (t) => {
  const controller = new AbortController();
  const kafka = installKafka(t, {
    controller,
    batches: [[record({ key: Buffer.from([0, 0, 0, 0, 2, 0]) })]],
  });
  installRegistry(t, {
    schemas: new Map([[2, { schema: JSON.stringify('string'), schemaType: 'AVRO', id: 2 }]]),
    versions: new Map([[2, [{ subject: 'orders-key', version: 1 }]]]),
  });
  const materializer = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      wireFormat: { key: 'AUTO', value: 'RAW' },
    }),
  );
  await materializer.run({ signal: controller.signal });
  assert.equal(kafka.commits.length, 1);
  assert.equal(materializer.status.recordsWritten, 1n);
});

test('materializes a nullable Avro record with its wire branch index', async (t) => {
  const controller = new AbortController();
  const kafka = installKafka(t, {
    controller,
    batches: [[record({ value: Buffer.from([0, 0, 0, 0, 2, 2, 84]) })]],
  });
  const schema = JSON.stringify([
    'null',
    { type: 'record', name: 'Order', fields: [{ name: 'id', type: 'long' }] },
  ]);
  installRegistry(t, {
    schemas: new Map([[2, { schema, schemaType: 'AVRO', id: 2 }]]),
    versions: new Map([[2, [{ subject: 'orders-value', version: 1 }]]]),
  });
  const materializer = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, { wireFormat: { value: 'AUTO' } }),
  );
  await materializer.run({ signal: controller.signal });
  assert.equal(kafka.commits.length, 1);
  assert.equal(materializer.status.recordsWritten, 1n);
});

test('rejects a scalar Avro value schema', async (t) => {
  const kafka = installKafka(t, {
    batches: [[record({ value: Buffer.from([0, 0, 0, 0, 2, 0]) })]],
  });
  installRegistry(t, {
    schemas: new Map([[2, { schema: JSON.stringify('string'), schemaType: 'AVRO', id: 2 }]]),
    versions: new Map([[2, [{ subject: 'orders-value', version: 1 }]]]),
  });
  const materializer = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      wireFormat: { value: 'AUTO' },
    }),
  );
  await assert.rejects(materializer.run(), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /Avro record/u,
  });
  assert.equal(kafka.disconnects, 1);
});

test('ignores a Protobuf wrapper key when materializing a record value', async (t) => {
  const controller = new AbortController();
  const kafka = installKafka(t, {
    controller,
    batches: [[record({ key: Buffer.from([0, 0, 0, 0, 2, 0, 8, 7]) })]],
  });
  installRegistry(t, {
    schemas: new Map([
      [
        2,
        {
          schema: 'syntax = "proto3"; package google.protobuf; message Int32Value { int32 value = 1; }',
          schemaType: 'PROTOBUF',
          id: 2,
        },
      ],
    ]),
    versions: new Map([[2, [{ subject: 'orders-key', version: 1 }]]]),
  });
  const materializer = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      wireFormat: { key: 'AUTO', value: 'RAW' },
    }),
  );
  await materializer.run({ signal: controller.signal });
  assert.equal(kafka.commits.length, 1);
  assert.equal(materializer.status.recordsWritten, 1n);
});

test('rejects a Protobuf scalar wrapper as a table value', async (t) => {
  const kafka = installKafka(t, {
    batches: [[record({ value: Buffer.from([0, 0, 0, 0, 1, 0, 8, 7]) })]],
  });
  const wrapper = {
    schema: 'syntax = "proto3"; package google.protobuf; message Int32Value { int32 value = 1; }',
    schemaType: 'PROTOBUF',
    id: 1,
    subject: 'orders-value',
    version: 1,
  };
  installRegistry(t, {
    latest: wrapper,
    schemas: new Map([[1, wrapper]]),
    versions: new Map([[1, [{ subject: 'orders-value', version: 1 }]]]),
  });
  const materializer = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      wireFormat: { value: 'CONFLUENT' },
    }),
  );
  await assert.rejects(materializer.run(), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /unsupported root type/u,
  });
  assert.equal(kafka.commits.length, 0);
});

test('projects records across equivalent nullable JSON roots and a new optional field', async (t) => {
  const controller = new AbortController();
  const kafka = installKafka(t, {
    controller,
    abortAfterCommits: 2,
    batches: [
      [record()],
      [
        record({ offset: 1n, value: Buffer.from('{"id":2,"amount":0e+12}') }),
        record({ offset: 2n, value: Buffer.from('{"id":3,"amount":null}') }),
      ],
    ],
  });
  const id = { type: 'integer' };
  const amount = { description: 'Order total', anyOf: [{ type: 'number' }, { type: 'null' }] };
  const schemas = [
    { type: ['null', 'object'], properties: { id }, required: ['id'] },
    {
      title: 'Order',
      oneOf: [{ type: 'null' }, { type: 'object', properties: { id, amount }, required: ['id', 'amount'] }],
    },
  ];
  installRegistry(t, {
    latest: (_, version) =>
      jsonLatest({ schema: JSON.stringify(schemas[version - 1]), version, id: version }),
  });
  const storage = memoryFileIO();
  const materializer = new TableflowMaterializer(baseConfig(storage.io));
  await materializer.run({ signal: controller.signal });
  assert.equal(materializer.status.recordsWritten, 3n);
  assert.deepEqual(
    kafka.commits.map(([commit]) => commit.offset),
    [1n, 3n],
  );
  const metadata = lineActions(storage.files, 2).find((action) => action.metaData).metaData;
  const fields = JSON.parse(metadata.schemaString).fields;
  assert.equal(fields.find((field) => field.name === 'id').nullable, false);
  assert.equal(fields.find((field) => field.name === 'amount').nullable, true);
  assert.equal(kafka.disconnects, 1);
});

test('rejects incompatible JSON and Protobuf schemas during materialization', async (t) => {
  for (const [schemaText, expected] of [
    ['{', 'SCHEMA_REGISTRY_INVALID'],
    ['[]', 'SCHEMA_UNSUPPORTED'],
  ]) {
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
    code: 'KAFKA_RECORD_INVALID',
    message: /Kafka JSON at '\/' must be object/u,
  });
  assert.equal(invalidValueKafka.disconnects, 1);
  t.mock.restoreAll();

  const missingVersionKafka = installKafka(t, {
    batches: [
      [
        record({
          value: Buffer.concat([Buffer.from([0, 0, 0, 0, 1]), Buffer.from('{"id":1}')]),
        }),
      ],
    ],
  });
  installRegistry(t, {
    schemas: new Map([
      [
        1,
        {
          schema: JSON.stringify(jsonSchema),
          schemaType: 'JSON',
        },
      ],
    ]),
  });
  const missingVersion = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      wireFormat: { value: 'AUTO' },
    }),
  );
  await assert.rejects(missingVersion.run(), {
    code: 'SCHEMA_REGISTRY_INVALID',
    message: /not registered under subject/u,
  });
  assert.equal(missingVersionKafka.disconnects, 1);
  t.mock.restoreAll();

  const controller = new AbortController();
  const kafka = installKafka(t, {
    controller,
    batches: [[record({ value: Buffer.from([0, 0, 0, 0, 4, 0, 8, 1]) })]],
  });
  installRegistry(t, {
    schemas: new Map([
      [
        4,
        {
          schema: 'syntax = "proto3"; package p; import "ref.proto"; message Order { Ref ref = 1; }',
          schemaType: 'PROTOBUF',
          references: [{ name: 'ref.proto', subject: 'ref', version: 1 }],
        },
      ],
    ]),
    versions: new Map([[4, [{ subject: 'orders-value', version: 1 }]]]),
    subjects: new Map([
      [
        'ref:1',
        {
          id: 5,
          subject: 'ref',
          version: 1,
          schemaType: 'JSON',
          schema: '{"type":"object"}',
        },
      ],
    ]),
  });
  const materializer = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      wireFormat: { value: 'CONFLUENT' },
    }),
  );
  await assert.rejects(materializer.run({ signal: controller.signal }), { code: 'SCHEMA_UNSUPPORTED' });
  assert.equal(kafka.disconnects, 1);
});

test('rejects malformed nested records, arrays, maps, and missing required values', async (t) => {
  const cases = [
    {
      schema: {
        type: 'object',
        properties: { person: { type: 'object', properties: { name: { type: 'string' } } } },
      },
      value: { person: 'not-an-object' },
      message: /Kafka JSON.*must be object/u,
    },
    {
      schema: {
        type: 'object',
        properties: {
          person: { type: 'object', properties: { name: { type: 'string' } }, required: ['name'] },
        },
      },
      value: { person: {} },
      message: /Kafka JSON.*must have required property 'name'/u,
    },
    {
      schema: { type: 'object', properties: { items: { type: 'array', items: { type: 'integer' } } } },
      value: { items: 'not-an-array' },
      message: /Kafka JSON.*must be array/u,
    },
    {
      schema: {
        type: 'object',
        properties: { attributes: { type: 'object', additionalProperties: { type: 'integer' } } },
      },
      value: { attributes: 'not-a-map' },
      message: /Kafka JSON.*must be object/u,
    },
    {
      schema: { type: 'object', properties: { id: { type: 'integer' } }, required: ['id'] },
      value: {},
      message: /Kafka JSON.*must have required property 'id'/u,
    },
  ];
  for (const item of cases) {
    const kafka = installKafka(t, {
      batches: [[record({ value: Buffer.from(JSON.stringify(item.value)) })]],
    });
    installRegistry(t, { latest: jsonLatest({ schema: JSON.stringify(item.schema) }) });
    const materializer = new TableflowMaterializer(baseConfig(memoryFileIO().io));
    await assert.rejects(materializer.run(), { code: 'KAFKA_RECORD_INVALID', message: item.message });
    assert.equal(materializer.status.state, 'failed');
    assert.equal(kafka.disconnects, 1);
    t.mock.restoreAll();
  }
});

function icebergTable(initialSchema, { properties = {}, snapshots = [], currentSnapshotId } = {}) {
  const recordSnapshot = (options) => {
    const previous = table.metadata.snapshots ?? [];
    const previousId = Math.max(-1, ...previous.map((snapshot) => Number(snapshot['snapshot-id'])));
    const id = Math.max(previousId, Number(table.metadata['current-snapshot-id'] ?? -1)) + 1;
    table.metadata.snapshots = [
      ...previous,
      {
        'snapshot-id': id,
        summary: options?.snapshotSummary ?? {},
      },
    ];
    table.metadata['current-snapshot-id'] = id;
  };
  const table = {
    schema: initialSchema,
    metadata: {
      snapshots,
      ...(currentSnapshotId !== undefined && { 'current-snapshot-id': currentSnapshotId }),
    },
    properties: () => properties,
    append: async (rows, options) => {
      table.rows.push(...rows);
      table.appends.push({ rows, options });
      recordSnapshot(options);
      return table;
    },
    mergeInto: async (rows, options) => {
      table.rows.push(...rows);
      table.merges.push({ rows, options });
      recordSnapshot(options);
      return table;
    },
    deleteEqual: async (_keys, rows, options) => {
      table.deleted.push(...rows);
      table.deletes.push({ rows, options });
      recordSnapshot(options);
      return table;
    },
    updateProperties: async (values) => {
      Object.assign(properties, values);
      return table;
    },
    updateSchema: async (update) => {
      const operations = {
        unionByNameWith: (next) => {
          table.schema = next;
          return operations;
        },
      };
      update(operations);
      return table;
    },
    rows: [],
    appends: [],
    deleted: [],
    merges: [],
    deletes: [],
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
    table: {
      namespace: ['kafka'],
      name: 'orders',
      format: 'ICEBERG',
      writeMode: 'UPSERT',
      batch: { maxWaitMs: 0 },
    },
  };
}

test('writes decimal values to Iceberg schemas returned with spaces', async (t) => {
  const { icebergSchemaForSources } = await import('../dist/schema/schema-mapping.js');
  const avro = {
    type: 'record',
    name: 'Payment',
    fields: [
      { name: 'id', type: 'int' },
      { name: 'amount', type: { type: 'bytes', logicalType: 'decimal', precision: 20, scale: 0 } },
    ],
  };
  const schema = structuredClone(
    icebergSchemaForSources(
      undefined,
      { format: 'AVRO', schema: avro },
      [
        'cflt_metadata_topic',
        'cflt_metadata_partition',
        'cflt_metadata_offset',
        'cflt_metadata_timestamp',
        'cflt_metadata_leader_epoch',
      ],
      true,
    ),
  );
  schema.fields.find((field) => field.name === 'amount').type = 'decimal(20, 0)';
  const table = icebergTable(schema, { properties: { 'tableflow.kafka.topic': 'orders' } });
  table.updateSchema = async () => {
    throw new Error('Equivalent schemas must not evolve');
  };
  mockCatalogConnect(t, RestCatalog, async () => ({
    async namespaceExists() {
      return true;
    },
    async tableExists() {
      return true;
    },
    async loadTable() {
      return table;
    },
  }));
  const controller = new AbortController();
  installKafka(t, {
    controller,
    batches: [[record({ value: Uint8Array.from([2, 18, 0, ...Array(8).fill(255)]) })]],
  });
  installRegistry(t, { latest: jsonLatest({ schemaType: 'AVRO', schema: JSON.stringify(avro) }) });
  await new TableflowMaterializer(icebergConfig()).run({ signal: controller.signal });
  assert.equal(table.rows[0].amount, '18446744073709551615');
});

test('skips unpaired surrogates before writing and preserves valid Unicode', async (t) => {
  for (const format of ['ICEBERG', 'DELTA']) {
    await t.test(format, async (t) => {
      const controller = new AbortController();
      const kafka = installKafka(t, {
        controller,
        batches: [
          [
            record({
              offset: 0n,
              value: Buffer.from(JSON.stringify({ id: 1, name: String.fromCharCode(0xd800) })),
            }),
            record({ offset: 1n, value: Buffer.from(JSON.stringify({ id: 2, name: 'héllo 😀' })) }),
          ],
        ],
      });
      installRegistry(t);
      const storage = memoryFileIO();
      const table = icebergTable(defineSchema([{ name: 'id', type: 'long', required: false }]));
      if (format === 'ICEBERG') {
        mockCatalogConnect(t, RestCatalog, async () => ({
          async namespaceExists() {
            return true;
          },
          async tableExists() {
            return false;
          },
          async createTable(_id, schema) {
            table.schema = schema;
            return table;
          },
        }));
      }
      const config = format === 'ICEBERG' ? icebergConfig() : baseConfig(storage.io);
      config.table = { ...config.table, recordFailureStrategy: 'SKIP' };
      const materializer = new TableflowMaterializer(config);
      await materializer.run({ signal: controller.signal });
      assert.equal(materializer.status.recordsSkipped, 1n);
      assert.equal(materializer.status.recordsWritten, 1n);
      assert.match(materializer.status.lastSkippedRecord.error, /unpaired Unicode surrogate/u);
      assert.equal(kafka.commits[0][0].offset, 2n);
      if (format === 'ICEBERG') assert.equal(table.rows[0].name, 'héllo 😀');
    });
  }
});

test('includes Kafka coordinates in invalid record failures', async (t) => {
  installKafka(t, {
    batches: [[record({ partition: 4, offset: 27n, value: Uint8Array.of(255) })]],
  });
  installRegistry(t);
  const materializer = new TableflowMaterializer(baseConfig(memoryFileIO().io));
  await assert.rejects(materializer.run(), {
    code: 'KAFKA_RECORD_INVALID',
    message: /topic 'orders' partition 4 offset 27: Kafka JSON is not valid UTF-8/u,
  });
});

test('skips only confirmed missing schema IDs and keeps registry failures visible', async (t) => {
  const frame = (id) => Uint8Array.from([0, 0, 0, 0, id, ...Buffer.from('{"id":1,"name":"ok"}')]);
  for (const [registryCode, strategy, shouldSkip] of [
    [40403, 'SKIP', true],
    [40403, 'FAIL', false],
    [40401, 'SKIP', false],
  ]) {
    await t.test(String(registryCode) + ' ' + strategy, async (t) => {
      const controller = new AbortController();
      const kafka = installKafka(t, {
        controller,
        batches: [[record({ offset: 0n, value: frame(99) }), record({ offset: 1n, value: frame(1) })]],
      });
      const config = baseConfig(memoryFileIO().io, {
        wireFormat: { value: 'CONFLUENT' },
        table: { namespace: ['kafka'], format: 'DELTA', recordFailureStrategy: strategy },
        schemaRegistry: {
          baseUrl: 'http://registry.test',
          maxRetries: 0,
          fetch: async (url) => {
            const path = new URL(url).pathname;
            if (/\/99(?:\/|$)/u.test(path)) {
              return Response.json({ error_code: registryCode, message: 'Missing' }, { status: 404 });
            }
            if (path === '/schemas/ids/1/versions') {
              return Response.json([{ subject: 'orders-value', version: 1 }]);
            }
            if (path === '/schemas/ids/1') {
              return Response.json({ schemaType: 'JSON', schema: JSON.stringify(jsonSchema) });
            }
            if (path === '/subjects/orders-value/versions/latest') return Response.json(jsonLatest());
            throw new Error('Unexpected registry path ' + path);
          },
        },
      });
      const materializer = new TableflowMaterializer(config);
      if (shouldSkip) {
        await materializer.run({ signal: controller.signal });
        assert.equal(materializer.status.recordsSkipped, 1n);
        assert.equal(materializer.status.recordsWritten, 1n);
        assert.equal(kafka.commits[0][0].offset, 2n);
      } else {
        await assert.rejects(materializer.run(), {
          code: registryCode === 40403 ? 'KAFKA_RECORD_INVALID' : 'SCHEMA_REGISTRY_NOT_FOUND',
        });
        assert.equal(kafka.commits.length, 0);
      }
    });
  }
});

test('rejoins after a Kafka offset commit rebalance without rewriting durable rows', async (t) => {
  for (const code of [22, 25, 27]) {
    await t.test(`Kafka error ${code}`, async (t) => {
      const table = icebergTable(defineSchema([{ name: 'id', type: 'long', required: false }]));
      mockCatalogConnect(t, RestCatalog, async () => ({
        async namespaceExists() {
          return true;
        },
        async tableExists() {
          return false;
        },
        async createTable(_id, schema) {
          table.schema = schema;
          return table;
        },
        async loadTable() {
          return table;
        },
      }));
      const controller = new AbortController();
      const rebalance = new KafkaBrokerError(code, 'Consumer group membership changed');
      const kafka = installKafka(t, {
        controller,
        onPoll: (count) => [record({ offset: BigInt(count - 1) })],
        commitError: (count) => (count === 1 ? rebalance : undefined),
      });
      installRegistry(t);
      const events = [];
      const materializer = new TableflowMaterializer(icebergConfig(), {
        onEvent: (event) => events.push(event),
      });
      await materializer.run({ signal: controller.signal });
      assert.equal(table.rows.length, 2);
      assert.equal(materializer.status.recordsWritten, 2n);
      assert.ok(kafka.seeks.some(({ offset }) => offset === 1n));
      assert.ok(events.some((event) => event.type === 'retry' && event.error === rebalance));
      assert.deepEqual(
        events
          .filter((event) => event.type === 'committed')
          .map(({ records, written }) => [records, written]),
        [
          [1, 1],
          [1, 1],
        ],
      );
    });
  }
});

test('initializes existing uncheckpointed tables through the first commit when enabled', async (t) => {
  const { icebergSchemaForSources } = await import('../dist/schema/schema-mapping.js');
  const { DeltaTableWriter } = await import('../dist/delta/delta-table.js');
  const schema = icebergSchemaForSources(
    undefined,
    { format: 'JSON', schema: jsonSchema },
    [
      'cflt_metadata_topic',
      'cflt_metadata_partition',
      'cflt_metadata_offset',
      'cflt_metadata_timestamp',
      'cflt_metadata_leader_epoch',
    ],
    true,
  );

  for (const format of ['ICEBERG', 'DELTA']) {
    await t.test(format, async (t) => {
      const controller = new AbortController();
      const kafka = installKafka(t, { controller, batches: [[record()]] });
      installRegistry(t);
      let config;
      let table;
      let storage;
      if (format === 'ICEBERG') {
        table = icebergTable(schema, {
          snapshots: [{ 'snapshot-id': 1, summary: { 'total-records': '4' } }],
          currentSnapshotId: 1,
        });
        mockCatalogConnect(t, RestCatalog, async () => ({
          async namespaceExists() {
            return true;
          },
          async tableExists() {
            return true;
          },
          async loadTable() {
            return table;
          },
        }));
        config = {
          ...icebergConfig(),
          table: { ...icebergConfig().table, allowUncheckpointedExistingTable: true },
        };
      } else {
        storage = memoryFileIO();
        const writer = new DeltaTableWriter({
          location: tableLocation,
          fileIO: storage.io,
          appId: 'legacy',
          sourceTopic: 'orders',
        });
        await writer.ensureSchema(schema);
        const actions = lineActions(storage.files, 0);
        delete actions.find((action) => action.metaData).metaData.configuration['tableflow.iceberg.schema'];
        actions.push({
          add: {
            path: 'legacy.parquet',
            partitionValues: {},
            size: 1,
            modificationTime: 0,
            dataChange: true,
          },
        });
        storage.files.delete(`${tableLocation}/_tableflow_source.json`);
        storage.files.delete(`${tableLocation}/_tableflow_source_cluster.json`);
        storage.files.set(
          `${tableLocation}/_delta_log/00000000000000000000.json`,
          Buffer.from(`${actions.map(JSON.stringify).join('\n')}\n`),
        );
        config = baseConfig(storage.io, {
          table: { namespace: ['kafka'], format: 'DELTA', allowUncheckpointedExistingTable: true },
        });
      }
      const materializer = new TableflowMaterializer(config);
      await materializer.run({ signal: controller.signal });
      assert.equal(kafka.commits.length, 1);
      assert.equal(materializer.status.recordsWritten, 1n);
      assert.equal(kafka.seeks.length, 0);
      if (table) assert.equal(table.appends.length, 1);
      if (storage) assert.ok(lineActions(storage.files, 1).some((action) => action.add));
    });
  }
});

test('rechecks the Iceberg checkpoint after a transient row count failure', async (t) => {
  const table = icebergTable(defineSchema([{ name: 'id', type: 'long', required: true }]), {
    snapshots: [{ 'snapshot-id': 1, summary: {} }],
    currentSnapshotId: 1,
  });
  let counts = 0;
  table.countRows = async () => {
    counts += 1;
    if (counts === 1) throw Object.assign(new Error('temporary read failure'), { code: 'ECONNRESET' });
    return 4n;
  };
  mockCatalogConnect(t, RestCatalog, async () => ({
    async namespaceExists() {
      return true;
    },
    async tableExists() {
      return true;
    },
    async loadTable() {
      return table;
    },
  }));
  const controller = new AbortController();
  const kafka = installKafka(t, { controller, batches: [[]] });
  installRegistry(t);
  await assert.rejects(new TableflowMaterializer(icebergConfig()).run({ signal: controller.signal }), {
    code: 'MATERIALIZATION_FAILED',
    message: /table has rows but no Kafka offset checkpoint/u,
  });
  assert.equal(counts, 2);
  assert.equal(kafka.subscriptions.length, 0);
  assert.equal(table.properties()['tableflow.kafka.topic'], undefined);
});

test('creates Iceberg namespace and table, appends rows, and persists source checkpoints', async (t) => {
  const initialSchema = defineSchema([{ name: 'id', type: 'long', required: true }]);
  const table = icebergTable(initialSchema);
  let namespaceExists = false;
  let createdOptions;
  const catalog = {
    async namespaceExists() {
      return namespaceExists;
    },
    async createNamespace() {
      namespaceExists = true;
    },
    async tableExists() {
      return false;
    },
    async createTable(_identifier, schema) {
      table.schema = schema;
      return table;
    },
    async loadTable() {
      return table;
    },
  };
  mockCatalogConnect(t, RestCatalog, async (_url, options) => {
    createdOptions = options;
    return catalog;
  });
  const controller = new AbortController();
  installKafka(t, { controller, batches: [[record()]] });
  installRegistry(t, { latest: jsonLatest({ schema: JSON.stringify(jsonSchema), schemaType: 'JSON' }) });
  const materializer = new TableflowMaterializer(icebergConfig());
  await materializer.run({ signal: controller.signal });
  assert.equal(createdOptions.token, 'token');
  assert.equal(table.rows.length, 1);
  assert.ok(table.appends[0].options.snapshotSummary['tableflow.kafka.offsets']);
  assert.equal(materializer.status.recordsWritten, 1n);
});

test('connects to the Iceberg catalog during run and records connection failures', async (t) => {
  const failure = new Error('catalog connection failed');
  let calls = 0;
  mockCatalogConnect(t, RestCatalog, async () => {
    calls += 1;
    throw failure;
  });
  installKafka(t);
  installRegistry(t);
  const materializer = new TableflowMaterializer(icebergConfig());
  assert.equal(calls, 0);

  await assert.rejects(materializer.run(), (error) => error === failure);
  assert.equal(calls, 1);
  assert.equal(materializer.status.state, 'failed');
  assert.strictEqual(materializer.status.lastErrorCause, failure);
});

test('reconnects to the Iceberg catalog after a transient failure', async (t) => {
  const controller = new AbortController();
  installKafka(t, { controller, batches: [[]] });
  installRegistry(t);
  const failure = Object.assign(new Error('catalog unavailable'), { code: 'ECONNRESET' });
  let connections = 0;
  mockCatalogConnect(t, RestCatalog, async () => {
    if (++connections === 1) throw failure;
    return {
      async namespaceExists() {
        return false;
      },
    };
  });
  const events = [];
  const materializer = new TableflowMaterializer(icebergConfig(), {
    onEvent(event) {
      events.push(event);
    },
  });
  await materializer.run({ signal: controller.signal });
  assert.equal(connections, 2);
  assert.equal(events.find((event) => event.type === 'retry').error, failure);
  assert.equal(materializer.status.state, 'stopped');
});

test('recovers concurrent Iceberg namespace and table creation', async (t) => {
  const table = icebergTable(defineSchema([{ name: 'id', type: 'long', required: true }]));
  let namespaceCalls = 0;
  let tableCalls = 0;
  const catalog = {
    async namespaceExists() {
      namespaceCalls += 1;
      return namespaceCalls >= 3;
    },
    async createNamespace() {
      throw new Error('namespace already exists');
    },
    async tableExists() {
      tableCalls += 1;
      return tableCalls >= 2;
    },
    async createTable(_identifier, schema) {
      table.schema = schema;
      throw new Error('table already exists');
    },
    async loadTable() {
      return table;
    },
  };
  mockCatalogConnect(t, RestCatalog, async () => catalog);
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
    async namespaceExists() {
      namespaceCalls += 1;
      return namespaceCalls > 1;
    },
    async tableExists() {
      return true;
    },
    async loadTable() {
      return table;
    },
  };
  mockCatalogConnect(t, RestCatalog, async () => catalog);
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
    async namespaceExists() {
      return true;
    },
    async tableExists() {
      return false;
    },
    async createTable(_identifier, schema) {
      table.schema = schema;
      return table;
    },
    async loadTable() {
      return table;
    },
  };
  let catalogOptions;
  mockCatalogConnect(t, RestCatalog, async (_url, options) => {
    catalogOptions = options;
    return catalog;
  });
  const controller = new AbortController();
  installKafka(t, {
    controller,
    batches: [
      [
        record({
          key: null,
          value: Buffer.from('{"id":1,"person":{}}'),
          timestamp: -1n,
          leaderEpoch: undefined,
        }),
      ],
    ],
  });
  installRegistry(t, {
    latest: jsonLatest({
      schema: JSON.stringify({
        type: 'object',
        properties: {
          id: { type: 'integer' },
          person: { type: 'object', properties: { name: { type: 'string' } } },
        },
        required: ['id'],
      }),
    }),
  });
  const materializer = new TableflowMaterializer({
    ...icebergConfig(),
    catalog: { url: 'http://catalog.test/v1' },
    table: {
      namespace: ['kafka'],
      format: 'ICEBERG',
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

test('rejects an Iceberg schema update that returns the old schema', async (t) => {
  const { icebergSchemaForSources } = await import('../dist/schema/schema-mapping.js');
  const old = { type: 'object', properties: { id: { type: 'integer' } }, required: ['id'] };
  const schema = icebergSchemaForSources(
    undefined,
    { format: 'JSON', schema: old },
    [
      'cflt_metadata_topic',
      'cflt_metadata_partition',
      'cflt_metadata_offset',
      'cflt_metadata_timestamp',
      'cflt_metadata_leader_epoch',
    ],
    true,
  );
  const table = icebergTable(schema, {
    properties: { 'tableflow.kafka.topic': 'orders', 'tableflow.kafka.cluster.id': 'tableflow-test-cluster' },
  });
  table.updateSchema = async () => table;
  mockCatalogConnect(t, RestCatalog, async () => ({
    async namespaceExists() {
      return true;
    },
    async tableExists() {
      return true;
    },
    async loadTable() {
      return table;
    },
  }));
  const kafka = installKafka(t, { batches: [[record()]] });
  installRegistry(t);
  const materializer = new TableflowMaterializer(icebergConfig());
  await assert.rejects(materializer.run(), {
    code: 'SCHEMA_EVOLUTION_REQUIRED',
    message: /changed its table schema/u,
  });
  assert.equal(kafka.commits.length, 0);
});

test('wraps Iceberg write failures and reports failed schema evolution', async (t) => {
  for (const mode of ['APPEND', 'UPSERT']) {
    t.mock.restoreAll();
    const table = icebergTable(defineSchema([]));
    const failure = new Error(`${mode.toLowerCase()} denied`);
    if (mode === 'APPEND') {
      table.append = async () => {
        throw failure;
      };
    } else {
      table.mergeInto = async () => {
        throw failure;
      };
    }
    const catalog = {
      async namespaceExists() {
        return true;
      },
      async tableExists() {
        return false;
      },
      async createTable(_identifier, schema) {
        table.schema = schema;
        return table;
      },
    };
    mockCatalogConnect(t, RestCatalog, async () => catalog);
    installKafka(t, { batches: [[record()]] });
    installRegistry(t);
    const materializer = new TableflowMaterializer({
      ...icebergConfig(),
      table: { namespace: ['kafka'], name: 'orders', format: 'ICEBERG', writeMode: mode },
    });
    await assert.rejects(
      materializer.run(),
      (error) => error.code === 'MATERIALIZATION_FAILED' && error.cause === failure,
    );
  }

  t.mock.restoreAll();
  const failure = new Error('schema updates are disabled');
  const table = icebergTable(defineSchema([{ name: 'id', type: 'long', required: true }]));
  table.updateSchema = async () => {
    throw failure;
  };
  const catalog = {
    async namespaceExists() {
      return true;
    },
    async tableExists() {
      return true;
    },
    async loadTable() {
      return table;
    },
  };
  mockCatalogConnect(t, RestCatalog, async () => catalog);
  installKafka(t, { batches: [[record()]] });
  installRegistry(t);
  const materializer = new TableflowMaterializer(icebergConfig());
  await assert.rejects(
    materializer.run(),
    (error) => error.code === 'SCHEMA_EVOLUTION_REQUIRED' && error.cause === failure,
  );
});

test('checkpoints skipped Iceberg records, including append failures', async (t) => {
  const execute = async (append) => {
    const table = icebergTable(defineSchema([{ name: 'id', type: 'int', required: true }]));
    const appends = [];
    table.append = async (rows, options) => {
      appends.push({ rows, options });
      if (append) throw append;
      return table;
    };
    const catalog = {
      async namespaceExists() {
        return true;
      },
      async tableExists() {
        return true;
      },
      async loadTable() {
        return table;
      },
    };
    mockCatalogConnect(t, RestCatalog, async () => catalog);
    const controller = new AbortController();
    const kafka = installKafka(t, {
      controller,
      batches: [[record({ value: Buffer.from('{"id":"not-an-integer"}') })]],
    });
    installRegistry(t);
    const materializer = new TableflowMaterializer({
      ...icebergConfig(),
      table: { ...icebergConfig().table, recordFailureStrategy: 'SKIP' },
    });
    try {
      await materializer.run({ signal: controller.signal });
      return { appends, error: undefined, kafka, materializer };
    } catch (error) {
      return { appends, error, kafka, materializer };
    }
  };

  const committed = await execute();
  assert.equal(committed.error, undefined);
  assert.deepEqual(committed.appends[0].rows, []);
  assert.equal(committed.appends[0].options.commitEmpty, true);
  assert.equal(
    committed.appends[0].options.snapshotSummary['tableflow.kafka.offsets'],
    '[{"topic":"orders","partition":0,"nextOffset":"1"}]',
  );
  assert.equal(committed.materializer.status.recordsSkipped, 1n);
  assert.equal(committed.kafka.commits[0][0].offset, 1n);

  t.mock.restoreAll();
  const failure = new Error('empty checkpoint denied');
  const failed = await execute(failure);
  assert.equal(failed.error.code, 'MATERIALIZATION_FAILED');
  assert.match(failed.error.message, /Iceberg offset checkpoint failed/u);
  assert.equal(failed.error.cause, failure);
});

test('loads Iceberg checkpoints and evolves an existing table', async (t) => {
  const oldSchema = defineSchema([{ name: 'id', type: 'long', required: false }]);
  const table = icebergTable(oldSchema, {
    properties: { 'tableflow.kafka.offsets': '[{"topic":"orders","partition":0,"nextOffset":"1"}]' },
    currentSnapshotId: 2,
    snapshots: [
      {
        'snapshot-id': 1,
        summary: { 'tableflow.kafka.offsets': '[{"topic":"orders","partition":0,"nextOffset":"1"}]' },
      },
      {
        'snapshot-id': 2,
        summary: { 'tableflow.kafka.offsets': '[{"topic":"orders","partition":0,"nextOffset":"2"}]' },
      },
    ],
  });
  let namespaceCalls = 0;
  let existsCalls = 0;
  const catalog = {
    async namespaceExists() {
      namespaceCalls += 1;
      return true;
    },
    async createNamespace() {
      throw new Error('already created by another writer');
    },
    async tableExists() {
      existsCalls += 1;
      return true;
    },
    async createTable() {
      throw new Error('table race');
    },
    async loadTable() {
      return table;
    },
  };
  mockCatalogConnect(t, RestCatalog, async () => catalog);
  const controller = new AbortController();
  const kafka = installKafka(t, { controller, batches: [[record({ offset: 0n }), record({ offset: 2n })]] });
  installRegistry(t, {
    latest: jsonLatest({
      schema: JSON.stringify({
        type: 'object',
        properties: { id: { type: 'integer' }, note: { type: 'string' } },
      }),
    }),
  });
  const materializer = new TableflowMaterializer(icebergConfig());
  await materializer.run({ signal: controller.signal });
  assert.equal(namespaceCalls, 1);
  assert.equal(existsCalls, 1);
  assert.equal(kafka.commits[0][0].offset, 3n);
  assert.equal(
    table.schema.fields.some((field) => field.name === 'note'),
    true,
  );
  assert.equal(table.rows.length, 1);
  assert.equal(table.rows[0].id, 1n);
});

test('resumes through Iceberg compactions and commits against the active snapshot', async (t) => {
  const offsets = (nextOffset) => JSON.stringify([{ topic: 'orders', partition: 0, nextOffset }]);
  const table = icebergTable(defineSchema([{ name: 'id', type: 'long', required: true }]), {
    currentSnapshotId: 4,
    snapshots: [
      { 'snapshot-id': 1, summary: { 'tableflow.kafka.offsets': offsets('2') } },
      { 'snapshot-id': 4, 'parent-snapshot-id': 3, summary: { operation: 'replace', 'total-records': '2' } },
      { 'snapshot-id': 3, 'parent-snapshot-id': 1, summary: { operation: 'replace' } },
      // This later checkpoint belongs to a different branch.
      { 'snapshot-id': 5, 'parent-snapshot-id': 1, summary: { 'tableflow.kafka.offsets': offsets('9') } },
    ],
  });
  mockCatalogConnect(t, RestCatalog, async () => ({
    namespaceExists: async () => true,
    tableExists: async () => true,
    loadTable: async () => table,
  }));
  const controller = new AbortController();
  const kafka = installKafka(t, { controller, batches: [[record({ offset: 1n }), record({ offset: 2n })]] });
  installRegistry(t);
  await new TableflowMaterializer(icebergConfig()).run({ signal: controller.signal });

  assert.equal(kafka.seeks[0].offset, 2n);
  assert.equal(table.rows.length, 1);
  assert.equal(table.appends[0].options.expectedSnapshotId, 4);
  assert.equal(table.appends[0].options.snapshotSummary['tableflow.kafka.offsets'], offsets('3'));
  assert.equal(kafka.commits[0][0].offset, 3n);
});

test('reloads and merges Iceberg offsets from a concurrent writer before committing', async (t) => {
  const savedOffsets = (entries) =>
    JSON.stringify(
      entries.map(([partition, nextOffset]) => ({
        topic: 'orders',
        partition,
        nextOffset: String(nextOffset),
      })),
    );
  const table = icebergTable(defineSchema([{ name: 'id', type: 'long', required: false }]), {
    properties: { 'tableflow.kafka.topic': 'orders' },
    currentSnapshotId: 1,
    snapshots: [
      {
        'snapshot-id': 1,
        summary: { 'tableflow.kafka.offsets': savedOffsets([[0, 1]]) },
      },
    ],
  });
  let loads = 0;
  const catalog = {
    async namespaceExists() {
      return true;
    },
    async tableExists() {
      return true;
    },
    async loadTable() {
      loads += 1;
      if (loads === 2) {
        table.metadata.snapshots.push({
          'snapshot-id': 2,
          summary: {
            'tableflow.kafka.offsets': savedOffsets([
              [0, 1],
              [1, 5],
            ]),
          },
        });
        table.metadata['current-snapshot-id'] = 2;
      }
      return table;
    },
  };
  mockCatalogConnect(t, RestCatalog, async () => catalog);
  const controller = new AbortController();
  installKafka(t, { controller, batches: [[record({ offset: 1n })]] });
  installRegistry(t);
  const materializer = new TableflowMaterializer(icebergConfig());
  await materializer.run({ signal: controller.signal });

  assert.equal(loads, 2);
  const committed = JSON.parse(table.appends[0].options.snapshotSummary['tableflow.kafka.offsets']);
  assert.equal(table.appends[0].options.expectedSnapshotId, 2);
  assert.deepEqual(committed, [
    { topic: 'orders', partition: 0, nextOffset: '2' },
    { topic: 'orders', partition: 1, nextOffset: '5' },
  ]);
});

test('rewinds a batch after an Iceberg commit conflict', async (t) => {
  const table = icebergTable(defineSchema([{ name: 'id', type: 'long', required: false }]), {
    properties: { 'tableflow.kafka.topic': 'orders' },
    currentSnapshotId: 1,
    snapshots: [
      {
        'snapshot-id': 1,
        summary: {
          'tableflow.kafka.offsets': JSON.stringify([{ topic: 'orders', partition: 0, nextOffset: '1' }]),
        },
      },
    ],
  });
  const append = table.append;
  let attempts = 0;
  const expectedSnapshotIds = [];
  table.append = async (rows, options) => {
    assert.equal(options.retries, 0);
    expectedSnapshotIds.push(options.expectedSnapshotId);
    if (++attempts === 1) {
      table.metadata.snapshots.push({
        'snapshot-id': 2,
        summary: {
          'tableflow.kafka.offsets': JSON.stringify([{ topic: 'orders', partition: 0, nextOffset: '2' }]),
        },
      });
      table.metadata['current-snapshot-id'] = 2;
      throw Object.assign(new Error('concurrent commit'), { icebergCode: 'COMMIT_CONFLICT' });
    }
    return append(rows, options);
  };
  mockCatalogConnect(t, RestCatalog, async () => ({
    async namespaceExists() {
      return true;
    },
    async tableExists() {
      return true;
    },
    async loadTable() {
      return table;
    },
  }));
  const controller = new AbortController();
  const kafka = installKafka(t, {
    controller,
    onPoll: (count) => [record({ offset: count === 1 ? 1n : 2n })],
  });
  installRegistry(t);
  await new TableflowMaterializer(icebergConfig()).run({ signal: controller.signal });
  assert.equal(attempts, 2);
  assert.deepEqual(expectedSnapshotIds, [1, 2]);
  assert.ok(kafka.seeks.some(({ offset }) => offset === 2n));
  assert.equal(table.appends.length, 1);
  assert.equal(
    JSON.parse(table.appends[0].options.snapshotSummary['tableflow.kafka.offsets'])[0].nextOffset,
    '3',
  );
});

test('retries Kafka offset commits without writing the table again', async (t) => {
  const table = icebergTable(defineSchema([{ name: 'id', type: 'long', required: false }]));
  mockCatalogConnect(t, RestCatalog, async () => ({
    async namespaceExists() {
      return true;
    },
    async tableExists() {
      return true;
    },
    async loadTable() {
      return table;
    },
  }));
  const controller = new AbortController();
  const kafka = installKafka(t, { controller, batches: [[record()]] });
  const commit = kafka.consumer.commit;
  let attempts = 0;
  kafka.consumer.commit = async (offsets) => {
    if (++attempts === 1) throw Object.assign(new Error('temporary failure'), { code: 'ECONNRESET' });
    return commit(offsets);
  };
  installRegistry(t);
  await new TableflowMaterializer(icebergConfig()).run({ signal: controller.signal });
  assert.equal(attempts, 2);
  assert.equal(table.appends.length, 1);
  assert.equal(kafka.commits.length, 1);
});

test('rewinds buffered records when a concurrently created table already contains part of a batch', async (t) => {
  const { icebergSchemaForSources } = await import('../dist/schema/schema-mapping.js');
  const schema = icebergSchemaForSources(
    undefined,
    { format: 'JSON', schema: jsonSchema },
    [
      'cflt_metadata_topic',
      'cflt_metadata_partition',
      'cflt_metadata_offset',
      'cflt_metadata_timestamp',
      'cflt_metadata_leader_epoch',
    ],
    true,
  );
  const table = icebergTable(schema, {
    properties: { 'tableflow.kafka.topic': 'orders', 'tableflow.kafka.cluster.id': 'tableflow-test-cluster' },
    currentSnapshotId: 1,
    snapshots: [
      {
        'snapshot-id': 1,
        summary: { 'tableflow.kafka.offsets': '[{"topic":"orders","partition":0,"nextOffset":"1"}]' },
      },
    ],
  });
  let existsCalls = 0;
  mockCatalogConnect(t, RestCatalog, async () => ({
    async namespaceExists() {
      return true;
    },
    async tableExists() {
      return ++existsCalls > 1;
    },
    async loadTable() {
      return table;
    },
  }));
  const controller = new AbortController();
  const kafka = installKafka(t, {
    controller,
    batches: [[record({ offset: 0n }), record({ offset: 1n })], [record({ offset: 1n })]],
  });
  installRegistry(t);
  const materializer = new TableflowMaterializer({
    ...icebergConfig(),
    table: { ...icebergConfig().table, batch: { maxRecords: 1, maxWaitMs: 1000 } },
  });
  await materializer.run({ signal: controller.signal });
  assert.deepEqual(
    kafka.seeks.map(({ offset }) => offset),
    [1n],
  );
  assert.equal(kafka.commits.length, 1);
  assert.equal(kafka.commits[0][0].offset, 2n);
  assert.equal(table.appends.length, 1);
  assert.equal(materializer.status.recordsWritten, 1n);
});

test('rewinds a batch when an Iceberg schema update observes a newer checkpoint', async (t) => {
  const { icebergSchemaForSources } = await import('../dist/schema/schema-mapping.js');
  const schema = icebergSchemaForSources(
    undefined,
    {
      format: 'JSON',
      schema: { type: 'object', properties: { id: { type: 'integer' } }, required: ['id'] },
    },
    [
      'cflt_metadata_topic',
      'cflt_metadata_partition',
      'cflt_metadata_offset',
      'cflt_metadata_timestamp',
      'cflt_metadata_leader_epoch',
    ],
    true,
  );
  const table = icebergTable(schema, {
    properties: { 'tableflow.kafka.topic': 'orders', 'tableflow.kafka.cluster.id': 'tableflow-test-cluster' },
  });
  table.updateSchema = async (update) => {
    const operations = {
      unionByNameWith(next) {
        table.schema = next;
        return operations;
      },
    };
    update(operations);
    table.metadata.snapshots = [
      {
        'snapshot-id': 1,
        summary: { 'tableflow.kafka.offsets': '[{"topic":"orders","partition":0,"nextOffset":"1"}]' },
      },
    ];
    table.metadata['current-snapshot-id'] = 1;
    return table;
  };
  mockCatalogConnect(t, RestCatalog, async () => ({
    async namespaceExists() {
      return true;
    },
    async tableExists() {
      return true;
    },
    async loadTable() {
      return table;
    },
  }));
  const controller = new AbortController();
  const kafka = installKafka(t, {
    controller,
    batches: [[record({ offset: 0n })], [record({ offset: 1n })]],
  });
  installRegistry(t);
  const materializer = new TableflowMaterializer(icebergConfig());
  await materializer.run({ signal: controller.signal });
  assert.deepEqual(
    kafka.seeks.map(({ offset }) => offset),
    [0n, 1n],
  );
  assert.equal(kafka.commits[0][0].offset, 2n);
  assert.equal(table.appends.length, 1);
});

test('restores assigned partitions when an Iceberg checkpoint is rewound', async (t) => {
  const schema = defineSchema([{ name: 'id', type: 'long', required: false }]);
  const makeTable = (nextOffset) =>
    icebergTable(schema, {
      properties: {
        'tableflow.kafka.topic': 'orders',
        'tableflow.kafka.cluster.id': 'tableflow-test-cluster',
      },
      currentSnapshotId: 1,
      snapshots: [
        {
          'snapshot-id': 1,
          summary: {
            'tableflow.kafka.offsets':
              nextOffset === null
                ? '[]'
                : JSON.stringify([{ topic: 'orders', partition: 0, nextOffset: String(nextOffset) }]),
            'total-records': nextOffset === null ? '0' : '1',
          },
        },
      ],
    });
  for (const nextOffset of [2n, null]) {
    await t.test(nextOffset === null ? 'reset to zero' : 'rewind to an earlier offset', async (t) => {
      const before = makeTable(5n);
      const after = makeTable(nextOffset);
      let loads = 0;
      const catalog = {
        async namespaceExists() {
          return true;
        },
        async tableExists() {
          return true;
        },
        async loadTable() {
          return ++loads === 1 ? before : after;
        },
      };
      mockCatalogConnect(t, RestCatalog, async () => catalog);
      const controller = new AbortController();
      const kafka = installKafka(t, {
        controller,
        batches: [[record({ offset: 5n })], [record({ offset: nextOffset ?? 0n })]],
      });
      installRegistry(t);
      const materializer = new TableflowMaterializer(icebergConfig());
      await materializer.run({ signal: controller.signal });
      assert.deepEqual(
        kafka.seeks.map(({ offset }) => offset),
        [5n, nextOffset ?? 0n],
      );
      assert.equal(kafka.commits.length, 1);
      assert.equal(kafka.commits[0][0].offset, (nextOffset ?? 0n) + 1n);
      assert.equal(before.appends.length, 0);
      assert.equal(after.appends.length, 1);
    });
  }
});

test('keeps materializing when observers throw', async (t) => {
  const controller = new AbortController();
  const kafka = installKafka(t, { controller, batches: [[record()]] });
  installRegistry(t);
  let events = 0;
  let metrics = 0;
  const materializer = new TableflowMaterializer(baseConfig(memoryFileIO().io), {
    onEvent() {
      events += 1;
      throw new Error('event observer failed');
    },
    onMetric() {
      metrics += 1;
      throw new Error('metric observer failed');
    },
  });
  await materializer.run({ signal: controller.signal });
  assert.equal(kafka.commits.length, 1);
  assert.equal(materializer.status.recordsWritten, 1n);
  assert.ok(events >= 3);
  assert.ok(metrics >= 3);
});

test('replaces the local Delta checkpoint hint as commits advance', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'tableflow-checkpoints-'));
  try {
    const controller = new AbortController();
    const existingCheckpoint = join(directory, '_delta_log', '00000000000000000010.checkpoint.parquet');
    const kafka = installKafka(t, {
      controller,
      abortAfterCommits: 20,
      async onPoll(count) {
        if (count === 10) await writeFile(existingCheckpoint, 'existing checkpoint');
        return [record({ offset: count - 1 })];
      },
    });
    installRegistry(t);
    const materializer = new TableflowMaterializer(
      baseConfig(undefined, {
        delta: { location: directory, allowLocalFileIO: true },
      }),
    );
    await materializer.run({ signal: controller.signal });
    assert.equal(kafka.commits.length, 20);
    const hint = JSON.parse(await readFile(join(directory, '_delta_log', '_last_checkpoint'), 'utf8'));
    assert.equal(hint.version, 20);
    assert.equal(await readFile(existingCheckpoint, 'utf8'), 'existing checkpoint');
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('performs Iceberg UPSERT merges, deletes, and checkpoints each batch', async (t) => {
  const table = icebergTable(defineSchema([{ name: 'id', type: 'long', required: true }]));
  let namespaceExists = false;
  const catalog = {
    async namespaceExists() {
      return namespaceExists;
    },
    async createNamespace() {
      namespaceExists = true;
    },
    async tableExists() {
      return Boolean(table.created);
    },
    async createTable(_identifier, schema) {
      table.schema = schema;
      table.created = true;
      return table;
    },
    async loadTable() {
      return table;
    },
  };
  mockCatalogConnect(t, RestCatalog, async () => catalog);
  const controller = new AbortController();
  const kafka = installKafka(t, {
    controller,
    abortAfterCommits: 2,
    batches: [
      [
        record({ offset: 0n, value: Buffer.from('{"id":1,"name":"old"}') }),
        record({ offset: 1n, value: Buffer.from('{"id":1,"name":"new"}') }),
      ],
      [
        record({ offset: 2n, key: Buffer.from('live'), value: Buffer.from('{"id":2}') }),
        record({ offset: 3n, key: Buffer.from('dead'), value: null }),
      ],
    ],
  });
  installRegistry(t);
  const materializer = new TableflowMaterializer(icebergConfigWithUpsert());
  await materializer.run({ signal: controller.signal });
  assert.equal(kafka.commits.length, 2);
  assert.equal(table.merges.length, 2);
  assert.ok(table.merges[0].options.snapshotSummary);
  assert.equal(table.merges[0].options.expectedSnapshotId, null);
  assert.equal(table.merges[1].options.expectedSnapshotId, 0);
  assert.equal(
    table.merges[1].options.snapshotSummary['tableflow.kafka.offsets'],
    '[{"topic":"orders","partition":0,"nextOffset":"4"}]',
  );
  const tombstone = table.merges[1].rows.find((row) =>
    Object.keys(row).some((key) => key.startsWith('__tableflow_tombstone_')),
  );
  assert.ok(tombstone);
  const tombstoneMarker = Object.keys(tombstone).find((key) => key.startsWith('__tableflow_tombstone_'));
  assert.equal(table.merges[1].options.whenMatched({}, tombstone).action, 'delete');
  assert.equal(table.merges[1].options.whenNotMatched(tombstone), undefined);
  const live = table.merges[1].rows.find((row) => !Object.hasOwn(row, tombstoneMarker));
  assert.deepEqual(table.merges[1].options.whenMatched({}, live), { action: 'update', values: live });
  assert.equal(table.merges[1].options.whenNotMatched(live), live);
  assert.equal(materializer.status.recordsWritten, 2n);
  assert.equal(materializer.status.tombstonesDeleted, 1n);
});

test('rejects corrupt Iceberg checkpoints and exercises OAuth and local Delta setup', async (t) => {
  for (const encoded of ['{', '{}', '[null]', '[{"topic":"orders","partition":-1,"nextOffset":"x"}]']) {
    const table = icebergTable(defineSchema([{ name: 'id', type: 'long', required: false }]), {
      properties: { 'tableflow.kafka.offsets': encoded },
      currentSnapshotId: 1,
      snapshots: [
        { 'snapshot-id': 1, summary: { 'tableflow.kafka.offsets': encoded, 'total-records': '0' } },
      ],
    });
    const catalog = {
      async namespaceExists() {
        return true;
      },
      async tableExists() {
        return true;
      },
      async loadTable() {
        return table;
      },
    };
    mockCatalogConnect(t, RestCatalog, async () => catalog);
    const kafka = installKafka(t, {});
    const materializer = new TableflowMaterializer(icebergConfig());
    await assert.rejects(materializer.run(), { code: 'KAFKA_RECORD_INVALID' });
    assert.equal(materializer.status.state, 'failed');
    assert.equal(kafka.closes, 0);
    t.mock.restoreAll();
  }

  const oauthConfig = icebergConfig();
  oauthConfig.catalog.oauth2 = { credential: 'secret' };
  let options;
  mockCatalogConnect(t, RestCatalog, async (_url, value) => {
    options = value;
    return {
      async namespaceExists() {
        return false;
      },
    };
  });
  const oauthController = new AbortController();
  const oauthKafka = installKafka(t, {
    controller: oauthController,
    onPoll: () => {
      oauthController.abort();
      return [];
    },
  });
  const oauthMaterializer = new TableflowMaterializer(oauthConfig);
  await oauthMaterializer.run({ signal: oauthController.signal });
  assert.deepEqual(options.oauth2, { credential: 'secret' });
  assert.equal(oauthKafka.disconnects, 1);

  const temporaryDirectory = await mkdtemp(join(tmpdir(), 'tableflow-local-delta-'));
  try {
    const localLocation = join(temporaryDirectory, 'orders');
    const localController = new AbortController();
    const localKafka = installKafka(t, {
      controller: localController,
      batches: [[record()]],
    });
    installRegistry(t);
    const localMaterializer = new TableflowMaterializer(
      baseConfig(memoryFileIO().io, {
        delta: { location: localLocation, allowLocalFileIO: true },
        table: { namespace: ['kafka'], format: 'DELTA' },
      }),
    );
    await localMaterializer.run({ signal: localController.signal });
    assert.equal(localMaterializer.status.table, localLocation);
    assert.equal(localMaterializer.status.recordsWritten, 1n);
    assert.equal(localKafka.disconnects, 1);
  } finally {
    await rm(temporaryDirectory, { recursive: true, force: true });
  }
});

test('validates Iceberg snapshot selection and offset recovery decisions', async (t) => {
  const schema = defineSchema([{ name: 'id', type: 'long', required: true }]);
  const execute = async (table, { allowUncheckpointedExistingTable = false } = {}) => {
    const controller = new AbortController();
    const kafka = installKafka(t, { controller, batches: [[]] });
    const catalog = {
      async namespaceExists() {
        return true;
      },
      async tableExists() {
        return true;
      },
      async loadTable() {
        return table;
      },
    };
    mockCatalogConnect(t, RestCatalog, async () => catalog);
    installRegistry(t);
    const materializer = new TableflowMaterializer({
      ...icebergConfig(),
      table: {
        ...icebergConfig().table,
        allowUncheckpointedExistingTable,
      },
    });
    try {
      await materializer.run({ signal: controller.signal });
      return { kafka, materializer };
    } catch (error) {
      return { error, kafka, materializer };
    }
  };

  const checkpoint = (id, nextOffset) => ({
    'snapshot-id': id,
    summary: { 'tableflow.kafka.offsets': JSON.stringify([{ topic: 'orders', partition: 0, nextOffset }]) },
  });
  const rewrite = (id, parent, rows = '4') => ({
    'snapshot-id': id,
    'parent-snapshot-id': parent,
    summary: { operation: 'replace', 'total-records': rows },
  });
  const cases = [
    {
      name: 'rejects snapshots without an active snapshot identifier',
      table: icebergTable(schema, {
        snapshots: [{ 'snapshot-id': 1, summary: { 'total-records': '0' } }],
      }),
      message: /Cannot determine the active Iceberg snapshot/u,
    },
    {
      name: 'rejects an active snapshot missing from table metadata',
      table: icebergTable(schema, {
        snapshots: [{ 'snapshot-id': 1, summary: { 'total-records': '0' } }],
        currentSnapshotId: 2,
      }),
      message: /active Iceberg snapshot is missing/u,
    },
    {
      name: 'rejects a checkpoint marked for another Kafka topic',
      table: icebergTable(schema, { properties: { 'tableflow.kafka.topic': 'payments' } }),
      message: /marked for Kafka topic 'payments'/u,
    },
    {
      name: 'rejects a checkpoint marked for another Kafka cluster',
      table: icebergTable(schema, { properties: { 'tableflow.kafka.cluster.id': 'other-cluster' } }),
      message: /belongs to Kafka cluster 'other-cluster'/u,
    },
    {
      name: 'rejects an existing table with rows but no checkpoint',
      table: icebergTable(schema, {
        snapshots: [{ 'snapshot-id': 1, summary: { 'total-records': '4' } }],
        currentSnapshotId: 1,
      }),
      message: /table has rows but no Kafka offset checkpoint/u,
    },
    {
      name: 'accepts uncheckpointed rows when explicitly allowed',
      table: icebergTable(schema, {
        snapshots: [{ 'snapshot-id': 1, summary: { 'total-records': '4' } }],
        currentSnapshotId: 1,
      }),
      allowUncheckpointedExistingTable: true,
    },
    {
      name: 'rejects a current snapshot that dropped its retained checkpoint',
      table: icebergTable(schema, {
        snapshots: [
          {
            'snapshot-id': 1,
            summary: { 'tableflow.kafka.offsets': '[{"topic":"orders","partition":0,"nextOffset":"1"}]' },
          },
          { 'snapshot-id': 2, summary: { 'total-records': '4' } },
        ],
        currentSnapshotId: 2,
      }),
      message: /active Iceberg snapshot has no Kafka offset summary/u,
    },
    ...['append', 'delete', 'overwrite', undefined].map((operation) => ({
      name: `stops at an uncheckpointed ${operation ?? 'unknown'} operation before compaction`,
      table: icebergTable(schema, {
        snapshots: [
          checkpoint(1, '6'),
          { 'snapshot-id': 2, 'parent-snapshot-id': 1, summary: { operation } },
          rewrite(3, 2),
        ],
        currentSnapshotId: 3,
      }),
      message: /active Iceberg snapshot has no Kafka offset summary/u,
    })),
    {
      name: 'rejects a missing compaction parent even when the active table is empty',
      table: icebergTable(schema, {
        snapshots: [checkpoint(1, '6'), rewrite(3, 2, '0')],
        currentSnapshotId: 3,
      }),
      message: /active Iceberg snapshot has no Kafka offset summary/u,
    },
    {
      name: 'rejects a cycle in the compaction history',
      table: icebergTable(schema, {
        snapshots: [checkpoint(1, '6'), rewrite(2, 3), rewrite(3, 2)],
        currentSnapshotId: 3,
      }),
      message: /active Iceberg snapshot has no Kafka offset summary/u,
    },
    {
      name: 'validates the nearest checkpoint instead of skipping invalid offsets',
      table: icebergTable(schema, {
        snapshots: [
          checkpoint(1, '6'),
          { ...rewrite(2, 1), summary: { operation: 'replace', 'tableflow.kafka.offsets': '{' } },
          rewrite(3, 2),
        ],
        currentSnapshotId: 3,
      }),
      message: /invalid JSON/u,
      code: 'KAFKA_RECORD_INVALID',
    },
    {
      name: 'rejects an empty checkpoint for a nonempty snapshot',
      table: icebergTable(schema, {
        snapshots: [
          {
            'snapshot-id': 1,
            summary: { 'tableflow.kafka.offsets': '[]', 'total-records': '4' },
          },
        ],
        currentSnapshotId: 1,
      }),
      message: /empty Kafka offset summary/u,
    },
    {
      name: 'rejects duplicate checkpoint partitions',
      table: icebergTable(schema, {
        snapshots: [
          {
            'snapshot-id': 1,
            summary: {
              'tableflow.kafka.offsets':
                '[{"topic":"orders","partition":0,"nextOffset":"1"},{"topic":"orders","partition":0,"nextOffset":"2"}]',
              'total-records': '1',
            },
          },
        ],
        currentSnapshotId: 1,
      }),
      message: /duplicate partitions/u,
      code: 'KAFKA_RECORD_INVALID',
    },
    {
      name: 'rejects offsets for another Kafka topic',
      table: icebergTable(schema, {
        snapshots: [
          {
            'snapshot-id': 1,
            summary: {
              'tableflow.kafka.offsets': '[{"topic":"payments","partition":0,"nextOffset":"1"}]',
              'total-records': '1',
            },
          },
        ],
        currentSnapshotId: 1,
      }),
      message: /belongs to Kafka topic 'payments'/u,
    },
  ];

  for (const item of cases) {
    t.mock.restoreAll();
    const result = await execute(item.table, {
      allowUncheckpointedExistingTable: item.allowUncheckpointedExistingTable,
    });
    if (item.message) {
      assert.ok(result.error, item.name);
      assert.match(result.error.message, item.message, item.name);
      if (item.code) assert.equal(result.error.code, item.code, item.name);
    } else {
      assert.equal(result.error, undefined, item.name);
      assert.equal(result.materializer.status.state, 'stopped', item.name);
    }
  }

  for (const head of [
    rewrite(2, 1, '0'),
    {
      ...rewrite(2, 1),
      summary: {
        operation: 'replace',
        ...checkpoint(2, '8').summary,
      },
    },
  ]) {
    t.mock.restoreAll();
    const compacted = icebergTable(schema, {
      snapshots: [checkpoint(1, '6'), head],
      currentSnapshotId: 2,
    });
    const result = await execute(compacted);
    assert.equal(result.error, undefined);
    assert.equal(result.kafka.seeks[0].offset, head.summary['tableflow.kafka.offsets'] ? 8n : 6n);
  }

  t.mock.restoreAll();
  const snapshotLogTable = icebergTable(schema, {
    snapshots: [{ 'snapshot-id': 3, summary: { 'total-records': 'unknown' } }],
  });
  snapshotLogTable.metadata['snapshot-log'] = [{ 'snapshot-id': 3 }];
  let countRowsCalls = 0;
  snapshotLogTable.countRows = async () => {
    countRowsCalls += 1;
    return 0n;
  };
  const snapshotLogResult = await execute(snapshotLogTable);
  assert.equal(snapshotLogResult.error, undefined);
  assert.equal(countRowsCalls, 1);
  assert.deepEqual(snapshotLogResult.kafka.seeks, [
    { partition: { topic: 'orders', partition: 0 }, offset: 0n },
  ]);

  t.mock.restoreAll();
  const emptyCheckpointTable = icebergTable(schema, {
    snapshots: [
      {
        'snapshot-id': 1,
        summary: { 'tableflow.kafka.offsets': '[]', 'total-records': '0' },
      },
    ],
    currentSnapshotId: 1,
  });
  const emptyCheckpointResult = await execute(emptyCheckpointTable);
  assert.equal(emptyCheckpointResult.error, undefined);
  assert.deepEqual(emptyCheckpointResult.kafka.seeks, [
    { partition: { topic: 'orders', partition: 0 }, offset: 0n },
  ]);

  t.mock.restoreAll();
  const countFailure = new Error('row count unavailable');
  const unverifiedTable = icebergTable(schema, {
    snapshots: [{ 'snapshot-id': 1, summary: { 'total-records': 'unknown' } }],
    currentSnapshotId: 1,
  });
  unverifiedTable.countRows = async () => {
    throw countFailure;
  };
  const unverifiedResult = await execute(unverifiedTable);
  assert.equal(
    unverifiedResult.error.message,
    'Could not verify the active Iceberg row count for Kafka offset recovery',
  );
  assert.equal(unverifiedResult.error.cause, countFailure);

  t.mock.restoreAll();
  const updateFailure = new Error('table properties are read-only');
  const markerTable = icebergTable(schema);
  markerTable.updateProperties = async () => {
    throw updateFailure;
  };
  const markerResult = await execute(markerTable);
  assert.equal(
    markerResult.error.message,
    "Could not save Kafka topic 'orders' and cluster 'tableflow-test-cluster' as the Iceberg table source",
  );
  assert.equal(markerResult.error.cause, updateFailure);
});

test('exposes transient startup failures in status until recovery', async (t) => {
  const controller = new AbortController();
  const failure = Object.assign(new Error('broker unavailable'), { code: 'ECONNRESET' });
  let calls = 0;
  installKafka(t, {
    controller,
    batches: [[record()]],
    describeError: () => (++calls === 1 ? failure : undefined),
  });
  installRegistry(t);
  let retryStatus;
  const materializer = new TableflowMaterializer(baseConfig(memoryFileIO().io), {
    onEvent: (event) => {
      if (event.type === 'retry') retryStatus = materializer.status;
    },
  });
  await materializer.run({ signal: controller.signal });
  assert.match(retryStatus.lastError, /identify the Kafka cluster/);
  assert.strictEqual(retryStatus.lastErrorCause, failure);
  assert.equal(materializer.status.lastError, undefined);
});

test('splits a poll by bytes and commits the remaining buffer exactly once', async (t) => {
  const controller = new AbortController();
  const rows = [0n, 1n, 2n].map((offset) => record({ offset }));
  const bytes = rows.reduce((sum, row) => sum + 1024 + 4 * ((row.key?.length ?? 0) + row.value.length), 0);
  const kafka = installKafka(t, { controller, batches: [rows], abortAfterCommits: 2 });
  installRegistry(t);
  const materializer = new TableflowMaterializer(
    baseConfig(memoryFileIO().io, {
      table: { namespace: ['kafka'], format: 'DELTA', batch: { maxBytes: bytes - 1, maxWaitMs: 0 } },
    }),
  );
  await materializer.run({ signal: controller.signal });
  assert.deepEqual(
    kafka.commits.map((offsets) => offsets[0].offset),
    [2n, 3n],
  );
  assert.equal(materializer.status.recordsWritten, 3n);
});
