import assert from 'node:assert/strict';
import { fork } from 'node:child_process';
import { readFile, readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { Kafka, logLevel } from 'kafkajs';
import { decodeParquet } from 'iceberg-typescript/parquet';
import { DeltaTableWriter } from '../dist/delta/delta-table.js';
import { TableflowMaterializer } from '../dist/materializer.js';
import {
  materializeUntil,
  partitions,
  startLocalStack,
  verifyOrders,
} from '../examples/support/local-stack.mjs';
import { createFaultProxy } from './support/fault-proxy.mjs';

function startWorker(config, blockBeforeKafkaCommit = false) {
  const child = fork(new URL('./fixtures/materializer-process.mjs', import.meta.url), [], {
    stdio: ['ignore', 'pipe', 'pipe', 'ipc'],
    execArgv: [],
  });
  const events = [];
  let output = '';
  let exit;
  const listeners = new Set();
  for (const stream of [child.stdout, child.stderr]) {
    stream.on('data', (chunk) => {
      output = (output + chunk).slice(-32_768);
    });
  }
  child.on('message', (event) => {
    events.push(event);
    for (const listener of listeners) listener();
  });
  const exited = new Promise((resolve) => {
    const finish = (code, signal) => {
      if (exit) return;
      exit = { code, signal };
      for (const listener of listeners) listener();
      resolve(exit);
    };
    child.once('exit', finish);
    child.once('error', (error) => {
      output += String(error);
      finish(1, null);
    });
  });
  const waitFor = (predicate, from = 0, timeout = 60_000) =>
    new Promise((resolve, reject) => {
      const timer = setTimeout(() => finish(new Error(`Worker timed out: ${output}`)), timeout);
      const finish = (error, event) => {
        clearTimeout(timer);
        listeners.delete(check);
        if (error) reject(error);
        else resolve(event);
      };
      const check = () => {
        const failure = events.slice(from).find((event) => event.type === 'error');
        if (failure) return finish(new Error(failure.message));
        const event = events.slice(from).find(predicate);
        if (event) return finish(undefined, event);
        if (exit) finish(new Error(`Worker exited ${JSON.stringify(exit)}: ${output}`));
      };
      listeners.add(check);
      check();
    });
  child.send({ type: 'start', config, blockBeforeKafkaCommit });
  return {
    child,
    events,
    exited,
    waitFor,
    async kill() {
      if (!exit) child.kill('SIGKILL');
      return exited;
    },
    async stop() {
      if (!exit && child.connected) child.send({ type: 'stop' });
      const result = await Promise.race([exited, delay(30_000, undefined, { ref: false }).then(() => null)]);
      if (!result) {
        child.kill('SIGKILL');
        throw new Error('Worker did not stop');
      }
      assert.equal(result.code, 0, output);
    },
  };
}

async function waitForFault(fault, worker) {
  let timer;
  try {
    return await Promise.race([
      fault,
      worker.exited.then((result) => {
        throw new Error(`Worker exited before the fault: ${JSON.stringify(result)}`);
      }),
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error('Fault point was not reached')), 60_000);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

async function rowCount(stack) {
  let count = 0;
  for await (const row of (await stack.readTable()).scan()) {
    assert.ok(row);
    count += 1;
  }
  return count;
}

async function verifyEvolvedRows(stack, firstId, endId) {
  const table = await stack.readTable();
  assert.ok(
    table.schema.fields.some((field) => field.name === 'note'),
    'Missing evolved field',
  );
  let count = 0;
  for await (const row of table.scan()) {
    const id = Number(row.id);
    if (id >= firstId && id < endId) {
      assert.equal(row.note, 'updated');
      count += 1;
    }
  }
  assert.equal(count, endId - firstId);
}

async function groupOffsets(stack, reader) {
  const { topic, groupId } = stack.config.kafka;
  const response = await reader.fetchOffsets({ groupId, topics: [topic] });
  const partitions = response.find((entry) => entry.topic === topic)?.partitions ?? [];
  return Object.fromEntries(partitions.map(({ partition, offset }) => [partition, offset]));
}

test(
  'recovers real crashes, rebalances, and continues with schema changes',
  { timeout: 240_000 },
  async (t) => {
    const brokers = process.env.KAFKA_BROKERS?.split(',')
      .map((value) => value.trim())
      .filter(Boolean);
    const stack = await startLocalStack({ brokers });
    let proxy;
    let offsetReader;
    const workers = new Set();
    t.after(async () => {
      try {
        for (const worker of workers) await worker.kill();
        await proxy?.close();
      } finally {
        try {
          await offsetReader?.disconnect();
        } finally {
          await stack.close();
        }
      }
    });
    offsetReader = new Kafka({
      clientId: 'tableflow-recovery-check',
      brokers: stack.config.kafka.brokers,
      logLevel: logLevel.NOTHING,
    }).admin();
    await offsetReader.connect();
    proxy = await createFaultProxy(stack.catalogUrl);
    const launch = (config, block = false) => {
      const worker = startWorker(config, block);
      workers.add(worker);
      return worker;
    };

    let count = 90;
    await stack.sendOrders(0, count);
    await materializeUntil(stack.config, count);
    await verifyOrders(stack, count);

    for (const phase of ['before', 'after', 'before-kafka-commit']) {
      const offsets = await groupOffsets(stack, offsetReader);
      assert.equal(Object.keys(offsets).length, partitions);
      await stack.sendOrders(count, 45);
      const config =
        phase === 'before-kafka-commit'
          ? stack.config
          : { ...stack.config, catalog: { ...stack.config.catalog, url: proxy.url } };
      const fault = phase === 'before-kafka-commit' ? undefined : proxy.arm(phase);
      const worker = launch(config, phase === 'before-kafka-commit');
      if (fault) await waitForFault(fault, worker);
      else await worker.waitFor((event) => event.type === 'before-kafka-commit');
      assert.equal((await worker.kill()).signal, 'SIGKILL');
      const durable = await rowCount(stack);
      if (phase === 'before') assert.equal(durable, count);
      else assert.ok(durable > count && durable <= count + 45, `Unexpected durable rows at ${phase}`);
      assert.deepEqual(
        await groupOffsets(stack, offsetReader),
        offsets,
        'Kafka offsets advanced before the fault',
      );
      count += 45;
      await stack.sendOrders(count, 12);
      count += 12;
      const resumed = await materializeUntil(stack.config, count - durable);
      assert.equal(resumed.recordsWritten, BigInt(count - durable));
      await verifyOrders(stack, count);
    }

    const evolved = structuredClone(stack.config);
    evolved.sourceSchemas.value.schema.properties.note = { type: 'string' };
    const firstEvolvedId = count;
    await stack.sendOrders(count, 15, { note: 'updated' });
    await materializeUntil(evolved, 15);
    count += 15;
    await verifyOrders(stack, count);
    await verifyEvolvedRows(stack, firstEvolvedId, count);

    const concurrent = { ...evolved, catalog: { ...evolved.catalog, url: proxy.url } };
    const first = launch(concurrent);
    await first.waitFor((event) => event.type === 'assigned' && event.partitions.length === partitions);
    const reassignedFrom = first.events.length;
    const second = launch(concurrent);
    await second.waitFor((event) => event.type === 'assigned' && event.partitions.length > 0);
    await first.waitFor((event) => event.type === 'assigned' && event.partitions.length > 0, reassignedFrom);
    const simultaneousCommits = proxy.barrier(2);
    await stack.sendOrders(count, 90, { note: 'updated' });
    const commits = await waitForFault(simultaneousCommits, first);
    assert.equal(commits.length, 2);
    assert.equal(commits[0].parent, commits[1].parent);
    assert.equal(commits[0].requirement, commits[0].parent);
    assert.equal(commits[1].requirement, commits[1].parent);
    count += 90;
    const deadline = Date.now() + 60_000;
    const written = (worker) =>
      worker.events
        .filter((event) => event.type === 'committed')
        .reduce((sum, event) => sum + event.records, 0);
    while (written(first) + written(second) < 90) {
      const failure = [...first.events, ...second.events].find((event) => event.type === 'error');
      if (failure) throw new Error(failure.message);
      if (Date.now() >= deadline) throw new Error('Concurrent workers timed out');
      await delay(100);
    }
    assert.ok(written(first) > 0 && written(second) > 0, 'Both workers should own partitions');
    await Promise.all([first.stop(), second.stop()]);
    await verifyOrders(stack, count);
    await verifyEvolvedRows(stack, firstEvolvedId, count);

    await stack.client.send({
      topic: stack.config.kafka.topic,
      messages: Array.from({ length: partitions }, (_, partition) => ({
        partition,
        value: '{invalid json',
      })),
    });
    const skipping = structuredClone(evolved);
    skipping.table.recordFailureStrategy = 'SKIP';
    const skipped = await materializeUntil(skipping, partitions);
    assert.equal(skipped.recordsSkipped, BigInt(partitions));
    await verifyOrders(stack, count);
  },
);

test('uses position deletes for opted-in Iceberg UPSERTs', { timeout: 120_000 }, async (t) => {
  const stack = await startLocalStack();
  t.after(() => stack.close());
  const config = {
    ...stack.config,
    table: { ...stack.config.table, writeMode: 'UPSERT', icebergMergeOnRead: true },
  };
  const topic = config.kafka.topic;
  await stack.client.send({
    topic,
    messages: Array.from({ length: 50 }, (_, id) => ({
      partition: 0,
      key: 'key-' + id,
      value: JSON.stringify({ id, amount: id }),
    })),
  });
  await materializeUntil(config, 50);
  await stack.client.send({
    topic,
    messages: [
      { partition: 0, key: 'key-0', value: JSON.stringify({ id: 0, amount: 999 }) },
      { partition: 0, key: 'key-1', value: null },
    ],
  });
  await materializeUntil(config, 2);
  const table = await stack.readTable();
  assert.equal(table.properties()['write.merge.mode'], 'merge-on-read');
  const summary = table.currentSnapshot().summary;
  assert.ok(Number(summary['added-position-deletes']) >= 2);
  assert.equal(Number(summary['deleted-data-files'] ?? 0), 0);
  const rows = [];
  for await (const row of table.scan()) rows.push(row);
  assert.equal(rows.length, 49);
  assert.equal(Number(rows.find((row) => Number(row.id) === 0)?.amount), 999);
  assert.equal(
    rows.some((row) => Number(row.id) === 1),
    false,
  );
});

test('preserves Avro values in Iceberg and Delta tables', { timeout: 120_000 }, async (t) => {
  const stack = await startLocalStack();
  t.after(() => stack.close());
  const schema = {
    type: 'record',
    name: 'AvroOrder',
    fields: [
      { name: 'id', type: 'long' },
      { name: 'text', type: 'string' },
      { name: 'tags', type: { type: 'map', values: 'string' } },
      { name: 'single', type: 'float' },
      { name: 'double', type: 'double' },
      { name: 'payload', type: 'bytes' },
      { name: 'fixed', type: { type: 'fixed', name: 'Four', size: 4 } },
      { name: 'amount', type: { type: 'bytes', logicalType: 'decimal', precision: 8, scale: 2 } },
      { name: 'uuid', type: { type: 'fixed', name: 'Uuid', size: 16, logicalType: 'uuid' } },
    ],
  };
  const numbers = Buffer.alloc(12);
  numbers.writeFloatLE(-3.5, 0);
  numbers.writeDoubleLE(Math.PI, 4);
  const bytes = Buffer.concat([
    Buffer.from([2, 12]),
    Buffer.from('héllo'),
    Buffer.from([2, 4]),
    Buffer.from('é'),
    Buffer.from([8]),
    Buffer.from('😀'),
    Buffer.from([0]),
    numbers,
    Buffer.from([6, 0, 1, 255, 4, 5, 6, 7, 4, 4, 0xd2]),
    Buffer.from('550e8400e29b41d4a716446655440000', 'hex'),
  ]);
  const payload = Buffer.concat([Buffer.from([0, 0, 0, 0, 1]), bytes]);
  await stack.client.send({
    topic: stack.config.kafka.topic,
    messages: [{ partition: 0, value: payload }],
  });
  const schemaText = JSON.stringify(schema);
  const registry = {
    baseUrl: 'http://registry.test',
    fetch: async (url) => {
      const path = new URL(url).pathname;
      if (path === '/schemas/ids/1/versions') return Response.json([{ subject: 'orders-value', version: 1 }]);
      if (path === '/schemas/ids/1') return Response.json({ schemaType: 'AVRO', schema: schemaText });
      if (path === '/subjects/orders-value/versions/latest') {
        return Response.json({
          id: 1,
          subject: 'orders-value',
          version: 1,
          schemaType: 'AVRO',
          schema: schemaText,
        });
      }
      return Response.json({ message: 'Not found' }, { status: 404 });
    },
  };
  const config = {
    ...stack.config,
    sourceSchemas: undefined,
    schemaRegistry: registry,
    wireFormat: { value: 'CONFLUENT' },
  };
  await materializeUntil(config, 1, { signal: AbortSignal.timeout(60_000) });
  const icebergRows = [];
  for await (const row of (await stack.readTable()).scan()) icebergRows.push(row);

  const location = join(stack.root, 'delta');
  const deltaConfig = {
    ...config,
    kafka: { ...config.kafka, groupId: 'tableflow-avro-delta' },
    catalog: undefined,
    table: { namespace: ['analytics'], format: 'DELTA', writeMode: 'APPEND' },
    delta: { location, allowLocalFileIO: true },
  };
  await materializeUntil(deltaConfig, 1, { signal: AbortSignal.timeout(60_000) });
  const readOnly = async () => {
    throw new Error('Read-only file access');
  };
  const snapshot = await new DeltaTableWriter({
    location,
    fileIO: {
      read: (path) => readFile(path),
      async *listFiles(directory) {
        for (const name of await readdir(directory)) yield { path: join(directory, name), lastModifiedMs: 0 };
      },
      write: readOnly,
      writeIfAbsent: readOnly,
      delete: readOnly,
    },
    appId: `tableflow:${config.kafka.topic}:tableflow-avro-delta`,
    sourceTopic: config.kafka.topic,
  }).load();
  const deltaRows = [];
  for (const file of snapshot.activeFiles) {
    deltaRows.push(...(await decodeParquet(await readFile(join(location, file.path)), snapshot.schema)));
  }
  for (const rows of [icebergRows, deltaRows]) {
    assert.equal(rows.length, 1);
    const [row] = rows;
    assert.equal(String(row.id), '1');
    assert.equal(row.text, 'héllo');
    const tags = row.tags instanceof Map ? Object.fromEntries(row.tags) : row.tags;
    assert.deepEqual(tags, { é: '😀' });
    assert.equal(row.single, -3.5);
    assert.equal(row.double, Math.PI);
    assert.deepEqual([...row.payload], [0, 1, 255]);
    assert.deepEqual([...row.fixed], [4, 5, 6, 7]);
    assert.equal(Number(row.amount), 12.34);
    assert.equal(row.uuid, '550e8400-e29b-41d4-a716-446655440000');
  }
});

test('resumes idle partitions where the first worker started', { timeout: 120_000 }, async (t) => {
  const stack = await startLocalStack();
  t.after(() => stack.close());
  const { topic } = stack.config.kafka;
  const probe = stack.client.consumer({ groupId: 'position-support' });
  const supported = typeof probe.position === 'function';
  await probe.close();
  if (!supported) return t.skip('This kafka-platform release has no position()');

  let nextId = 0;
  const send = (partition) => {
    const id = nextId++;
    const message = { partition, value: JSON.stringify({ id, amount: 1 }) };
    return stack.client.send({ topic, messages: [message] }).then(() => id);
  };
  // Runs one worker until it commits, calling `produce` until then.
  const materialize = async (produce) => {
    const controller = new AbortController();
    const config = { ...stack.config, kafka: { ...stack.config.kafka, autoOffsetReset: 'latest' } };
    const worker = new TableflowMaterializer(config, {
      onEvent: (event) => event.type === 'committed' && controller.abort(),
    });
    const running = worker.run({ signal: controller.signal });
    while (!controller.signal.aborted && worker.status.state !== 'failed') {
      await Promise.race([running, delay(250)]);
      if (!controller.signal.aborted) await produce();
    }
    await running;
  };

  // The topic has history in every partition that a "latest" worker must not load.
  const history = new Set();
  for (let partition = 0; partition < partitions; partition += 1) history.add(await send(partition));
  await materialize(() => send(0));
  // Partitions 1 and 2 stayed idle, and receive their first records while no worker runs.
  const expected = [await send(1), await send(2)];
  await materialize(async () => {});

  const ids = new Map();
  for await (const row of (await stack.readTable()).scan()) {
    ids.set(Number(row.id), Number(row.cflt_metadata_partition));
  }
  assert.deepEqual(
    [...ids.keys()].filter((id) => history.has(id)),
    [],
    'Loaded records from before the first start',
  );
  assert.deepEqual(
    [...ids]
      .filter(([, partition]) => partition !== 0)
      .map(([id]) => id)
      .sort((a, b) => a - b),
    expected,
  );
});
