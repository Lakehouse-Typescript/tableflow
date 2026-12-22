import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdir, mkdtemp, readFile, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { promisify } from 'node:util';
import { KafkaBrokerServer, formatKafkaStorage, generateKafkaUuid } from 'kafka-platform';
import { KafkaClient } from 'kafka-platform/client';
import { RestCatalog } from 'iceberg-typescript';
import { TableflowMaterializer } from '../../dist/index.js';

const execute = promisify(execFile);
const token = 'tableflow-local-example-token-123456789';
export const partitions = 3;

async function freePort() {
  const server = createServer();
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address();
  await new Promise((resolveClose, reject) =>
    server.close((error) => (error ? reject(error) : resolveClose())),
  );
  return address.port;
}

async function stopProcess(child) {
  if (!child || child.exitCode !== null || child.signalCode !== null || !child.pid) return;
  const exited = once(child, 'exit');
  child.kill('SIGTERM');
  await Promise.race([exited, delay(5_000, undefined, { ref: false })]);
  if (child.exitCode === null && child.signalCode === null) {
    child.kill('SIGKILL');
    await exited;
  }
}

async function waitForCatalog(url, child) {
  let output = '';
  const capture = (chunk) => {
    output = (output + chunk).slice(-32_768);
  };
  child.stdout.on('data', capture);
  child.stderr.on('data', capture);
  let startError;
  child.on('error', (error) => {
    startError = error;
  });
  for (let attempt = 0; attempt < 300; attempt += 1) {
    if (startError || child.exitCode !== null || child.signalCode !== null) {
      throw new Error(`Catalog exited before starting: ${startError ?? output}`);
    }
    try {
      if ((await fetch(`${url}/health`, { signal: AbortSignal.timeout(500) })).ok) return;
    } catch {
      // The catalog is starting.
    }
    await delay(100);
  }
  throw new Error(`Catalog did not start: ${output}`);
}

async function catalogExecutable(root) {
  if (process.env.ICEBERG_CATALOG_CLI) return resolve(process.env.ICEBERG_CATALOG_CLI);
  const prefix = join(root, 'catalog-tools');
  await mkdir(prefix);
  await execute(
    'npm',
    [
      'install',
      '--prefix',
      prefix,
      '--no-save',
      '--ignore-scripts',
      '--no-audit',
      '--no-fund',
      'iceberg-catalog@>=0.6.1',
    ],
    { timeout: 180_000, maxBuffer: 8 * 1024 * 1024 },
  );
  return join(prefix, 'node_modules', 'iceberg-catalog', 'dist', 'cli.js');
}

export function amountFor(id) {
  return (id % 10_000) + 100;
}

async function startEmbeddedBroker(root) {
  const keyPath = join(root, 'controller.key');
  const certPath = join(root, 'controller.crt');
  await execute(
    'openssl',
    [
      'req',
      '-x509',
      '-newkey',
      'rsa:2048',
      '-nodes',
      '-keyout',
      keyPath,
      '-out',
      certPath,
      '-days',
      '1',
      '-subj',
      '/CN=localhost',
      '-addext',
      'subjectAltName=IP:127.0.0.1',
      '-addext',
      'basicConstraints=critical,CA:TRUE',
      '-addext',
      'extendedKeyUsage=serverAuth,clientAuth',
    ],
    { timeout: 30_000 },
  );
  const [key, cert, controllerPort] = await Promise.all([readFile(keyPath), readFile(certPath), freePort()]);
  const logDirectory = join(root, 'kafka');
  await formatKafkaStorage({
    logDirectory,
    clusterId: generateKafkaUuid(),
    nodeId: 1,
    controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: controllerPort },
  });
  const broker = new KafkaBrokerServer({
    host: '127.0.0.1',
    controllerBindHost: '127.0.0.1',
    port: 0,
    logDirectory,
    controllerTls: { key, cert, ca: cert, requestCert: true, rejectUnauthorized: true },
    controlledShutdownEnable: false,
    groupInitialRebalanceDelayMs: 0,
  });
  try {
    const address = await broker.start();
    return { broker, brokers: [`${address.host}:${address.port}`] };
  } catch (error) {
    await broker.close().catch(() => {});
    throw error;
  }
}

export async function startLocalStack({ brokers: externalBrokers } = {}) {
  const root = await mkdtemp(join(tmpdir(), 'tableflow-example-'));
  const topic = externalBrokers?.length ? `tableflow-orders-${randomUUID()}` : 'orders';
  let broker;
  let client;
  let catalog;
  let topicCreated = false;
  let closed = false;
  const close = async () => {
    if (closed) return;
    closed = true;
    try {
      if (externalBrokers?.length && topicCreated) await client.deleteTopics({ topics: [topic] });
    } finally {
      client?.disconnect();
      try {
        await broker?.close();
      } finally {
        try {
          await stopProcess(catalog);
        } finally {
          await rm(root, { recursive: true, force: true });
        }
      }
    }
  };
  try {
    const [cli, catalogPort] = await Promise.all([catalogExecutable(root), freePort()]);
    let brokers = externalBrokers;
    if (!brokers?.length) {
      const embedded = await startEmbeddedBroker(root);
      broker = embedded.broker;
      brokers = embedded.brokers;
    }
    client = new KafkaClient({ brokers });
    const created = await client.createTopics({
      topics: [{ name: topic, numPartitions: partitions, replicationFactor: 1 }],
    });
    assert.equal(created.topics[0].errorCode, 0, 'Could not create the orders topic');
    topicCreated = true;

    const catalogUrl = `http://127.0.0.1:${catalogPort}`;
    const env = { ...process.env };
    for (const key of Object.keys(env)) if (key.startsWith('ICEBERG_')) delete env[key];
    Object.assign(env, {
      ICEBERG_BEARER_TOKEN: token,
      ICEBERG_HOST: '127.0.0.1',
      ICEBERG_PORT: String(catalogPort),
      ICEBERG_DATABASE: join(root, 'catalog.sqlite'),
      ICEBERG_WAREHOUSE: join(root, 'warehouse'),
    });
    catalog = spawn(process.execPath, [cli, 'serve'], { env, stdio: ['ignore', 'pipe', 'pipe'] });
    await waitForCatalog(catalogUrl, catalog);

    const config = {
      kafka: { brokers, topic, groupId: externalBrokers?.length ? topic : 'tableflow-example' },
      sourceSchemas: {
        value: {
          type: 'JSON',
          schema: {
            type: 'object',
            properties: { id: { type: 'integer' }, amount: { type: 'integer' } },
            required: ['id', 'amount'],
            additionalProperties: false,
          },
        },
      },
      catalog: { url: catalogUrl, token, allowLocalFileIO: true },
      table: {
        namespace: ['analytics'],
        name: 'orders',
        format: 'ICEBERG',
        writeMode: 'APPEND',
        batch: { maxRecords: 500, maxWaitMs: 200 },
      },
      consumer: { groupProtocol: 'classic', sessionTimeoutMs: 6_000, heartbeatIntervalMs: 1_000 },
    };
    const sendOrders = async (start, count, extra = {}) => {
      for (let offset = 0; offset < count; offset += 1_000) {
        const messages = Array.from({ length: Math.min(1_000, count - offset) }, (_, index) => {
          const id = start + offset + index;
          return {
            key: `order-${id}`,
            partition: id % partitions,
            value: JSON.stringify({ id, amount: amountFor(id), ...extra }),
          };
        });
        await client.send({ topic, messages });
      }
    };
    const readTable = async () => {
      const catalog = await RestCatalog.connect(catalogUrl, { token, allowLocalFileIO: true });
      return catalog.loadTable({ namespace: ['analytics'], name: 'orders' });
    };
    return { root, config, catalogUrl, token, client, sendOrders, readTable, close };
  } catch (error) {
    await close();
    throw error;
  }
}

export async function materializeUntil(config, expected, { signal } = {}) {
  const controller = new AbortController();
  const combined = signal ? AbortSignal.any([signal, controller.signal]) : controller.signal;
  let records = 0;
  const worker = new TableflowMaterializer(config, {
    onEvent(event) {
      if (event.type === 'committed') {
        records += event.records;
        if (records >= expected) controller.abort();
      }
    },
  });
  const timeoutMs = Math.min(2_147_483_647, Math.max(120_000, expected * 12));
  const timer = setTimeout(() => controller.abort(new Error('Materialization timed out')), timeoutMs);
  try {
    await worker.run({ signal: combined });
    assert.equal(
      records,
      expected,
      `Worker stopped early: ${worker.status.lastError ?? combined.reason ?? 'unknown reason'}`,
    );
    return worker.status;
  } finally {
    clearTimeout(timer);
  }
}

export async function verifyOrders(stack, count) {
  const table = await stack.readTable();
  const ids = new Set();
  const offsets = new Set();
  let sum = 0n;
  for await (const row of table.scan()) {
    const id = Number(row.id);
    const partition = Number(row.cflt_metadata_partition);
    const offset = String(row.cflt_metadata_offset);
    assert.ok(Number.isSafeInteger(id) && id >= 0 && id < count, `Unexpected order ${id}`);
    assert.equal(partition, id % partitions);
    assert.equal(offset, String(Math.floor(id / partitions)));
    assert.equal(BigInt(row.amount), BigInt(amountFor(id)));
    assert.ok(!ids.has(id), `Duplicate order ${id}`);
    assert.ok(!offsets.has(`${partition}:${offset}`), `Duplicate Kafka offset ${partition}:${offset}`);
    ids.add(id);
    offsets.add(`${partition}:${offset}`);
    sum += BigInt(row.amount);
  }
  assert.equal(ids.size, count);
  let expectedSum = 0n;
  for (let id = 0; id < count; id += 1) expectedSum += BigInt(amountFor(id));
  assert.equal(sum, expectedSum);
  return {
    rows: ids.size,
    uniqueOffsets: offsets.size,
    amountSum: sum.toString(),
    snapshots: table.metadata.snapshots?.length ?? 0,
  };
}
