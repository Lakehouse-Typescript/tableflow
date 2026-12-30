import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { existsSync } from 'node:fs';
import { mkdir, mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { promisify } from 'node:util';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { KafkaBrokerServer, formatKafkaStorage, generateKafkaUuid } from 'kafka-platform';
import { KafkaClient } from 'kafka-platform/client';
import { decodeParquet } from 'iceberg-typescript/parquet';
import { RestCatalog } from 'iceberg-typescript';
import { DeltaTableWriter } from '../dist/delta/delta-table.js';
import { TableflowMaterializer } from '../dist/materializer.js';

const execute = promisify(execFile);

async function availablePort() {
  const server = createServer();
  await new Promise((resolveListen, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolveListen);
  });
  const address = server.address();
  assert.ok(address && typeof address === 'object');
  await new Promise((resolveClose, reject) =>
    server.close((error) => (error ? reject(error) : resolveClose())),
  );
  return address.port;
}

async function waitForService(url, child) {
  let output = '';
  const capture = (chunk) => (output = (output + chunk).slice(-32_768));
  child.stdout.on('data', capture);
  child.stderr.on('data', capture);
  const deadline = Date.now() + 30_000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null || child.signalCode !== null) throw new Error(`Service exited: ${output}`);
    try {
      if ((await fetch(url, { signal: AbortSignal.timeout(500) })).ok) return;
    } catch {
      // The registry is still starting.
    }
    await delay(100);
  }
  throw new Error(`Service did not start at ${url}: ${output}`);
}

async function stopService(child) {
  if (!child || child.exitCode !== null || child.signalCode !== null || !child.pid) return;
  const exited = once(child, 'exit');
  child.kill('SIGTERM');
  await Promise.race([exited, delay(5_000, undefined, { ref: false })]);
  if (child.exitCode === null && child.signalCode === null) {
    child.kill('SIGKILL');
    await exited;
  }
}

function fileIO() {
  return {
    read: (path) => readFile(path),
    write: (path, bytes) => writeFile(path, bytes, { flag: 'wx' }),
    async writeIfAbsent(path, bytes) {
      try {
        await writeFile(path, bytes, { flag: 'wx' });
        return true;
      } catch (error) {
        if (error.code === 'EEXIST') return false;
        throw error;
      }
    },
    delete: (path) => rm(path, { force: true }),
    async *listFiles(directory) {
      for (const name of await readdir(directory)) {
        yield { path: join(directory, name), lastModifiedMs: 0 };
      }
    },
  };
}

for (const format of ['DELTA', ...(process.env.ICEBERG_CATALOG_CLI ? ['ICEBERG'] : [])]) {
  test(
    `materializes Kafka updates and resumes from the ${format} checkpoint`,
    { timeout: 120_000 },
    async (t) => {
      const registryCli =
        process.env.SCHEMA_REGISTRY_CLI ??
        fileURLToPath(new URL('../node_modules/.bin/schema-registry', import.meta.url));
      assert.ok(existsSync(registryCli), 'Set SCHEMA_REGISTRY_CLI to the registry command');
      const root = await mkdtemp(join(tmpdir(), 'tableflow-kafka-'));
      let broker;
      let client;
      let registry;
      let catalog;
      t.after(async () => {
        client?.disconnect();
        await broker?.close();
        await stopService(registry);
        await stopService(catalog);
        await rm(root, { recursive: true, force: true });
      });

      const keyPath = join(root, 'controller.key');
      const certPath = join(root, 'controller.crt');
      await execute('openssl', [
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
      ]);
      const key = await readFile(keyPath);
      const cert = await readFile(certPath);
      const controllerPort = await availablePort();
      const logDirectory = join(root, 'broker');
      await formatKafkaStorage({
        logDirectory,
        clusterId: generateKafkaUuid(),
        nodeId: 1,
        controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: controllerPort },
      });
      broker = new KafkaBrokerServer({
        host: '127.0.0.1',
        controllerBindHost: '127.0.0.1',
        port: 0,
        logDirectory,
        controllerTls: { key, cert, ca: cert, requestCert: true, rejectUnauthorized: true },
        groupInitialRebalanceDelayMs: 0,
        controlledShutdownEnable: false,
      });
      const address = await broker.start();
      const bootstrap = `${address.host}:${address.port}`;
      client = new KafkaClient({ brokers: [bootstrap] });
      const created = await client.createTopics({
        topics: ['orders', 'orders.rejected'].map((name) => ({
          name,
          numPartitions: 1,
          replicationFactor: 1,
        })),
      });
      assert.deepEqual(
        created.topics.map((topic) => topic.errorCode),
        [0, 0],
      );

      const registryPort = await availablePort();
      const registryUrl = `http://127.0.0.1:${registryPort}`;
      registry = spawn(process.execPath, [resolve(registryCli)], {
        env: {
          ...process.env,
          SCHEMA_REGISTRY_STORAGE: 'memory',
          SCHEMA_REGISTRY_HOST: '127.0.0.1',
          SCHEMA_REGISTRY_PORT: String(registryPort),
        },
        stdio: ['ignore', 'pipe', 'pipe'],
      });
      await waitForService(`${registryUrl}/subjects`, registry);
      const register = async (properties) => {
        const response = await fetch(`${registryUrl}/subjects/orders-value/versions`, {
          method: 'POST',
          headers: { 'content-type': 'application/vnd.schemaregistry.v1+json' },
          body: JSON.stringify({
            schemaType: 'JSON',
            schema: JSON.stringify({
              type: 'object',
              properties,
              required: ['id'],
              additionalProperties: false,
            }),
          }),
        });
        const body = await response.json();
        assert.equal(response.status, 200, JSON.stringify(body));
        return body.id;
      };
      const frame = (id, json) => {
        const header = Buffer.alloc(5);
        header.writeUInt32BE(id, 1);
        return Buffer.concat([header, Buffer.from(json)]);
      };
      const send = (messages) => client.send({ topic: 'orders', messages });
      const location = join(root, 'table');
      let catalogUrl;
      const token = 'tableflow-local-integration-token-123456';
      if (format === 'DELTA') {
        await mkdir(join(location, '_delta_log'), { recursive: true });
      } else {
        catalogUrl = `http://127.0.0.1:${await availablePort()}`;
        catalog = spawn(process.execPath, [resolve(process.env.ICEBERG_CATALOG_CLI), 'serve'], {
          env: {
            ...process.env,
            ICEBERG_BEARER_TOKEN: token,
            ICEBERG_HOST: '127.0.0.1',
            ICEBERG_PORT: new URL(catalogUrl).port,
            ICEBERG_DATABASE: join(root, 'catalog.sqlite'),
            ICEBERG_WAREHOUSE: join(root, 'warehouse'),
          },
          stdio: ['ignore', 'pipe', 'pipe'],
        });
        await waitForService(`${catalogUrl}/health`, catalog);
      }
      const config = {
        kafka: { brokers: [bootstrap], topic: 'orders', groupId: 'tableflow-integration' },
        schemaRegistry: { baseUrl: registryUrl },
        wireFormat: { value: 'CONFLUENT' },
        ...(format === 'DELTA'
          ? { delta: { location, allowLocalFileIO: true } }
          : { catalog: { url: catalogUrl, token, allowLocalFileIO: true } }),
        table: {
          namespace: ['kafka'],
          format,
          writeMode: 'UPSERT',
          recordFailureStrategy: 'DEAD_LETTER',
          deadLetterTopic: 'orders.rejected',
        },
      };
      const materialize = async (expected) => {
        const controller = new AbortController();
        let count = 0;
        const timer = setTimeout(() => controller.abort(), 20_000);
        const worker = new TableflowMaterializer(config, {
          onEvent(event) {
            if (event.type === 'committed') {
              count += event.records;
              if (count >= expected) controller.abort();
            }
          },
        });
        try {
          await worker.run({ signal: controller.signal });
          assert.equal(count, expected, `Worker stopped early: ${worker.status.lastError}`);
          return worker.status;
        } finally {
          clearTimeout(timer);
        }
      };

      const first = await register({ id: { type: 'integer' } });
      await send([
        { key: Buffer.from('a'), value: frame(first, '{"id":1}') },
        { key: Buffer.from('b'), value: frame(first, '{"id":2}') },
        { key: Buffer.from('a'), value: Buffer.from([0xff, 0x00]) },
      ]);
      const initial = await materialize(3);
      assert.equal(initial.recordsWritten, 2n);
      assert.equal(initial.recordsSkipped, 1n);
      assert.equal(initial.lastSkippedRecord.deadLetterTopic, 'orders.rejected');

      const second = await register({
        id: { type: 'integer' },
        note: { oneOf: [{ type: 'null' }, { type: 'string', minLength: 2 }], description: 'Comment' },
        amount: { anyOf: [{ type: 'number' }, { type: 'null' }], default: null },
        tags: { type: 'array', items: { anyOf: [{ type: 'null' }, { type: 'string' }] } },
      });
      await send([
        {
          key: Buffer.from('a'),
          value: frame(second, '{"id":1,"note":"updated","amount":0e+12,"tags":["blue",null]}'),
        },
        { key: Buffer.from('b'), value: null },
      ]);
      const resumed = await materialize(2);
      assert.equal(resumed.recordsWritten, 1n);
      assert.equal(resumed.tombstonesDeleted, 1n);
      assert.equal(resumed.recordsSkipped, 0n);
      const reader = client.consumer({ groupId: 'read-rejections', autoOffsetReset: 'earliest' });
      try {
        await reader.subscribe(['orders.rejected']);
        const signal = AbortSignal.timeout(10_000);
        let received = [];
        while (!received.length) received = await reader.poll({ signal });
        assert.equal(received.length, 1);
        const envelope = JSON.parse(Buffer.from(received[0].value).toString());
        assert.equal(envelope.topic, 'orders');
        assert.equal(envelope.offset, '2');
        assert.equal(envelope.error.code, 'KAFKA_RECORD_INVALID');
        assert.deepEqual(Buffer.from(envelope.valueBase64, 'base64'), Buffer.from([0xff, 0x00]));
        assert.deepEqual(JSON.parse(Buffer.from(received[0].key).toString()), [
          envelope.clusterId,
          config.kafka.groupId,
          'orders',
          0,
          '2',
        ]);
      } finally {
        await reader.close();
      }
      const rows = [];
      if (format === 'DELTA') {
        const snapshot = await new DeltaTableWriter({
          location,
          fileIO: fileIO(),
          appId: 'tableflow:orders:tableflow-integration',
          sourceTopic: 'orders',
        }).load();
        assert.equal(snapshot.sourceOffsets.get('orders\u00000').nextOffset, 5n);
        for (const file of snapshot.activeFiles) {
          rows.push(...(await decodeParquet(await readFile(join(location, file.path)), snapshot.schema)));
        }
      } else {
        const connected = await RestCatalog.connect(catalogUrl, { token, allowLocalFileIO: true });
        const table = await connected.loadTable({ namespace: ['kafka'], name: 'orders' });
        assert.ok(table.schema.fields.some((field) => field.name === 'note'));
        assert.match(table.currentSnapshot().summary['tableflow.kafka.offsets'], /"nextOffset":"5"/u);
        for await (const row of table.scan()) rows.push(row);
      }
      assert.equal(rows.length, 1);
      assert.equal(rows[0].note, 'updated');
      assert.equal(rows[0].amount, 0);
      assert.deepEqual(rows[0].tags, ['blue', null]);
      assert.equal(rows[0].cflt_key, Buffer.from('a').toString('base64'));
    },
  );
}
