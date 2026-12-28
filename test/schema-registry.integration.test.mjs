import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createServer } from 'node:net';
import { existsSync } from 'node:fs';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { resolve } from 'node:path';
import test from 'node:test';
import { KafkaClient } from 'kafka-platform/client';
import { TableflowMaterializer } from '../dist/materializer.js';

const localRegistryCli = fileURLToPath(new URL('../node_modules/.bin/schema-registry', import.meta.url));
const registryCli = process.env.SCHEMA_REGISTRY_CLI
  ? resolve(process.env.SCHEMA_REGISTRY_CLI)
  : localRegistryCli;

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

function record(offset, value) {
  return {
    topic: 'orders',
    partition: 0,
    offset: BigInt(offset),
    leaderEpoch: 4,
    timestamp: 1_700_000_000n,
    key: Buffer.from('order'),
    value: Buffer.from(JSON.stringify(value)),
    headers: [],
  };
}

async function availablePort() {
  const listener = createServer();
  await new Promise((resolveListen, reject) => {
    listener.once('error', reject);
    listener.listen(0, '127.0.0.1', resolveListen);
  });
  const address = listener.address();
  assert.ok(address && typeof address === 'object');
  await new Promise((resolveClose, reject) =>
    listener.close((error) => (error ? reject(error) : resolveClose())),
  );
  return address.port;
}

async function waitForRegistry(baseUrl, child) {
  let stdout = '';
  let stderr = '';
  let lastResponse = '';
  let lastError = '';
  child.stdout.on('data', (chunk) => {
    stdout += chunk.toString();
  });
  child.stderr.on('data', (chunk) => {
    stderr += chunk.toString();
  });
  child.on('error', (error) => {
    stderr += error.message;
  });
  for (let attempt = 0; attempt < 200; attempt += 1) {
    if (child.exitCode !== null || child.signalCode !== null) {
      throw new Error(`Schema Registry exited early: ${stderr}`);
    }
    try {
      const response = await fetch(`${baseUrl}/subjects`);
      if (response.ok) return;
      lastResponse = response.status + ' ' + (await response.text());
    } catch (error) {
      lastError = error.message;
    }
    await delay(25);
  }
  throw new Error(`Schema Registry did not start: ${stdout} ${stderr} ${lastResponse} ${lastError}`);
}

async function registryRequest(baseUrl, path, body) {
  const response = await fetch(`${baseUrl}${path}`, {
    method: 'POST',
    headers: { 'content-type': 'application/vnd.schemaregistry.v1+json' },
    body: JSON.stringify(body),
  });
  const payload = await response.json();
  assert.equal(response.status, 200, JSON.stringify(payload));
  return payload;
}

test(
  'Tableflow evolves its Delta schema against a live Schema Registry',
  {
    skip:
      !process.env.SCHEMA_REGISTRY_CLI && !existsSync(localRegistryCli)
        ? 'Set SCHEMA_REGISTRY_CLI to run this check'
        : false,
  },
  async (t) => {
    assert.ok(existsSync(registryCli), 'Set SCHEMA_REGISTRY_CLI to the registry command');
    const port = await availablePort();
    const registryProcess = spawn(process.execPath, [registryCli], {
      env: {
        ...process.env,
        SCHEMA_REGISTRY_STORAGE: 'memory',
        SCHEMA_REGISTRY_HOST: '127.0.0.1',
        SCHEMA_REGISTRY_PORT: String(port),
      },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    t.after(async () => {
      if (registryProcess.exitCode !== null || registryProcess.signalCode !== null || !registryProcess.pid)
        return;
      const exited = once(registryProcess, 'exit');
      registryProcess.kill('SIGTERM');
      await Promise.race([exited, delay(5_000, undefined, { ref: false })]);
      if (registryProcess.exitCode === null && registryProcess.signalCode === null) {
        registryProcess.kill('SIGKILL');
        await exited;
      }
    });

    const baseUrl = `http://127.0.0.1:${port}`;
    await waitForRegistry(baseUrl, registryProcess);
    const subject = 'orders-value';
    const initialSchema = {
      schemaType: 'JSON',
      schema: JSON.stringify({
        type: 'object',
        properties: { id: { type: 'integer' } },
        required: ['id'],
        additionalProperties: false,
      }),
    };
    const evolvedSchema = {
      schemaType: 'JSON',
      schema: JSON.stringify({
        type: 'object',
        properties: {
          id: { type: 'integer' },
          note: { anyOf: [{ type: 'string' }, { type: 'null' }], default: null },
        },
        required: ['id'],
        additionalProperties: false,
      }),
    };
    const initialRegistration = await registryRequest(
      baseUrl,
      `/subjects/${subject}/versions`,
      initialSchema,
    );
    assert.equal(initialRegistration.version, 1);
    const compatibility = await registryRequest(
      baseUrl,
      `/compatibility/subjects/${subject}/versions/latest?verbose=true`,
      evolvedSchema,
    );
    assert.equal(compatibility.is_compatible, true, JSON.stringify(compatibility));

    const storage = memoryFileIO();
    const controller = new AbortController();
    let pollCount = 0;
    const commits = [];
    const consumer = {
      subscribe() {},
      async poll() {
        pollCount += 1;
        if (pollCount === 1) return [record(0, { id: 1 })];
        if (pollCount === 2) {
          const registration = await registryRequest(baseUrl, `/subjects/${subject}/versions`, evolvedSchema);
          assert.equal(registration.version, 2);
          return [record(1, { id: 2, note: 'added' })];
        }
        return [];
      },
      async commit(offsets) {
        commits.push(offsets);
        if (commits.length === 2) controller.abort();
      },
      async close() {},
    };
    t.mock.method(KafkaClient.prototype, 'describeCluster', async () => ({
      clusterId: 'tableflow-registry-integration',
    }));
    t.mock.method(KafkaClient.prototype, 'consumer', () => consumer);
    t.mock.method(KafkaClient.prototype, 'disconnect', () => {});

    const materializer = new TableflowMaterializer({
      kafka: { brokers: ['localhost:9092'], topic: 'orders', groupId: 'tableflow-registry-integration' },
      schemaRegistry: { baseUrl },
      schemaSubjects: { value: subject },
      wireFormat: { value: 'RAW' },
      delta: { location: '/warehouse/orders', fileIO: storage.io },
      table: { namespace: ['kafka'], format: 'DELTA', writeMode: 'APPEND' },
    });
    await materializer.run({ signal: controller.signal });

    assert.equal(materializer.status.recordsRead, 2n);
    assert.equal(materializer.status.recordsWritten, 2n);
    const logActions = [...storage.files.entries()]
      .filter(([path]) => path.includes('/_delta_log/') && path.endsWith('.json'))
      .flatMap(([, bytes]) =>
        new TextDecoder()
          .decode(bytes)
          .trim()
          .split(/\r?\n/u)
          .map((line) => JSON.parse(line)),
      );
    assert.ok(
      logActions.some((action) => action.metaData?.schemaString.includes('"name":"note"')),
      JSON.stringify({ logActions, files: [...storage.files.keys()] }),
    );
  },
);
