import assert from 'node:assert/strict';
import test from 'node:test';
import { decodeParquet } from 'iceberg-typescript/parquet';
import { defineSchema } from 'iceberg-typescript';
import { DeltaTableWriter } from '../dist/delta-table.js';

const location = '/warehouse/orders';
const schema = defineSchema([
  { name: 'cflt_key', type: 'string', required: true },
  { name: 'partition', type: 'int', required: true },
  { name: 'value', type: 'string', required: false },
]);

function memoryFileIO({ getFileVersion = false, onWrite, onDelete } = {}) {
  const files = new Map();
  const io = {
    async read(path, signal) {
      signal?.throwIfAborted();
      const bytes = files.get(path);
      if (!bytes) throw new Error(`ENOENT: ${path}`);
      return Uint8Array.from(bytes);
    },
    async write(path, bytes, signal) {
      signal?.throwIfAborted();
      if (onWrite) await onWrite(path, Uint8Array.from(bytes), files);
      if (files.has(path)) throw new Error(`already exists: ${path}`);
      files.set(path, Uint8Array.from(bytes));
    },
    async delete(path) {
      if (onDelete) await onDelete(path);
      files.delete(path);
    },
    async *listFiles(directory, signal) {
      signal?.throwIfAborted();
      const prefix = `${directory}/`;
      const found = [...files.keys()].filter((path) => path.startsWith(prefix));
      if (found.length === 0) throw new Error(`ENOENT: ${directory}`);
      for (const path of found) yield { path, lastModifiedMs: 0 };
    },
  };
  if (getFileVersion) {
    io.getFileVersion = async (path, signal) => {
      signal?.throwIfAborted();
      return files.has(path) ? { version: String(files.get(path).byteLength), lastModifiedMs: 0 } : undefined;
    };
  }
  return { io, files };
}

function writerFor(fileIO, options = {}) {
  return new DeltaTableWriter({ location, fileIO, appId: 'tests:orders', ...options });
}

function checkpoint(nextOffset, topic = 'orders', partition = 0) {
  return new Map([[`${topic}\u0000${partition}`, { topic, partition, nextOffset: BigInt(nextOffset) }]]);
}

function bytes(text) {
  return new TextEncoder().encode(text);
}

function logPath(version) {
  return `${location}/_delta_log/${String(version).padStart(20, '0')}.json`;
}

function addCommit(files, version, actions) {
  files.set(logPath(version), bytes(`${actions.map((action) => JSON.stringify(action)).join('\n')}\n`));
}

async function activeRows(fileIO, snapshot) {
  const rows = [];
  for (const file of snapshot.activeFiles) {
    rows.push(...await decodeParquet(await fileIO.read(`${location}/${file.path}`), snapshot.schema));
  }
  return rows;
}

test('creates a Delta table, appends Parquet rows, and makes checkpoints idempotent', async () => {
  const { io, files } = memoryFileIO();
  const writer = writerFor(io);
  assert.equal(await writer.load(), undefined);
  assert.deepEqual(await writer.ensureSchema(schema), schema);
  assert.ok(files.has(logPath(0)));

  const source = checkpoint(2);
  await writer.append([{ cflt_key: 'k1', partition: 0, value: 'first' }], source);
  const snapshot = await writer.load();
  assert.equal(snapshot.version, 1n);
  assert.equal(snapshot.activeFiles.length, 1);
  assert.equal(snapshot.sourceOffsets.get('orders\u00000').nextOffset, 2n);
  assert.deepEqual(await activeRows(io, snapshot), [{ cflt_key: 'k1', partition: 0, value: 'first' }]);

  await writer.append([{ cflt_key: 'k2', partition: 0, value: 'duplicate' }], source);
  const unchanged = await writer.load();
  assert.equal(unchanged.version, 1n);
  assert.equal(unchanged.activeFiles.length, 1);
  await writer.append([], checkpoint(3));
  assert.equal((await writer.load()).version, 2n);
  assert.equal((await writer.load()).activeFiles.length, 1);
});

test('merges Delta upserts, applies tombstones, and replaces active files', async () => {
  const { io } = memoryFileIO();
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  await writer.append([
    { cflt_key: 'k1', partition: 0, value: 'old' },
    { cflt_key: 'k2', partition: 0, value: 'remove' },
  ], checkpoint(2));
  await writer.upsert(
    [{ cflt_key: 'k1', partition: 0, value: 'new' }, { cflt_key: 'k3', partition: 1, value: 'insert' }],
    [{ cflt_key: 'k2', partition: 0 }],
    ['cflt_key', 'partition'],
    checkpoint(3),
  );
  const snapshot = await writer.load();
  assert.equal(snapshot.version, 2n);
  assert.equal(snapshot.activeFiles.length, 1);
  assert.deepEqual(await activeRows(io, snapshot), [
    { cflt_key: 'k1', partition: 0, value: 'new' },
    { cflt_key: 'k3', partition: 1, value: 'insert' },
  ]);
});

test('adds nullable schema fields and keeps prior field IDs', async () => {
  const { io } = memoryFileIO();
  const writer = writerFor(io);
  const initial = defineSchema([{ name: 'id', type: 'long', required: true }]);
  await writer.ensureSchema(initial);
  const expanded = defineSchema([
    { name: 'id', type: 'long', required: true },
    { name: 'note', type: 'string', required: false },
  ]);
  const updated = await writer.ensureSchema(expanded);
  assert.equal(updated.fields.length, 2);
  assert.equal(updated.fields[0].id, initial.fields[0].id);
  assert.equal((await writer.load()).version, 1n);
  await assert.rejects(writer.ensureSchema(defineSchema([
    { name: 'id', type: 'long', required: true },
    { name: 'note', type: 'string', required: false },
    { name: 'required', type: 'boolean', required: true },
  ])), { code: 'SCHEMA_EVOLUTION_REQUIRED' });
});

test('validates writer configuration and reports missing or failed logs', async () => {
  const { io } = memoryFileIO();
  assert.throws(() => new DeltaTableWriter({ location: ' ', fileIO: io, appId: 'id' }), { code: 'INVALID_CONFIG' });
  assert.throws(() => new DeltaTableWriter({ location, fileIO: io, appId: ' ' }), { code: 'INVALID_CONFIG' });
  assert.throws(() => new DeltaTableWriter({ location, fileIO: { read() {}, write() {}, delete() {} }, appId: 'id' }), { code: 'INVALID_CONFIG' });
  assert.equal(await writerFor(io).load(), undefined);

  const failedIO = { ...io, listFiles: async function* () { throw new Error('permission denied'); } };
  await assert.rejects(writerFor(failedIO).load(), { code: 'MATERIALIZATION_FAILED' });
});

test('rejects malformed transaction logs, missing commits, unsupported capabilities, and invalid UPSERT rows', async () => {
  const malformed = memoryFileIO();
  malformed.files.set(logPath(0), bytes('{'));
  await assert.rejects(writerFor(malformed.io).load(), { code: 'KAFKA_RECORD_INVALID' });

  const invalidAction = memoryFileIO();
  invalidAction.files.set(logPath(0), bytes('null\n'));
  await assert.rejects(writerFor(invalidAction.io).load(), { code: 'KAFKA_RECORD_INVALID' });

  const missing = memoryFileIO();
  addCommit(missing.files, 1, []);
  await assert.rejects(writerFor(missing.io).load(), { code: 'SCHEMA_UNSUPPORTED' });

  const missingVersion = memoryFileIO();
  await writerFor(missingVersion.io).ensureSchema(schema);
  addCommit(missingVersion.files, 2, []);
  await assert.rejects(writerFor(missingVersion.io).load(), { code: 'SCHEMA_UNSUPPORTED' });

  const invalidProtocol = memoryFileIO();
  addCommit(invalidProtocol.files, 0, [{ protocol: { minReaderVersion: 1 } }]);
  await assert.rejects(writerFor(invalidProtocol.io).load(), { code: 'KAFKA_RECORD_INVALID' });

  for (const action of [
    { protocol: { minReaderVersion: 2, minWriterVersion: 2 } },
    { metaData: { id: 'id', format: { provider: 'delta', options: {} }, schemaString: '{}', partitionColumns: [], configuration: {} } },
    { metaData: { id: 'id', format: { provider: 'parquet', options: {} }, schemaString: '{}', partitionColumns: [], configuration: { 'delta.enableChangeDataFeed': 'true' } } },
    { metaData: { id: 'id', format: { provider: 'parquet', options: {} }, schemaString: '{}', partitionColumns: ['p'], configuration: {} } },
  ]) {
    const unsupported = memoryFileIO();
    addCommit(unsupported.files, 0, [
      { protocol: { minReaderVersion: 1, minWriterVersion: 2 } },
      { metaData: { id: 'id', format: { provider: 'parquet', options: {} }, schemaString: JSON.stringify({ type: 'struct', fields: [] }), partitionColumns: [], configuration: {} } },
    ]);
    addCommit(unsupported.files, 1, [action]);
    await assert.rejects(writerFor(unsupported.io).load(), { code: 'SCHEMA_UNSUPPORTED' });
  }

  const upsert = memoryFileIO();
  const upsertWriter = writerFor(upsert.io);
  await upsertWriter.ensureSchema(schema);
  await assert.rejects(upsertWriter.upsert([{
    cflt_key: 'key', partition: 'zero', value: 'bad',
  }], [], ['cflt_key', 'partition'], checkpoint(1)), { code: 'KAFKA_RECORD_INVALID' });
});

test('loads file versions incrementally and validates checkpoint and action data', async () => {
  const { io, files } = memoryFileIO({ getFileVersion: true });
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  const first = await writer.load();
  addCommit(files, 1, [{ commitInfo: { userMetadata: '[{"topic":"orders","partition":0,"nextOffset":"4"}]' } }]);
  const refreshed = await writer.load();
  assert.equal(refreshed.version, 1n);
  assert.equal(refreshed.sourceOffsets.get('orders\u00000').nextOffset, 4n);
  assert.equal(first.version, 0n);

  const invalidCheckpoint = memoryFileIO();
  await writerFor(invalidCheckpoint.io).ensureSchema(schema);
  addCommit(invalidCheckpoint.files, 1, [{ commitInfo: { userMetadata: '{' } }]);
  await assert.rejects(writerFor(invalidCheckpoint.io).load(), { code: 'KAFKA_RECORD_INVALID' });

  const invalidCoordinates = memoryFileIO();
  await writerFor(invalidCoordinates.io).ensureSchema(schema);
  addCommit(invalidCoordinates.files, 1, [{ commitInfo: { userMetadata: '[{"topic":"orders","partition":-1,"nextOffset":"x"}]' } }]);
  await assert.rejects(writerFor(invalidCoordinates.io).load(), { code: 'KAFKA_RECORD_INVALID' });

  const nonArrayCheckpoint = memoryFileIO();
  await writerFor(nonArrayCheckpoint.io).ensureSchema(schema);
  addCommit(nonArrayCheckpoint.files, 1, [{ commitInfo: { userMetadata: '{}' } }]);
  await assert.rejects(writerFor(nonArrayCheckpoint.io).load(), { code: 'KAFKA_RECORD_INVALID' });

  const badAdd = memoryFileIO();
  await writerFor(badAdd.io).ensureSchema(schema);
  addCommit(badAdd.files, 1, [{ add: { path: 4 } }]);
  await assert.rejects(writerFor(badAdd.io).load(), { code: 'KAFKA_RECORD_INVALID' });

  const badMetadata = memoryFileIO();
  addCommit(badMetadata.files, 0, [{ metaData: { id: 'id', schemaString: '{}', partitionColumns: [], format: { provider: 'parquet', options: {} }, configuration: { invalid: 3 } } }]);
  await assert.rejects(writerFor(badMetadata.io).load(), { code: 'KAFKA_RECORD_INVALID' });

  const badFeatures = memoryFileIO();
  addCommit(badFeatures.files, 0, [
    { protocol: { minReaderVersion: 1, minWriterVersion: 2, readerFeatures: [1] } },
    { metaData: { id: 'id', schemaString: JSON.stringify({ type: 'struct', fields: [] }), partitionColumns: [], format: { provider: 'parquet', options: {} }, configuration: {} } },
  ]);
  await assert.rejects(writerFor(badFeatures.io).load(), { code: 'KAFKA_RECORD_INVALID' });

  const incompleteMetadata = memoryFileIO();
  addCommit(incompleteMetadata.files, 0, [{ protocol: { minReaderVersion: 1, minWriterVersion: 2 } }]);
  await assert.rejects(writerFor(incompleteMetadata.io).load(), { code: 'KAFKA_RECORD_INVALID' });

  const missingProtocol = memoryFileIO();
  addCommit(missingProtocol.files, 0, [{ metaData: { id: 'id', schemaString: JSON.stringify({ type: 'struct', fields: [] }), partitionColumns: [], format: { provider: 'parquet', options: {} }, configuration: {} } }]);
  await assert.rejects(writerFor(missingProtocol.io).load(), { code: 'KAFKA_RECORD_INVALID' });
});

test('recovers commit races, cleans orphan data files, and honors abort signals', async () => {
  let injected = false;
  const raced = memoryFileIO({
    onWrite: async (path, data, files) => {
      if (path === logPath(1) && !injected) {
        injected = true;
        files.set(path, data);
        throw new Error('write response lost');
      }
    },
  });
  const writer = writerFor(raced.io);
  await writer.ensureSchema(schema);
  await writer.append([{ cflt_key: 'k1', partition: 0, value: 'first' }], checkpoint(1));
  assert.equal((await writer.load()).version, 1n);

  const controller = new AbortController();
  controller.abort();
  await assert.rejects(writer.append([], checkpoint(2), controller.signal), { name: 'AbortError' });

  const orphanFiles = memoryFileIO({
    onWrite: async (path, data, files) => {
      if (path === logPath(1) && !files.has(path)) {
        files.set(path, data);
        throw new Error('lost commit acknowledgment');
      }
    },
  });
  const orphanWriter = writerFor(orphanFiles.io);
  await orphanWriter.ensureSchema(schema);
  await orphanWriter.append([{ cflt_key: 'k1', partition: 0, value: 'first' }], checkpoint(1));
  assert.equal((await orphanWriter.load()).activeFiles.length, 1);
});

test('recovers table initialization races and rejects repeated commit conflicts', async () => {
  let initialized = false;
  const initializationRace = memoryFileIO({
    onWrite: async (path, data, files) => {
      if (path === logPath(0) && !initialized) {
        initialized = true;
        files.set(path, data);
        throw new Error('another writer created the table');
      }
    },
  });
  assert.deepEqual(await writerFor(initializationRace.io).ensureSchema(schema), schema);

  const initializationFailure = memoryFileIO({
    onWrite: async (path) => {
      if (path === logPath(0)) throw new Error('storage unavailable');
    },
  });
  await assert.rejects(writerFor(initializationFailure.io).ensureSchema(schema), { code: 'MATERIALIZATION_FAILED' });

  let conflicts = 0;
  const changing = memoryFileIO({
    onWrite: async (path, _data, files) => {
      const match = /\/(\d{20})\.json$/u.exec(path);
      if (!match || BigInt(match[1]) === 0n || conflicts >= 5) return;
      conflicts += 1;
      files.set(path, bytes(`${JSON.stringify({ commitInfo: { userMetadata: '[]' } })}\n`));
      throw new Error('concurrent commit');
    },
  });
  const changingWriter = writerFor(changing.io);
  await changingWriter.ensureSchema(schema);
  await assert.rejects(
    changingWriter.append([{ cflt_key: 'k', partition: 0, value: 'v' }], checkpoint(1)),
    { code: 'MATERIALIZATION_FAILED', message: /changed repeatedly/u },
  );
  assert.equal(conflicts, 5);
});

test('rejects append-only upserts and cleans data after failed commits', async () => {
  const { io, files } = memoryFileIO();
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  const metadata = new TextDecoder().decode(files.get(logPath(0)))
    .split(/\r?\n/u).filter(Boolean).map((line) => JSON.parse(line));
  metadata[2].metaData.configuration['delta.appendOnly'] = 'true';
  files.set(logPath(0), bytes(metadata.map((action) => JSON.stringify(action)).join('\n')));
  const appendOnly = writerFor(io);
  await assert.rejects(appendOnly.upsert([], [], ['cflt_key', 'partition'], checkpoint(1)), { code: 'SCHEMA_UNSUPPORTED' });

  let raced = false;
  const retry = memoryFileIO({
    onWrite: async (path, _data, files) => {
      if (path === logPath(1) && !raced) {
        raced = true;
        files.set(path, bytes(`${JSON.stringify({ commitInfo: { userMetadata: '[]' } })}\n`));
        throw new Error('concurrent commit won');
      }
    },
    onDelete: async () => { throw new Error('temporary storage cleanup failure'); },
  });
  const retryWriter = writerFor(retry.io);
  await retryWriter.ensureSchema(schema);
  await retryWriter.append([{ cflt_key: 'k', partition: 0, value: 'v' }], checkpoint(1));
  assert.equal((await retryWriter.load()).version, 2n);
  assert.equal([...retry.files.keys()].filter((path) => /part-.*\.parquet$/u.test(path)).length, 2);

  const encodeFailure = memoryFileIO();
  const encodeWriter = writerFor(encodeFailure.io);
  await encodeWriter.ensureSchema(schema);
  await assert.rejects(encodeWriter.append([{
    cflt_key: 'k', partition: 'not-an-int', value: 'v',
  }], checkpoint(1)), { code: 'MATERIALIZATION_FAILED', message: /encode/u });
});
