import assert from 'node:assert/strict';
import { registerHooks } from 'node:module';
import test from 'node:test';
import { createRequire } from 'node:module';
import { pathToFileURL } from 'node:url';
import { defineSchema } from 'iceberg-typescript';
import { encodeParquet } from 'iceberg-typescript/parquet';

const parquet = createRequire(import.meta.url).resolve('iceberg-typescript/parquet');
const parquetUrl = pathToFileURL(parquet).href;
const deltaTableUrl = new URL('../dist/delta/delta-table.js', import.meta.url).href;
const hooks = registerHooks({
  resolve(specifier, context, nextResolve) {
    if (context.parentURL === deltaTableUrl && specifier === 'iceberg-typescript/parquet') {
      return { url: 'tableflow-fault:parquet', shortCircuit: true };
    }
    return nextResolve(specifier, context);
  },
  load(url, context, nextLoad) {
    if (url === 'tableflow-fault:parquet') {
      return {
        format: 'module',
        shortCircuit: true,
        source: `export * from ${JSON.stringify(parquetUrl)};
          import { decodeParquetFile as decode, encodeParquet as encode } from ${JSON.stringify(parquetUrl)};
          export function decodeParquetFile(...args) {
            return globalThis.tableflowCheckpointRows ?? decode(...args);
          }
          export function encodeParquet(...args) {
            if (globalThis.tableflowCheckpointEncodeError) throw globalThis.tableflowCheckpointEncodeError;
            return encode(...args);
          }`,
      };
    }
    return nextLoad(url, context);
  },
});
const { DeltaTableWriter } = await import(deltaTableUrl);
hooks.deregister();

const location = '/warehouse/orders';
const path = `${location}/_delta_log/00000000000000000010.checkpoint.parquet`;

test('rejects corrupt checkpoint rows before recovering a table', async (t) => {
  const cases = [
    [null, /row must be an object/u],
    [{ checkpointMetadata: 'bad' }, /invalid V2 action fields/u],
    [{ sidecar: 42 }, /invalid V2 action fields/u],
    [{ metaData: 'bad' }, /metadata must be an object/u],
    [{ protocol: 'bad' }, /protocol must be an object/u],
    [{ txn: 'bad' }, /transaction must be an object/u],
    [{ add: 'bad' }, /add action must be an object/u],
    [{ remove: 'bad' }, /remove action must be an object/u],
    [{ remove: { path: 'file', partitionValues: new Map([[7, 'bad']]) } }, /invalid partition values/u],
  ];
  const checkpoint = encodeParquet(defineSchema([{ name: 'id', type: 'int', required: true }]), [{ id: 1 }]);
  const fileIO = {
    async read(file) {
      if (file === path) return checkpoint;
      throw Object.assign(new Error('File not found'), { code: 'ENOENT' });
    },
    async writeIfAbsent() {
      return true;
    },
    async *listFiles() {
      yield { path, lastModifiedMs: 0 };
    },
  };
  for (const [row, message] of cases) {
    await t.test(String(message), async () => {
      globalThis.tableflowCheckpointRows = [row];
      try {
        const writer = new DeltaTableWriter({ location, fileIO, appId: 'orders' });
        await assert.rejects(writer.load(), { code: 'KAFKA_RECORD_INVALID', message });
      } finally {
        delete globalThis.tableflowCheckpointRows;
      }
    });
  }
});

test('keeps committed offsets recoverable when checkpoint encoding fails', async () => {
  const files = new Map();
  const fileIO = {
    async read(file) {
      if (files.has(file)) return files.get(file);
      throw Object.assign(new Error('File not found'), { code: 'ENOENT' });
    },
    async writeIfAbsent(file, bytes) {
      if (files.has(file)) return false;
      files.set(file, bytes);
      return true;
    },
    async *listFiles(directory) {
      for (const file of files.keys()) {
        if (file.startsWith(`${directory}/`)) yield { path: file, lastModifiedMs: 0 };
      }
    },
  };
  const writer = new DeltaTableWriter({ location, fileIO, appId: 'orders' });
  await writer.ensureSchema(defineSchema([{ name: 'id', type: 'long', required: true }]));
  for (let offset = 1; offset <= 9; offset += 1) {
    await writer.append(
      [],
      new Map([['orders\u00000', { topic: 'orders', partition: 0, nextOffset: BigInt(offset) }]]),
    );
  }
  globalThis.tableflowCheckpointEncodeError = new Error('Encoder unavailable');
  try {
    await writer.append([], new Map([['orders\u00000', { topic: 'orders', partition: 0, nextOffset: 10n }]]));
  } finally {
    delete globalThis.tableflowCheckpointEncodeError;
  }
  assert.equal(files.has(path), false);
  const recovered = await new DeltaTableWriter({ location, fileIO, appId: 'orders' }).load();
  assert.equal(recovered.sourceOffsets.get('orders\u00000').nextOffset, 10n);
});

test('writes a checkpoint hint with adapters without replace', async () => {
  const files = new Map();
  const fileIO = {
    async read(file) {
      if (files.has(file)) return files.get(file);
      throw Object.assign(new Error('File not found'), { code: 'ENOENT' });
    },
    async writeIfAbsent(file, bytes) {
      if (files.has(file)) return false;
      files.set(file, bytes);
      return true;
    },
    async *listFiles(directory) {
      for (const file of files.keys()) {
        if (file.startsWith(`${directory}/`)) yield { path: file, lastModifiedMs: 0 };
      }
    },
  };
  const writer = new DeltaTableWriter({ location, fileIO, appId: 'orders' });
  await writer.ensureSchema(defineSchema([{ name: 'id', type: 'long', required: true }]));
  for (let offset = 1; offset <= 10; offset += 1) {
    await writer.append(
      [],
      new Map([['orders\u00000', { topic: 'orders', partition: 0, nextOffset: BigInt(offset) }]]),
    );
  }
  assert.ok(files.has(path));
  const hint = JSON.parse(new TextDecoder().decode(files.get(`${location}/_delta_log/_last_checkpoint`)));
  assert.equal(hint.version, 10);
});
