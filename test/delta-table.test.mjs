import assert from 'node:assert/strict';
import test from 'node:test';
import { decodeParquet, encodeParquet } from 'iceberg-typescript/parquet';
import { defineSchema } from 'iceberg-typescript';
import { DeltaTableWriter } from '../dist/delta/delta-table.js';
import { DeltaMergeTargets, mergeBucket } from '../dist/delta/delta-merge.js';

const location = '/warehouse/orders';
const schema = defineSchema([
  { name: 'cflt_key', type: 'string', required: true },
  { name: 'partition', type: 'int', required: true },
  { name: 'value', type: 'string', required: false },
]);

const checkpointSchema = defineSchema([
  {
    name: 'metaData',
    required: false,
    type: {
      type: 'struct',
      fields: [
        { name: 'id', type: 'string', required: false },
        { name: 'name', type: 'string', required: false },
        { name: 'description', type: 'string', required: false },
        {
          name: 'format',
          type: {
            type: 'struct',
            fields: [
              { name: 'provider', type: 'string', required: false },
              {
                name: 'options',
                type: { type: 'map', key: 'string', value: 'string', valueRequired: false },
                required: false,
              },
            ],
          },
          required: false,
        },
        { name: 'schemaString', type: 'string', required: false },
        {
          name: 'partitionColumns',
          type: { type: 'list', element: 'string', elementRequired: false },
          required: false,
        },
        {
          name: 'configuration',
          type: { type: 'map', key: 'string', value: 'string', valueRequired: false },
          required: false,
        },
        { name: 'createdTime', type: 'long', required: false },
      ],
    },
  },
  {
    name: 'protocol',
    required: false,
    type: {
      type: 'struct',
      fields: [
        { name: 'minReaderVersion', type: 'int', required: false },
        { name: 'minWriterVersion', type: 'int', required: false },
        {
          name: 'readerFeatures',
          type: { type: 'list', element: 'string', elementRequired: false },
          required: false,
        },
        {
          name: 'writerFeatures',
          type: { type: 'list', element: 'string', elementRequired: false },
          required: false,
        },
      ],
    },
  },
  {
    name: 'txn',
    required: false,
    type: {
      type: 'struct',
      fields: [
        { name: 'appId', type: 'string', required: false },
        { name: 'version', type: 'long', required: false },
        { name: 'lastUpdated', type: 'long', required: false },
      ],
    },
  },
  {
    name: 'add',
    required: false,
    type: {
      type: 'struct',
      fields: [
        { name: 'path', type: 'string', required: false },
        {
          name: 'partitionValues',
          type: { type: 'map', key: 'string', value: 'string', valueRequired: false },
          required: false,
        },
        { name: 'size', type: 'long', required: false },
        { name: 'modificationTime', type: 'long', required: false },
        { name: 'dataChange', type: 'boolean', required: false },
        { name: 'stats', type: 'string', required: false },
        {
          name: 'tags',
          type: { type: 'map', key: 'string', value: 'string', valueRequired: false },
          required: false,
        },
      ],
    },
  },
  {
    name: 'remove',
    required: false,
    type: {
      type: 'struct',
      fields: [
        { name: 'path', type: 'string', required: false },
        { name: 'deletionTimestamp', type: 'long', required: false },
        { name: 'dataChange', type: 'boolean', required: false },
        { name: 'extendedFileMetadata', type: 'boolean', required: false },
        {
          name: 'partitionValues',
          type: { type: 'map', key: 'string', value: 'string', valueRequired: false },
          required: false,
        },
        { name: 'size', type: 'long', required: false },
        {
          name: 'tags',
          type: { type: 'map', key: 'string', value: 'string', valueRequired: false },
          required: false,
        },
      ],
    },
  },
  {
    name: 'checkpointMetadata',
    required: false,
    type: {
      type: 'struct',
      fields: [
        { name: 'version', type: 'long', required: false },
        {
          name: 'tags',
          type: { type: 'map', key: 'string', value: 'string', valueRequired: false },
          required: false,
        },
      ],
    },
  },
  {
    name: 'sidecar',
    required: false,
    type: {
      type: 'struct',
      fields: [
        { name: 'path', type: 'string', required: false },
        { name: 'sizeInBytes', type: 'long', required: false },
        { name: 'modificationTime', type: 'long', required: false },
        {
          name: 'tags',
          type: { type: 'map', key: 'string', value: 'string', valueRequired: false },
          required: false,
        },
      ],
    },
  },
]);

function memoryFileIO({ getFileVersion = false, onRead, onWrite, onDelete } = {}) {
  const files = new Map();
  const io = {
    async read(path, signal) {
      signal?.throwIfAborted();
      if (onRead) await onRead(path, files);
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
    async writeIfAbsent(path, bytes, signal) {
      signal?.throwIfAborted();
      if (onWrite) await onWrite(path, Uint8Array.from(bytes), files);
      if (files.has(path)) return false;
      files.set(path, Uint8Array.from(bytes));
      return true;
    },
    async replace(path, bytes, signal) {
      signal?.throwIfAborted();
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
  return new DeltaTableWriter({ location, fileIO, appId: 'tests:orders', sourceTopic: 'orders', ...options });
}

async function legacyWriterFor(fileIO) {
  await writerFor(fileIO.io).ensureSchema(schema);
  const actions = new TextDecoder()
    .decode(fileIO.files.get(logPath(0)))
    .trim()
    .split(/\r?\n/u)
    .map((line) => JSON.parse(line))
    .filter((action) => action.txn?.appId !== 'tests:orders:source-offset-format-v1');
  delete actions.find((action) => action.metaData)?.metaData.configuration['tableflow.kafka.offsets'];
  fileIO.files.set(logPath(0), bytes(`${actions.map((action) => JSON.stringify(action)).join('\n')}\n`));
  return writerFor(fileIO.io);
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

/** Edit the actions of an existing commit in place. */
function rewriteCommit(files, version, edit) {
  const actions = new TextDecoder()
    .decode(files.get(logPath(version)))
    .split('\n')
    .filter(Boolean)
    .map((line) => JSON.parse(line));
  for (const action of actions) edit(action);
  addCommit(files, version, actions);
}

function addCheckpoint(files, version, rows) {
  const checkpointPath = `${location}/_delta_log/${String(version).padStart(20, '0')}.checkpoint.parquet`;
  files.set(checkpointPath, encodeParquet(checkpointSchema, rows));
  files.set(`${location}/_delta_log/_last_checkpoint`, bytes(JSON.stringify({ version })));
}

function addMultipartCheckpoint(files, version, parts) {
  for (const [index, rows] of parts.entries()) {
    const part = String(index + 1).padStart(10, '0');
    const total = String(parts.length).padStart(10, '0');
    const checkpointPath = `${location}/_delta_log/${String(version).padStart(20, '0')}.checkpoint.${part}.${total}.parquet`;
    files.set(checkpointPath, encodeParquet(checkpointSchema, rows));
  }
  files.set(`${location}/_delta_log/_last_checkpoint`, bytes(JSON.stringify({ version })));
}

async function activeRows(fileIO, snapshot) {
  const rows = [];
  for (const file of snapshot.activeFiles) {
    rows.push(...(await decodeParquet(await fileIO.read(`${location}/${file.path}`), snapshot.schema)));
  }
  return rows;
}

test('creates a Delta table, appends Parquet rows, and makes checkpoints idempotent', async () => {
  const { io, files } = memoryFileIO();
  const writer = writerFor(io);
  assert.equal(await writer.load(), undefined);
  assert.deepEqual((await writer.ensureSchema(schema)).schema, schema);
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

test('writes and reloads a Delta checkpoint after ten commits', async () => {
  const { io, files } = memoryFileIO();
  const writer = writerFor(io);
  await writer.ensureSchema(schema);

  for (let nextOffset = 1; nextOffset <= 10; nextOffset += 1) {
    await writer.append(
      nextOffset === 1 ? [{ cflt_key: 'first', partition: 0, value: 'first' }] : [],
      new Map(
        [0, 1].map((partition) => [
          `orders\u0000${partition}`,
          { topic: 'orders', partition, nextOffset: BigInt(nextOffset) },
        ]),
      ),
    );
  }

  const checkpointPath = `${location}/_delta_log/00000000000000000010.checkpoint.parquet`;
  assert.ok(files.has(checkpointPath));
  const hint = JSON.parse(new TextDecoder().decode(files.get(`${location}/_delta_log/_last_checkpoint`)));
  assert.equal(hint.version, 10);
  assert.ok(hint.size > 0);

  const recovered = await writerFor(io).load();
  assert.equal(recovered.version, 10n);
  assert.equal(recovered.activeFiles.length, 1);
  assert.equal(recovered.sourceOffsets.get('orders\u00000').nextOffset, 10n);
  assert.equal(recovered.sourceTxnOffsets.get('orders\u00000').nextOffset, 10n);
  assert.equal(recovered.sourceTxnOffsets.get('orders\u00001').nextOffset, 10n);
});

test('preserves removed files and other applications transactions in checkpoints', async () => {
  const { io, files } = memoryFileIO();
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  await writer.append([{ cflt_key: 'k', partition: 0, value: 'old' }], checkpoint(1));
  addCommit(files, 2, [{ txn: { appId: 'another-writer', version: 42, lastUpdated: 123 } }]);
  await writer.upsert([], [{ cflt_key: 'k', partition: 0 }], ['cflt_key', 'partition'], checkpoint(2));
  for (let offset = 3; offset <= 9; offset += 1) await writer.append([], checkpoint(offset));
  const path = `${location}/_delta_log/00000000000000000010.checkpoint.parquet`;
  const rows = await decodeParquet(files.get(path), checkpointSchema);
  assert.ok(rows.some((row) => row.remove?.path));
  const other = rows.find((row) => row.txn?.appId === 'another-writer').txn;
  assert.equal(BigInt(other.version), 42n);
  assert.equal(BigInt(other.lastUpdated), 123n);
  const recovered = await writerFor(io).load();
  assert.ok(recovered.transactions.some((txn) => txn['appId'] === 'another-writer'));
  assert.equal(recovered.activeFiles.length, 0);
});

test('retains transaction offsets across ordinary Delta metadata updates', async () => {
  const { io, files } = memoryFileIO();
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  await writer.append([{ cflt_key: 'first', partition: 0, value: 'first' }], checkpoint(2));
  const initial = new TextDecoder()
    .decode(files.get(logPath(0)))
    .trim()
    .split(/\r?\n/u)
    .map((line) => JSON.parse(line));
  const metadata = initial.find((action) => action.metaData).metaData;
  metadata.name = 'Orders';
  metadata.description = 'Order events';
  addCommit(files, 2, [{ metaData: metadata }]);

  const recovered = await writerFor(io).load();
  assert.equal(recovered.sourceOffsets.get('orders\u00000').nextOffset, 2n);
  assert.equal(recovered.metadata.name, 'Orders');
  assert.equal(recovered.metadata.description, 'Order events');
});

test('reads new Delta commits directly after loading a snapshot', async () => {
  const { io, files } = memoryFileIO({ getFileVersion: true });
  const listFiles = io.listFiles;
  let listings = 0;
  io.listFiles = async function* (...args) {
    listings += 1;
    yield* listFiles(...args);
  };
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  await writer.append([{ cflt_key: 'first', partition: 0, value: 'first' }], checkpoint(1));
  const initialListings = listings;
  await writer.append([], checkpoint(2));
  addCommit(files, 3, [{ txn: { appId: 'tableflow-source:orders:0', version: 3 } }]);
  const refreshed = await writer.load();
  assert.equal(refreshed.version, 3n);
  assert.equal(refreshed.sourceOffsets.get('orders\u00000').nextOffset, 3n);
  assert.equal(listings, initialListings);

  files.delete(logPath(3));
  await assert.rejects(writer.load(), { code: 'SCHEMA_UNSUPPORTED', message: /behind the cached version/u });
  assert.ok(listings > initialListings);
});

test('merges Delta upserts, applies tombstones, and replaces active files', async () => {
  const { io } = memoryFileIO();
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  await writer.append(
    [
      { cflt_key: 'k1', partition: 0, value: 'old' },
      { cflt_key: 'k2', partition: 0, value: 'remove' },
    ],
    checkpoint(2),
  );
  await writer.upsert(
    [
      { cflt_key: 'k1', partition: 0, value: 'new' },
      { cflt_key: 'k3', partition: 1, value: 'insert' },
    ],
    [{ cflt_key: 'k2', partition: 0 }],
    ['cflt_key', 'partition'],
    checkpoint(3),
  );
  const snapshot = await writer.load();
  assert.equal(snapshot.version, 2n);
  assert.equal(snapshot.activeFiles.length, 2);
  assert.deepEqual(await activeRows(io, snapshot), [
    { cflt_key: 'k1', partition: 0, value: 'new' },
    { cflt_key: 'k3', partition: 1, value: 'insert' },
  ]);
});

test('Delta UPSERT partition pruning agrees with a full search for exact and partial key ranges', () => {
  const targets = new DeltaMergeTargets(['cflt_key', 'partition']);
  const entries = [];
  for (let partition = 0; partition < 40; partition++) {
    for (const key of partition % 2 === 0 ? ['', 'a', 'h'] : ['b', 'h']) {
      const bucket = targets.add({ partition, cflt_key: key });
      entries.push({ partition, key, bucket });
    }
  }
  for (const bucket of [undefined, mergeBucket(''), mergeBucket('a'), mergeBucket('b')]) {
    for (const [lo, hi] of [
      [0, 0],
      [3, 3],
      [3, 8],
      [40, 40],
    ]) {
      for (const [min, max] of [
        ['', ''],
        ['a', 'a'],
        ['b', 'b'],
        ['f', 'h'],
        ['c', 'f'],
        ['z', 'a'],
        [null, null],
      ]) {
        const stats = JSON.stringify({
          minValues: { partition: lo, cflt_key: min },
          maxValues: { partition: hi, cflt_key: max },
        });
        const matches = entries.some(
          (item) =>
            (bucket === undefined || bucket === item.bucket) &&
            item.partition >= lo &&
            item.partition <= hi &&
            (min === null || min > max || (item.key >= min && item.key <= max)),
        );
        assert.equal(targets.canSkip(bucket, stats), !matches, JSON.stringify({ bucket, stats }));
      }
    }
  }
});

test('Delta UPSERT checks file statistics only against keys in the same bucket', async () => {
  const reads = [];
  const { io } = memoryFileIO({
    onRead(path) {
      if (path.endsWith('.parquet')) reads.push(path);
    },
  });
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  // In the v1 layout a and h share bucket 10. Key b is in bucket 30 but lies inside [a, h].
  const columns = ['cflt_key', 'partition'];
  const original = ['a', 'h', 'b'].map((cflt_key) => ({ cflt_key, partition: 0, value: 'old' }));
  const first = await writer.upsert(original, [], columns, checkpoint(3));
  const kept = first.activeFiles.find((file) => file.tags['tableflow.merge.bucket.v1'] === '10');
  const removed = first.activeFiles.find((file) => file.tags['tableflow.merge.bucket.v1'] === '30');
  const insert = { cflt_key: 'a', partition: 1, value: 'new' };
  const offsets = new Map([...checkpoint(4), ...checkpoint(1, 'orders', 1)]);
  await writer.upsert([insert], [{ cflt_key: 'b', partition: 0 }], columns, offsets);
  assert.deepEqual(reads, [`${location}/${removed.path}`]);
  const restarted = await writerFor(io).load();
  assert.deepEqual(restarted.sourceOffsets, offsets);
  assert.ok(restarted.activeFiles.some((file) => file.path === kept.path));
  assert.deepEqual(await activeRows(io, restarted), [original[0], original[1], insert]);
});

test('Delta UPSERT checkpoints missing tombstones without replacing unchanged bucket files', async () => {
  const writes = [];
  const { io, files } = memoryFileIO({
    onWrite(path) {
      if (path.endsWith('.parquet')) writes.push(path);
    },
  });
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  const columns = ['cflt_key', 'partition'];
  // The keys share a bucket. Both columns overlap the target, but the pair does not.
  const rows = [
    { cflt_key: 'a', partition: 0, value: 'first' },
    { cflt_key: 'h', partition: 1, value: 'last' },
  ];
  const first = await writer.upsert(
    rows,
    [],
    columns,
    new Map([...checkpoint(1), ...checkpoint(1, 'orders', 1)]),
  );
  writes.length = 0;
  const offsets = new Map([...checkpoint(2), ...checkpoint(1, 'orders', 1)]);
  await writer.upsert([], [{ cflt_key: 'h', partition: 0 }], columns, offsets);
  assert.deepEqual(writes, []);
  assert.doesNotMatch(new TextDecoder().decode(files.get(logPath(2))), /"(add|remove)":/u);
  const restarted = await writerFor(io).load();
  assert.deepEqual(restarted.sourceOffsets, offsets);
  assert.deepEqual(restarted.activeFiles, first.activeFiles);
  assert.deepEqual(await activeRows(io, restarted), rows);
});

function compactFile(files, snapshot, parquet) {
  const path = 'compacted.parquet';
  files.set(location + '/' + path, parquet);
  addCommit(files, Number(snapshot.version) + 1, [
    { commitInfo: { operation: 'OPTIMIZE' } },
    ...snapshot.activeFiles.map((file) => ({ remove: { path: file.path, dataChange: false } })),
    { add: { path, size: parquet.length, dataChange: false, modificationTime: 1, partitionValues: {} } },
  ]);
}

test('Delta uses names for compacted keys, nested records and collections across schema additions', async (t) => {
  const pair = (reverse = false) => ({
    type: 'struct',
    fields: (reverse ? ['right', 'left'] : ['left', 'right']).map((name) => ({
      name,
      type: 'string',
      required: true,
    })),
  });
  const columns = (reverse = false) => [
    { name: reverse ? 'value' : 'cflt_key', type: 'string', required: true },
    { name: 'partition', type: 'int', required: true },
    { name: reverse ? 'cflt_key' : 'value', type: 'string', required: true },
    { name: 'details', type: pair(reverse), required: true },
    { name: 'items', type: { type: 'list', element: pair(reverse), elementRequired: true }, required: true },
    {
      name: 'labels',
      type: { type: 'map', key: 'string', value: pair(reverse), valueRequired: true },
      required: true,
    },
  ];
  const row = (cflt_key, partition, value) => ({
    cflt_key,
    partition,
    value,
    details: { left: value, right: 'other' },
    items: [{ left: 'item', right: value }],
    labels: new Map([['group', { left: 'label', right: value }]]),
  });
  for (const ids of ['reordered', 'partial', 'none']) {
    await t.test(ids, async () => {
      const { io, files } = memoryFileIO();
      const writer = writerFor(io);
      await writer.ensureSchema(defineSchema(columns()));
      const original = [row('a', 0, 'alice'), row('b', 0, 'a'), row('a', 1, 'other')];
      const initial = await writer.append(original, checkpoint(1));
      const physical = JSON.parse(
        JSON.stringify(defineSchema(columns(true)), (key, value) => {
          if (key !== 'id' && !key.endsWith('-id')) return value;
          return ids === 'none' || (ids === 'partial' && value % 2 === 1) ? undefined : value;
        }),
      );
      const bytes = encodeParquet(physical, original);
      const copy = Uint8Array.from(bytes);
      compactFile(files, initial, bytes);
      const current = writerFor(io);
      await current.ensureSchema(
        defineSchema([...columns(), { name: 'region', type: 'string', required: false }]),
      );
      const added = { ...row('c', 1, 'recent'), region: 'west' };
      await current.append([added], checkpoint(2));
      const snapshot = await current.upsert(
        [],
        [{ cflt_key: 'a', partition: 0 }],
        ['cflt_key', 'partition'],
        checkpoint(3),
      );
      const actual = (await activeRows(io, snapshot)).sort((a, b) => a.cflt_key.localeCompare(b.cflt_key));
      assert.deepEqual(actual, [{ ...original[2], region: null }, { ...original[1], region: null }, added]);
      assert.deepEqual(Uint8Array.from(bytes), copy);
      assert.deepEqual((await writerFor(io).load()).sourceOffsets, checkpoint(3));
    });
  }
});

test('ambiguous sibling paths stop Delta UPSERT before either row or checkpoint changes', async () => {
  const { io, files } = memoryFileIO();
  const writer = writerFor(io);
  const dataSchema = defineSchema([
    { name: 'cflt_key', type: 'string', required: true },
    { name: 'partition', type: 'int', required: true },
    {
      name: 'details',
      type: {
        type: 'struct',
        fields: [
          { name: 'first', type: 'string', required: false },
          { name: 'other', type: 'string', required: false },
        ],
      },
      required: false,
    },
  ]);
  await writer.ensureSchema(dataSchema);
  const rows = [{ cflt_key: 'a', partition: 0, details: { first: 'one', other: 'two' } }];
  const initial = await writer.append(rows, checkpoint(1));
  const malformed = Buffer.from(encodeParquet(dataSchema, rows));
  const start = malformed.length - 8 - malformed.readUInt32LE(malformed.length - 8);
  const name = malformed.indexOf('other', start);
  assert.ok(name >= start);
  malformed.write('first', name);
  compactFile(files, initial, malformed);
  const before = [...files.keys()];
  await assert.rejects(
    writerFor(io).upsert([], rows, ['cflt_key', 'partition'], checkpoint(2)),
    (error) =>
      error.code === 'MATERIALIZATION_FAILED' && /duplicate column 'first'/u.test(error.cause.message),
  );
  assert.deepEqual([...files.keys()], before);
  assert.deepEqual((await writerFor(io).load()).sourceOffsets, checkpoint(1));
});

test('sparse tombstones read only identity columns until an exact partition and key match', async () => {
  const { io, files } = memoryFileIO();
  let read = 0;
  io.readRange = async (path, offset, length, size) => {
    const data = files.get(path);
    assert.equal(BigInt(data.length), size);
    read += length;
    return data.subarray(Number(offset), Number(offset) + length);
  };
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  const columns = ['cflt_key', 'partition'];
  let state = 11;
  const rows = Array.from({ length: 500 }, (_, i) => {
    const data = Buffer.alloc(1024);
    for (let j = 0; j < data.length; j++) {
      state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
      data[j] = state >>> 24;
    }
    return { cflt_key: 'a', partition: i * 2, value: data.toString('base64') };
  });
  const first = await writer.upsert(rows, [], columns, checkpoint(1));
  const file = first.activeFiles[0];
  assert.ok(file.size > 256 * 1024);
  const untouched = await writer.upsert([], [{ cflt_key: 'a', partition: 901 }], columns, checkpoint(2));
  assert.ok(read > 0 && read < file.size / 10, 'expected a narrow read, got ' + read + ' of ' + file.size);
  assert.deepEqual(untouched.activeFiles, first.activeFiles);
  read = 0;
  const changed = await writer.upsert([], [rows.at(-1)], columns, checkpoint(3));
  assert.ok(read >= file.size);
  assert.deepEqual(await activeRows(io, changed), rows.slice(0, -1));
  assert.deepEqual((await writerFor(io).load()).sourceOffsets, checkpoint(3));
});

test('a compacted Delta checkpoint resolves action names after JSON retention', async () => {
  const { io, files } = memoryFileIO();
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  const rows = [{ cflt_key: 'a', partition: 1, value: 'retained' }];
  for (let i = 1; i <= 10; i++) await writer.append(i === 1 ? rows : [], checkpoint(i));
  const path = location + '/_delta_log/00000000000000000010.checkpoint.parquet';
  const actions = await decodeParquet(files.get(path), checkpointSchema);
  const physical = {
    ...checkpointSchema,
    fields: checkpointSchema.fields.toReversed().map((field) => ({ ...field, id: field.id + 500 })),
  };
  files.set(path, encodeParquet(physical, actions));
  for (let i = 0; i <= 10; i++) files.delete(logPath(i));
  const loaded = await writerFor(io).load();
  assert.deepEqual(loaded.sourceOffsets, checkpoint(10));
  assert.deepEqual(await activeRows(io, loaded), rows);
});

test('Delta UPSERT packs new rows into small candidate files and preserves rows before late matches', async () => {
  const { io } = memoryFileIO();
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  const columns = ['cflt_key', 'partition'];
  const row = (partition, value) => ({ cflt_key: 'a', partition, value });
  const first = row(0, 'first');
  const last = row(2, 'last');
  const middle = row(1, 'middle');
  await writer.upsert([first, last], [], columns, checkpoint(1));
  const packed = await writer.upsert([middle], [], columns, checkpoint(2));
  assert.equal(packed.activeFiles.length, 1);
  assert.deepEqual(await activeRows(io, packed), [first, last, middle]);
  const replacement = row(2, 'updated');
  const updated = await writer.upsert([replacement], [middle], columns, checkpoint(3));
  assert.deepEqual(await activeRows(io, updated), [first, replacement]);
});

test('Delta UPSERT keeps a full bucket file when an insert falls inside its statistics', async () => {
  const { io } = memoryFileIO();
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  const columns = ['cflt_key', 'partition'];
  const rows = Array.from({ length: 10_000 }, (_, i) => ({ cflt_key: 'a', partition: i * 2, value: 'old' }));
  const first = await writer.upsert(rows, [], columns, checkpoint(1));
  const insert = { cflt_key: 'a', partition: 1, value: 'new' };
  const next = await writer.upsert([insert], [], columns, checkpoint(2));
  assert.equal(next.activeFiles.length, 2);
  assert.ok(next.activeFiles.some((file) => file.path === first.activeFiles[0].path));
  assert.deepEqual(await activeRows(io, next), [...rows, insert]);
});

test('Delta UPSERT applies a tombstone after the 10,000-row buffer fills', async () => {
  const { io, files } = memoryFileIO();
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  // APPEND can create a single oversized file. Give it the v1 bucket for key a.
  const rows = Array.from({ length: 10_001 }, (_, partition) => ({ cflt_key: 'a', partition, value: 'old' }));
  await writer.append(rows, checkpoint(1));
  rewriteCommit(files, 1, (action) => {
    if (action.add) action.add.tags = { 'tableflow.merge.bucket.v1': '10' };
  });
  const last = rows.pop();
  const next = await writerFor(io).upsert([], [last], ['cflt_key', 'partition'], checkpoint(2));
  assert.equal(next.activeFiles.length, 1);
  assert.deepEqual(await activeRows(io, next), rows);
});

test('Delta UPSERT reassigns retained keys when the bucket tag is invalid', async () => {
  const { io, files } = memoryFileIO();
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  const rows = ['a', 'b', 'h'].map((cflt_key) => ({ cflt_key, partition: 0, value: 'old' }));
  await writer.append(rows, checkpoint(3));
  rewriteCommit(files, 1, (action) => {
    if (action.add) action.add.tags = { 'tableflow.merge.bucket.v1': '33' };
  });
  const snapshot = await writerFor(io).upsert([], [rows[2]], ['cflt_key', 'partition'], checkpoint(4));
  assert.deepEqual(
    snapshot.activeFiles.map((file) => file.tags['tableflow.merge.bucket.v1']),
    ['10', '30'],
  );
  assert.deepEqual(await activeRows(io, snapshot), rows.slice(0, 2));
});

test('uses merge statistics to skip unrelated files and reads encoded URI paths', async () => {
  const untouched = memoryFileIO();
  const firstWriter = writerFor(untouched.io);
  await firstWriter.ensureSchema(schema);
  await firstWriter.upsert(
    [{ cflt_key: 'old', partition: 0, value: 'kept' }],
    [],
    ['cflt_key', 'partition'],
    checkpoint(1),
  );
  await firstWriter.upsert(
    [{ cflt_key: 'new', partition: 9, value: 'added' }],
    [],
    ['cflt_key', 'partition'],
    checkpoint(2),
  );
  assert.equal((await firstWriter.load()).activeFiles.length, 2);

  const storage = memoryFileIO();
  const writer = writerFor(storage.io);
  await writer.ensureSchema(schema);
  await writer.upsert(
    [{ cflt_key: 'old', partition: 0, value: 'kept' }],
    [],
    ['cflt_key', 'partition'],
    checkpoint(1),
  );
  const actions = new TextDecoder()
    .decode(storage.files.get(logPath(1)))
    .trim()
    .split(/\r?\n/u)
    .map((line) => JSON.parse(line));
  const add = actions.find((action) => action.add).add;
  const oldPath = `${location}/${add.path}`;
  const parquet = storage.files.get(oldPath);
  storage.files.delete(oldPath);
  storage.files.set(`${location}/part file.parquet`, parquet);
  add.path = 'part%20file.parquet';
  add.stats = '{';
  delete add.tags;
  storage.files.set(logPath(1), bytes(`${actions.map((action) => JSON.stringify(action)).join('\n')}\n`));

  const remoteWriter = writerFor(storage.io);
  await remoteWriter.upsert(
    [{ cflt_key: 'new', partition: 9, value: 'added' }],
    [],
    ['cflt_key', 'partition'],
    checkpoint(2),
  );
  const snapshot = await remoteWriter.load();
  assert.equal(snapshot.activeFiles.length, 2);
  assert.deepEqual((await activeRows(storage.io, snapshot)).map((row) => row.cflt_key).sort(), [
    'new',
    'old',
  ]);
});

test('ambiguous merge statistics still replace the old Delta row', async (t) => {
  for (const [reason, minimum] of [
    ['repeated partition', '{"partition":0,"part\\u0069tion":1}'],
    ['rounded partition', '{"partition":1.00000000000000001}'],
  ]) {
    await t.test(reason, async () => {
      const { io, files } = memoryFileIO();
      const writer = writerFor(io);
      await writer.ensureSchema(schema);
      const row = { cflt_key: 'a', partition: 0, value: 'old' };
      const columns = ['cflt_key', 'partition'];
      await writer.upsert([row], [], columns, checkpoint(1));
      rewriteCommit(files, 1, (action) => {
        if (action.add) {
          action.add.stats = '{"minValues":' + minimum + ',"maxValues":{"partition":2}}';
        }
      });
      const replacement = { ...row, value: 'new' };
      const snapshot = await writerFor(io).upsert([replacement], [], columns, checkpoint(2));
      assert.deepEqual(await activeRows(io, snapshot), [replacement]);
    });
  }
});

test('reads merge files with invalid partition statistics and preserves rows without keys', async () => {
  const storage = memoryFileIO();
  const writer = writerFor(storage.io);
  const nullableKeySchema = defineSchema([
    { name: 'cflt_key', type: 'string', required: false },
    { name: 'partition', type: 'int', required: true },
    { name: 'value', type: 'string', required: false },
  ]);
  await writer.ensureSchema(nullableKeySchema);
  await writer.append([{ cflt_key: null, partition: 0, value: 'unkeyed' }], checkpoint(1));

  const actions = new TextDecoder()
    .decode(storage.files.get(logPath(1)))
    .trim()
    .split(/\r?\n/u)
    .map((line) => JSON.parse(line));
  actions.find((action) => action.add).add.stats = JSON.stringify({
    minValues: { partition: 9 },
    maxValues: { partition: 1 },
  });
  storage.files.set(logPath(1), bytes(`${actions.map((action) => JSON.stringify(action)).join('\n')}\n`));

  const updated = await writerFor(storage.io).upsert(
    [{ cflt_key: 'new', partition: 0, value: 'keyed' }],
    [],
    ['cflt_key', 'partition'],
    checkpoint(2),
  );
  assert.deepEqual(await activeRows(storage.io, updated), [
    { cflt_key: null, partition: 0, value: 'unkeyed' },
    { cflt_key: 'new', partition: 0, value: 'keyed' },
  ]);
});

test('reports an active Delta data file that cannot be read for UPSERT', async () => {
  const storage = memoryFileIO();
  const writer = writerFor(storage.io);
  await writer.ensureSchema(schema);
  const snapshot = await writer.append([{ cflt_key: 'old', partition: 0, value: 'old' }], checkpoint(1));
  storage.files.delete(`${location}/${snapshot.activeFiles[0].path}`);

  await assert.rejects(
    writer.upsert(
      [{ cflt_key: 'new', partition: 0, value: 'new' }],
      [],
      ['cflt_key', 'partition'],
      checkpoint(2),
    ),
    {
      code: 'MATERIALIZATION_FAILED',
      message: /Could not read active Delta data file/u,
    },
  );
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
  const updated = (await writer.ensureSchema(expanded)).schema;
  assert.equal(updated.fields.length, 2);
  assert.equal(updated.fields[0].id, initial.fields[0].id);
  assert.equal((await writer.load()).version, 1n);
  await assert.rejects(
    writer.ensureSchema(
      defineSchema([
        { name: 'id', type: 'long', required: true },
        { name: 'note', type: 'string', required: false },
        { name: 'required', type: 'boolean', required: true },
      ]),
    ),
    { code: 'SCHEMA_EVOLUTION_REQUIRED' },
  );
});

test('encodes nested Delta Parquet types and enables timestamp-without-timezone support', async () => {
  const { io } = memoryFileIO();
  const writer = writerFor(io);
  const typedSchema = defineSchema([
    { name: 'id', type: 'long', required: true },
    { name: 'at', type: 'timestamp', required: true },
    { name: 'time', type: 'time', required: true },
    { name: 'uuid', type: 'uuid', required: false },
    { name: 'fixed', type: 'fixed[2]', required: false },
    { name: 'exact', type: 'timestamp_ns', required: false },
    { name: 'unknown', type: 'unknown', required: false },
    {
      name: 'nested',
      type: { type: 'struct', fields: [{ name: 'created', type: 'timestamp', required: true }] },
      required: false,
    },
    { name: 'times', type: { type: 'list', element: 'time', elementRequired: false }, required: false },
    {
      name: 'labels',
      type: { type: 'map', key: 'string', value: 'uuid', valueRequired: true },
      required: false,
    },
  ]);
  const initial = await writer.ensureSchema(typedSchema);
  assert.equal(initial.protocol.minReaderVersion, 3);
  assert.equal(initial.protocol.minWriterVersion, 7);
  assert.deepEqual(initial.protocol.readerFeatures, ['timestampNtz']);
  assert.deepEqual(initial.protocol.writerFeatures, ['timestampNtz']);

  const snapshot = await writer.append(
    [
      {
        id: 1n,
        at: 1_700_000_000_000_000n,
        time: 12_345n,
        uuid: '550e8400-e29b-41d4-a716-446655440000',
        fixed: Uint8Array.of(7, 8),
        exact: 1_700_000_000_000_000_123n,
        unknown: null,
        nested: { created: 1_700_000_000_000_000n },
        times: [1n, null],
        labels: new Map([['primary', '550e8400-e29b-41d4-a716-446655440000']]),
      },
    ],
    checkpoint(1),
  );
  assert.equal(snapshot.activeFiles.length, 1);
  assert.ok((await io.read(`${location}/${snapshot.activeFiles[0].path}`)).byteLength > 0);
});

test('upgrades a legacy protocol without dropping the features it implied', async () => {
  const withTimestamp = defineSchema([
    ...schema.fields.map(({ name, type, required }) => ({ name, type, required })),
    { name: 'at', type: 'timestamp', required: false },
  ]);
  const legacy = ['appendOnly', 'invariants', 'checkConstraints', 'changeDataFeed', 'generatedColumns'];
  for (const [before, readerFeatures, writerFeatures] of [
    [{ minReaderVersion: 1, minWriterVersion: 2 }, [], legacy.slice(0, 2)],
    [{ minReaderVersion: 1, minWriterVersion: 3 }, [], legacy.slice(0, 3)],
    [{ minReaderVersion: 1, minWriterVersion: 4 }, [], legacy],
    [{ minReaderVersion: 2, minWriterVersion: 5 }, ['columnMapping'], [...legacy, 'columnMapping']],
    [
      { minReaderVersion: 2, minWriterVersion: 6 },
      ['columnMapping'],
      [...legacy, 'columnMapping', 'identityColumns'],
    ],
    [{ minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['appendOnly'] }, [], ['appendOnly']],
  ]) {
    const { io, files } = memoryFileIO();
    await writerFor(io).ensureSchema(schema);
    rewriteCommit(files, 0, (action) => {
      if (action.protocol) action.protocol = before;
    });
    const upgraded = await writerFor(io).ensureSchema(withTimestamp);
    assert.deepEqual(
      upgraded.protocol,
      {
        minReaderVersion: 3,
        minWriterVersion: 7,
        readerFeatures: [...readerFeatures, 'timestampNtz'],
        writerFeatures: [...writerFeatures, 'timestampNtz'],
      },
      `from ${before.minReaderVersion}/${before.minWriterVersion}`,
    );
    // The upgraded table stays writable, and another upgrade has nothing left to change.
    const appended = await writerFor(io).append([{ cflt_key: 'k', partition: 0, value: 'v' }], checkpoint(1));
    assert.deepEqual(appended.protocol, upgraded.protocol);
  }
});

test('treats a listed table feature as inactive until table metadata uses it', async () => {
  const upsert = (writer) =>
    writer.upsert(
      [{ cflt_key: 'k', partition: 0, value: 'v' }],
      [],
      ['cflt_key', 'partition'],
      checkpoint(1),
    );
  const writerFeatures = ['appendOnly', 'invariants', 'checkConstraints', 'changeDataFeed'];
  const tableWith = async (protocol, configuration = {}) => {
    const { io, files } = memoryFileIO();
    await writerFor(io).ensureSchema(schema);
    rewriteCommit(files, 0, (action) => {
      if (action.protocol) action.protocol = protocol;
      if (action.metaData) Object.assign(action.metaData.configuration, configuration);
    });
    return writerFor(io);
  };

  for (const protocol of [
    { minReaderVersion: 1, minWriterVersion: 7, writerFeatures },
    { minReaderVersion: 2, minWriterVersion: 7, writerFeatures: [...writerFeatures, 'columnMapping'] },
    { minReaderVersion: 3, minWriterVersion: 7, readerFeatures: [], writerFeatures },
  ]) {
    assert.equal((await upsert(await tableWith(protocol))).activeFiles.length, 1);
    await assert.rejects(upsert(await tableWith(protocol, { 'delta.appendOnly': 'true' })), {
      code: 'SCHEMA_UNSUPPORTED',
      message: /append-only/u,
    });
    await assert.rejects(upsert(await tableWith(protocol, { 'delta.constraints.id': 'id > 0' })), {
      code: 'SCHEMA_UNSUPPORTED',
      message: /column constraints/u,
    });
  }

  for (const protocol of [
    // A feature this writer does not implement.
    { minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['rowTracking'] },
    {
      minReaderVersion: 3,
      minWriterVersion: 7,
      readerFeatures: ['v2Checkpoint'],
      writerFeatures: ['v2Checkpoint'],
    },
    // Reader features must be supported on both sides of the protocol.
    { minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['columnMapping'] },
    { minReaderVersion: 2, minWriterVersion: 7, writerFeatures: ['timestampNtz'] },
    { minReaderVersion: 3, minWriterVersion: 7, readerFeatures: ['timestampNtz'], writerFeatures: [] },
    { minReaderVersion: 3, minWriterVersion: 7, readerFeatures: [], writerFeatures: ['timestampNtz'] },
  ]) {
    await assert.rejects(async () => upsert(await tableWith(protocol)), {
      code: 'SCHEMA_UNSUPPORTED',
      message: /outside the materializer's writer profile/u,
    });
  }
});

test('records the row count of appended files', async () => {
  const { io } = memoryFileIO();
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  const snapshot = await writer.append(
    [
      { cflt_key: 'a', partition: 0, value: 'first' },
      { cflt_key: 'b', partition: 0, value: 'second' },
    ],
    checkpoint(2),
  );
  assert.deepEqual(JSON.parse(snapshot.activeFiles[0].stats), { numRecords: 2 });
  // A file with only a row count proves nothing about its keys, so UPSERT still reads it.
  const updated = await writer.upsert(
    [{ cflt_key: 'a', partition: 0, value: 'changed' }],
    [],
    ['cflt_key', 'partition'],
    checkpoint(3),
  );
  assert.equal(
    updated.activeFiles.reduce((total, file) => total + JSON.parse(file.stats).numRecords, 0),
    2,
  );
});

test('validates writer configuration and reports missing or failed logs', async () => {
  const { io } = memoryFileIO();
  assert.throws(() => new DeltaTableWriter({ location: ' ', fileIO: io, appId: 'id' }), {
    code: 'INVALID_CONFIG',
  });
  assert.throws(() => new DeltaTableWriter({ location, fileIO: io, appId: ' ' }), { code: 'INVALID_CONFIG' });
  assert.throws(
    () => new DeltaTableWriter({ location, fileIO: { read() {}, write() {}, delete() {} }, appId: 'id' }),
    { code: 'INVALID_CONFIG' },
  );
  assert.throws(
    () =>
      new DeltaTableWriter({
        location,
        fileIO: { ...io, writeIfAbsent: undefined },
        appId: 'id',
      }),
    { code: 'INVALID_CONFIG', message: /atomic writeIfAbsent/u },
  );
  assert.equal(await writerFor(io).load(), undefined);

  const failedIO = {
    ...io,
    listFiles: async function* () {
      yield* [];
      throw new Error('permission denied');
    },
  };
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
  const mismatchedProtocol = memoryFileIO();
  addCommit(mismatchedProtocol.files, 0, [
    {
      protocol: { minReaderVersion: 1, minWriterVersion: 2, readerFeatures: ['timestampNtz'] },
    },
  ]);
  await assert.rejects(writerFor(mismatchedProtocol.io).load(), { code: 'KAFKA_RECORD_INVALID' });

  for (const action of [
    { protocol: { minReaderVersion: 2, minWriterVersion: 2 } },
    {
      metaData: {
        id: 'id',
        format: { provider: 'parquet', options: {} },
        schemaString: JSON.stringify({
          type: 'struct',
          fields: [{ name: 'ts', type: 'timestamp_ntz', nullable: true, metadata: {} }],
        }),
        partitionColumns: [],
        configuration: {},
      },
    },
    {
      metaData: {
        id: 'id',
        format: { provider: 'delta', options: {} },
        schemaString: '{}',
        partitionColumns: [],
        configuration: {},
      },
    },
    {
      metaData: {
        id: 'id',
        format: { provider: 'parquet', options: {} },
        schemaString: '{}',
        partitionColumns: [],
        configuration: { 'delta.enableChangeDataFeed': 'true' },
      },
    },
    {
      metaData: {
        id: 'id',
        format: { provider: 'parquet', options: {} },
        schemaString: '{}',
        partitionColumns: [],
        configuration: { 'delta.enableChangeDataFeed': 'maybe' },
      },
    },
    {
      metaData: {
        id: 'id',
        format: { provider: 'parquet', options: {} },
        schemaString: '{}',
        partitionColumns: [],
        configuration: { 'delta.enableDeletionVectors': 'true' },
      },
    },
    {
      metaData: {
        id: 'id',
        format: { provider: 'parquet', options: {} },
        schemaString: '{}',
        partitionColumns: [],
        configuration: { 'delta.constraints.id': 'id > 0' },
      },
    },
    {
      metaData: {
        id: 'id',
        format: { provider: 'parquet', options: {} },
        schemaString: JSON.stringify({
          type: 'struct',
          fields: [
            {
              name: 'id',
              type: 'long',
              nullable: true,
              metadata: { 'delta.generationExpression': 'id + 1' },
            },
          ],
        }),
        partitionColumns: [],
        configuration: {},
      },
    },
    {
      metaData: {
        id: 'id',
        format: { provider: 'parquet', options: {} },
        schemaString: '{}',
        partitionColumns: ['p'],
        configuration: {},
      },
    },
  ]) {
    const unsupported = memoryFileIO();
    addCommit(unsupported.files, 0, [
      { protocol: { minReaderVersion: 1, minWriterVersion: 2 } },
      {
        metaData: {
          id: 'id',
          format: { provider: 'parquet', options: {} },
          schemaString: JSON.stringify({ type: 'struct', fields: [] }),
          partitionColumns: [],
          configuration: {},
        },
      },
    ]);
    addCommit(unsupported.files, 1, [action]);
    await assert.rejects(writerFor(unsupported.io).load(), { code: 'SCHEMA_UNSUPPORTED' });
  }

  const cdfDisabled = memoryFileIO();
  await writerFor(cdfDisabled.io).ensureSchema(schema);
  const metadata = new TextDecoder()
    .decode(cdfDisabled.files.get(logPath(0)))
    .trim()
    .split(/\r?\n/u)
    .map((line) => JSON.parse(line))
    .find((action) => action.metaData).metaData;
  metadata.configuration['DELTA.enableChangeDataFeed'] = ' FALSE ';
  addCommit(cdfDisabled.files, 1, [{ metaData: metadata }]);
  assert.equal((await writerFor(cdfDisabled.io).load()).version, 1n);

  const upsert = memoryFileIO();
  const upsertWriter = writerFor(upsert.io);
  await upsertWriter.ensureSchema(schema);
  await assert.rejects(
    upsertWriter.upsert(
      [
        {
          cflt_key: 'key',
          partition: 'zero',
          value: 'bad',
        },
      ],
      [],
      ['cflt_key', 'partition'],
      checkpoint(1),
    ),
    { code: 'KAFKA_RECORD_INVALID' },
  );
});

test('loads file versions incrementally and validates checkpoint and action data', async () => {
  const { io, files } = memoryFileIO({ getFileVersion: true });
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  const first = await writer.load();
  addCommit(files, 1, [{ txn: { appId: 'tableflow-source:orders:0', version: 4 } }]);
  const refreshed = await writer.load();
  assert.equal(refreshed.version, 1n);
  assert.equal(refreshed.sourceTxnOffsets.get('orders\u00000').nextOffset, 4n);
  assert.equal(first.version, 0n);

  const invalidCheckpoint = memoryFileIO();
  const invalidCheckpointWriter = await legacyWriterFor(invalidCheckpoint);
  addCommit(invalidCheckpoint.files, 1, [
    { commitInfo: { userMetadata: '{' } },
    { txn: { appId: 'tests:orders', version: 1 } },
  ]);
  await assert.rejects(invalidCheckpointWriter.load(), { code: 'KAFKA_RECORD_INVALID' });

  const invalidCoordinates = memoryFileIO();
  const invalidCoordinatesWriter = await legacyWriterFor(invalidCoordinates);
  addCommit(invalidCoordinates.files, 1, [
    { commitInfo: { userMetadata: '[{"topic":"orders","partition":-1,"nextOffset":"x"}]' } },
    { txn: { appId: 'tests:orders', version: 1 } },
  ]);
  await assert.rejects(invalidCoordinatesWriter.load(), { code: 'KAFKA_RECORD_INVALID' });

  const nonArrayCheckpoint = memoryFileIO();
  const nonArrayCheckpointWriter = await legacyWriterFor(nonArrayCheckpoint);
  addCommit(nonArrayCheckpoint.files, 1, [
    { commitInfo: { userMetadata: '{}' } },
    { txn: { appId: 'tests:orders', version: 1 } },
  ]);
  await assert.rejects(nonArrayCheckpointWriter.load(), { code: 'KAFKA_RECORD_INVALID' });

  const badAdd = memoryFileIO();
  await writerFor(badAdd.io).ensureSchema(schema);
  addCommit(badAdd.files, 1, [{ add: { path: 4 } }]);
  await assert.rejects(writerFor(badAdd.io).load(), { code: 'KAFKA_RECORD_INVALID' });

  const badMetadata = memoryFileIO();
  addCommit(badMetadata.files, 0, [
    {
      metaData: {
        id: 'id',
        schemaString: '{}',
        partitionColumns: [],
        format: { provider: 'parquet', options: {} },
        configuration: { invalid: 3 },
      },
    },
  ]);
  await assert.rejects(writerFor(badMetadata.io).load(), { code: 'KAFKA_RECORD_INVALID' });

  const badFeatures = memoryFileIO();
  addCommit(badFeatures.files, 0, [
    { protocol: { minReaderVersion: 1, minWriterVersion: 2, readerFeatures: [1] } },
    {
      metaData: {
        id: 'id',
        schemaString: JSON.stringify({ type: 'struct', fields: [] }),
        partitionColumns: [],
        format: { provider: 'parquet', options: {} },
        configuration: {},
      },
    },
  ]);
  await assert.rejects(writerFor(badFeatures.io).load(), { code: 'KAFKA_RECORD_INVALID' });

  const incompleteMetadata = memoryFileIO();
  addCommit(incompleteMetadata.files, 0, [{ protocol: { minReaderVersion: 1, minWriterVersion: 2 } }]);
  await assert.rejects(writerFor(incompleteMetadata.io).load(), { code: 'KAFKA_RECORD_INVALID' });

  const missingProtocol = memoryFileIO();
  addCommit(missingProtocol.files, 0, [
    {
      metaData: {
        id: 'id',
        schemaString: JSON.stringify({ type: 'struct', fields: [] }),
        partitionColumns: [],
        format: { provider: 'parquet', options: {} },
        configuration: {},
      },
    },
  ]);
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

  let conflictInserted = false;
  const conflict = memoryFileIO({
    onWrite: async (path, _data, files) => {
      if (path === logPath(1) && !conflictInserted) {
        conflictInserted = true;
        files.set(path, bytes(`${JSON.stringify({ commitInfo: { userMetadata: '[]' } })}\n`));
      }
    },
  });
  const conflictWriter = writerFor(conflict.io);
  await conflictWriter.ensureSchema(schema);
  await conflictWriter.append([{ cflt_key: 'k1', partition: 0, value: 'first' }], checkpoint(1));
  assert.equal((await conflictWriter.load()).version, 2n);
  assert.equal([...conflict.files.keys()].filter((path) => /part-.*\.parquet$/u.test(path)).length, 1);

  let conflictLogReads = 0;
  const unreadableConflict = memoryFileIO({
    onWrite: async (path, _data, files) => {
      if (path === logPath(1) && !files.has(path)) {
        files.set(path, bytes(`${JSON.stringify({ commitInfo: { userMetadata: '[]' } })}\n`));
      }
    },
    onRead: async (path) => {
      if (path === logPath(1) && ++conflictLogReads === 2) {
        throw new Error('temporary conflict read failure');
      }
    },
  });
  const unreadableWriter = writerFor(unreadableConflict.io);
  await unreadableWriter.ensureSchema(schema);
  await unreadableWriter.append([{ cflt_key: 'k', partition: 0, value: 'v' }], checkpoint(1));
  assert.equal(conflictLogReads >= 2, true);
  assert.equal((await unreadableWriter.load()).version, 2n);

  let deleteFailed = false;
  const undeletableConflict = memoryFileIO({
    onWrite: async (path, _data, files) => {
      if (path === logPath(1) && !files.has(path)) {
        files.set(path, bytes(`${JSON.stringify({ commitInfo: { userMetadata: '[]' } })}\n`));
      }
    },
    onDelete: async () => {
      deleteFailed = true;
      throw new Error('storage cleanup unavailable');
    },
  });
  const undeletableWriter = writerFor(undeletableConflict.io);
  await undeletableWriter.ensureSchema(schema);
  await undeletableWriter.append([{ cflt_key: 'k', partition: 0, value: 'v' }], checkpoint(1));
  assert.equal(deleteFailed, true);
  assert.equal((await undeletableWriter.load()).version, 2n);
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
  assert.deepEqual((await writerFor(initializationRace.io).ensureSchema(schema)).schema, schema);

  const initializationFailure = memoryFileIO({
    onWrite: async (path) => {
      if (path === logPath(0)) throw new Error('storage unavailable');
    },
  });
  await assert.rejects(writerFor(initializationFailure.io).ensureSchema(schema), {
    code: 'MATERIALIZATION_FAILED',
  });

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
  await assert.rejects(changingWriter.append([{ cflt_key: 'k', partition: 0, value: 'v' }], checkpoint(1)), {
    code: 'MATERIALIZATION_FAILED',
    message: /changed repeatedly/u,
  });
  assert.equal(conflicts, 5);
});

test('a competing table creator still gets the requested nullable schema before the first write', async () => {
  const winner = memoryFileIO();
  await writerFor(winner.io).ensureSchema(schema);
  const { io, files } = memoryFileIO({
    onWrite(path) {
      if (path === logPath(0)) files.set(path, winner.files.get(path));
    },
  });
  const writer = writerFor(io);
  const ready = await writer.ensureSchema(schemaWithNote);
  assert.deepEqual(
    ready.schema.fields.map((field) => field.name),
    ['cflt_key', 'partition', 'value', 'note'],
  );
  const row = { cflt_key: 'a', partition: 0, value: 'order', note: 'paid' };
  const written = await writer.append([row], checkpoint(1));
  assert.deepEqual(await activeRows(io, written), [row]);
});

test('a lost response to a schema commit recovers exactly one version', async () => {
  let writes = 0;
  const { io, files } = memoryFileIO({
    onWrite(path, body) {
      if (path === logPath(0) || !path.includes('/_delta_log/')) return;
      files.set(path, body);
      writes++;
      throw Object.assign(new Error('lost acknowledgment'), { code: 'ECONNRESET' });
    },
  });
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  const evolved = await writer.ensureSchema(schemaWithNote);
  assert.equal(writes, 1);
  assert.equal(evolved.version, 1n);
  assert.deepEqual(evolved.schema, (await writerFor(io).load()).schema);
});

test('a confirmed lost response still produces the due Parquet checkpoint', async () => {
  const { io, files } = memoryFileIO({
    onWrite(path, body) {
      if (path !== logPath(10)) return;
      files.set(path, body);
      throw new Error('lost acknowledgment');
    },
  });
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  for (let n = 1; n <= 10; n++) await writer.append([], checkpoint(n));
  assert.ok(files.has(location + '/_delta_log/00000000000000000010.checkpoint.parquet'));
  for (let n = 0; n <= 10; n++) files.delete(logPath(n));
  assert.equal((await writerFor(io).load()).sourceOffsets.get('orders\u00000').nextOffset, 10n);
});

for (const advanced of [false, true]) {
  test(
    'a replaced Delta log invalidates cached offsets' + (advanced ? ' with a newer tail' : ''),
    async () => {
      const old = memoryFileIO({ getFileVersion: true });
      const worker = writerFor(old.io);
      await worker.ensureSchema(schema);
      await worker.append([{ cflt_key: 'old', partition: 0, value: 'old' }], checkpoint(8));
      const replacement = memoryFileIO();
      const other = writerFor(replacement.io);
      await other.ensureSchema(schema);
      await other.append([{ cflt_key: 'new', partition: 0, value: 'new' }], checkpoint(1));
      if (advanced) await other.append([], checkpoint(2));
      old.files.clear();
      for (const [path, body] of replacement.files) old.files.set(path, body);
      await assert.rejects(worker.load(), {
        code: 'MATERIALIZATION_FAILED',
        message: /changed|replaced/u,
      });
      await assert.rejects(worker.append([], checkpoint(9)), { code: 'MATERIALIZATION_FAILED' });
      assert.deepEqual(old.files, replacement.files);
      assert.equal(
        (await writerFor(old.io).load()).sourceOffsets.get('orders\u00000').nextOffset,
        advanced ? 2n : 1n,
      );
    },
  );
}

for (const phase of ['loaded batch', 'covered offset', 'append upload', 'merge upload']) {
  test('a table replacement blocks the old worker after ' + phase, async () => {
    const replacement = memoryFileIO();
    const other = writerFor(replacement.io);
    await other.ensureSchema(schema);
    await other.append([{ cflt_key: 'one', partition: 0, value: 'new' }], checkpoint(1));
    let swapOnUpload = false;
    const { io, files } = memoryFileIO({
      onWrite(path) {
        if (!swapOnUpload || !path.endsWith('.parquet')) return;
        swapOnUpload = false;
        replace();
      },
    });
    function replace() {
      files.clear();
      for (const [path, body] of replacement.files) files.set(path, body);
    }
    const writer = writerFor(io);
    await writer.ensureSchema(schema);
    const loaded = await writer.append([{ cflt_key: 'old', partition: 0, value: 'old' }], checkpoint(3));
    swapOnUpload = phase.endsWith('upload');
    if (!swapOnUpload) replace();
    const rows = [{ cflt_key: 'four', partition: 0, value: 'paid' }];
    const offsets = checkpoint(phase === 'covered offset' ? 2 : 4);
    const write =
      phase === 'merge upload'
        ? writer.upsert(rows, [], ['cflt_key', 'partition'], offsets)
        : writer.append(rows, offsets, undefined, swapOnUpload ? undefined : loaded);
    await assert.rejects(write, { code: 'MATERIALIZATION_FAILED', message: /changed|replaced/u });
    assert.deepEqual(files, replacement.files);
    assert.equal((await writerFor(io).load()).sourceOffsets.get('orders\u00000').nextOffset, 1n);
  });
}

for (const changed of [0, 1]) {
  test('a matching maintenance commit still checks retained Delta commit ' + changed, async () => {
    const { io, files } = memoryFileIO();
    const writer = writerFor(io);
    await writer.ensureSchema(schema);
    await writer.append([], checkpoint(8));
    addCommit(files, 2, [{ commitInfo: { operation: 'OPTIMIZE' } }]);
    const restarted = writerFor(io);
    for (const worker of [writer, restarted]) assert.equal((await worker.load()).version, 2n);
    rewriteCommit(files, changed, (action) => {
      if (action.metaData) action.metaData.id = 'different-table';
      if (action.txn?.appId === 'tableflow-source:orders:0') action.txn.version = 1;
    });
    for (const worker of [writer, restarted]) {
      await assert.rejects(worker.load(), { code: 'MATERIALIZATION_FAILED', message: /changed/u });
    }
  });
}

test('a restart at a checkpoint reuses its retained JSON to verify subsequent polls', async () => {
  let checkpointReads = 0;
  const { io, files } = memoryFileIO({
    onRead(path) {
      if (path.endsWith('.checkpoint.parquet')) checkpointReads++;
    },
  });
  const first = writerFor(io);
  await first.ensureSchema(schema);
  for (let n = 1; n <= 10; n++) await first.append([], checkpoint(n));
  const restarted = writerFor(io);
  assert.equal((await restarted.load()).version, 10n);
  assert.equal((await restarted.load()).version, 10n);
  assert.equal(checkpointReads, 1);
  addCommit(files, 10, [{ txn: { appId: 'tableflow-source:orders:0', version: 1 } }]);
  await assert.rejects(restarted.load(), { code: 'MATERIALIZATION_FAILED', message: /changed/u });
});

test('a worker can advance from a retired cached commit to a complete newer checkpoint', async () => {
  const { io, files } = memoryFileIO();
  const first = writerFor(io);
  await first.ensureSchema(schema);
  await first.append([], checkpoint(1));
  const other = writerFor(io);
  for (let n = 2; n <= 10; n++) await other.append([], checkpoint(n));
  for (let n = 0; n <= 10; n++) files.delete(logPath(n));
  assert.equal((await first.load()).sourceOffsets.get('orders\u00000').nextOffset, 10n);
  assert.equal((await first.append([], checkpoint(11))).version, 11n);
  assert.equal((await writerFor(io).load()).sourceOffsets.get('orders\u00000').nextOffset, 11n);
});

test('disjoint Delta retries reuse the staged append across log races', async () => {
  let uploads = 0;
  const { io, files } = memoryFileIO({
    onWrite(path) {
      if (path.endsWith('.parquet')) uploads++;
      for (let n = 2; n <= 5; n++) {
        if (path !== logPath(n)) continue;
        addCommit(files, n, [{ txn: { appId: 'tableflow-source:orders:1', version: n } }]);
        if (n % 2 === 0) throw new Error('concurrent commit');
      }
    },
  });
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  await writer.append([], checkpoint(1));
  const row = { cflt_key: 'once', partition: 0, value: 'paid' };
  const committed = await writer.append([row], checkpoint(2));
  assert.equal(committed.version, 6n);
  assert.equal(uploads, 1);
  assert.deepEqual(await activeRows(io, committed), [row]);
  const fresh = await writerFor(io).load();
  assert.equal(fresh.sourceOffsets.get('orders\u00000').nextOffset, 2n);
  assert.equal(fresh.sourceOffsets.get('orders\u00001').nextOffset, 5n);
});

test('a concurrent schema rollback requires revalidation before retrying a staged append', async () => {
  const { io, files } = memoryFileIO({
    onWrite(path) {
      if (path === logPath(3)) addCommit(files, 3, [restoreAction(1), { metaData: initial.metadata }]);
    },
  });
  const writer = writerFor(io);
  const initial = await writer.ensureSchema(schema);
  await writer.append([], checkpoint(1));
  await writer.ensureSchema(schemaWithNote);
  const row = { cflt_key: 'order', partition: 0, value: 'v', note: 'paid' };
  await assert.rejects(writer.append([row], checkpoint(2)), {
    code: 'MATERIALIZATION_FAILED',
    retryable: true,
    message: /schema changed/u,
  });
  assert.equal((await writer.load()).sourceOffsets.get('orders\u00000').nextOffset, 1n);
  assert.equal([...files.keys()].filter((path) => path.endsWith('.parquet')).length, 0);
  await writer.ensureSchema(schemaWithNote);
  assert.deepEqual(await activeRows(io, await writer.append([row], checkpoint(2))), [row]);
});

test('a lost response followed by a failed confirmation stops automatic retries', async () => {
  const { isRetryableMaterializationError } = await import('../dist/retry-policy.js');
  let unavailable = false;
  const { io, files } = memoryFileIO({
    onWrite(path, body) {
      if (path !== logPath(1)) return;
      files.set(path, body);
      unavailable = true;
      throw Object.assign(new Error('connection reset'), { code: 'ECONNRESET' });
    },
    onRead() {
      if (unavailable) throw Object.assign(new Error('read timed out'), { code: 'ETIMEDOUT' });
    },
  });
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  const rows = [{ cflt_key: 'once', partition: 0, value: 'paid' }];
  await assert.rejects(writer.append(rows, checkpoint(1)), (error) => {
    assert.equal(error.code, 'MATERIALIZATION_FAILED');
    assert.match(error.message, /outcome could not be confirmed/u);
    assert.equal(isRetryableMaterializationError(error), false);
    return true;
  });
  unavailable = false;
  const recovered = await writerFor(io).append(rows, checkpoint(1));
  assert.equal(recovered.version, 1n);
  assert.deepEqual(await activeRows(io, recovered), rows);
});

test('a missing commit after a lost response keeps the write outcome unknown', async () => {
  const { isRetryableMaterializationError } = await import('../dist/retry-policy.js');
  let hidden = false;
  const { io } = memoryFileIO({
    onWrite(path, body, files) {
      if (path !== logPath(2)) return;
      files.set(path, body);
      hidden = true;
      throw Object.assign(new Error('connection reset'), { code: 'ECONNRESET' });
    },
    onRead(path) {
      if (hidden && path === logPath(2))
        throw Object.assign(new Error('not visible yet'), { code: 'ENOENT' });
    },
  });
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  await writer.append([], checkpoint(1));
  const rows = [{ cflt_key: 'once', partition: 0, value: 'paid' }];
  await assert.rejects(writer.append(rows, checkpoint(2)), (error) => {
    assert.equal(error.deltaCode, 'COMMIT_STATE_UNKNOWN');
    assert.equal(isRetryableMaterializationError(error), false);
    return true;
  });
  hidden = false;
  const recovered = await writerFor(io).append(rows, checkpoint(2));
  assert.equal(recovered.version, 2n);
  assert.deepEqual(await activeRows(io, recovered), rows);
});

test('fails safely when a concurrent Delta writer advances only part of a batch', async () => {
  let raced = false;
  const storage = memoryFileIO({
    onWrite: async (path, _data, files) => {
      if (path !== logPath(2) || raced) return;
      raced = true;
      files.set(
        path,
        bytes(
          [
            { commitInfo: { operation: 'WRITE' } },
            { txn: { appId: 'tableflow-source:orders:0', version: 2, lastUpdated: 1 } },
          ]
            .map((action) => JSON.stringify(action))
            .join('\n') + '\n',
        ),
      );
    },
  });
  const writer = writerFor(storage.io);
  await writer.ensureSchema(schema);
  await writer.append([{ cflt_key: 'first', partition: 0, value: 'first' }], checkpoint(1));
  const batchCheckpoint = new Map([
    ['orders\u00000', { topic: 'orders', partition: 0, nextOffset: 2n }],
    ['orders\u00001', { topic: 'orders', partition: 1, nextOffset: 1n }],
  ]);

  await assert.rejects(
    writer.append(
      [
        { cflt_key: 'second', partition: 0, value: 'second' },
        { cflt_key: 'third', partition: 1, value: 'third' },
      ],
      batchCheckpoint,
    ),
    { code: 'MATERIALIZATION_FAILED', message: /advanced part of this Kafka batch/u },
  );
  assert.equal([...storage.files.keys()].filter((path) => /part-.*\.parquet$/u.test(path)).length, 1);
});

test('rejects append-only upserts and cleans data after failed commits', async () => {
  const { io, files } = memoryFileIO();
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  const metadata = new TextDecoder()
    .decode(files.get(logPath(0)))
    .split(/\r?\n/u)
    .filter(Boolean)
    .map((line) => JSON.parse(line));
  metadata[2].metaData.configuration['delta.appendOnly'] = 'true';
  files.set(logPath(0), bytes(metadata.map((action) => JSON.stringify(action)).join('\n')));
  const appendOnly = writerFor(io);
  await assert.rejects(appendOnly.upsert([], [], ['cflt_key', 'partition'], checkpoint(1)), {
    code: 'SCHEMA_UNSUPPORTED',
  });

  let raced = false;
  const retry = memoryFileIO({
    onWrite: async (path, _data, files) => {
      if (path === logPath(1) && !raced) {
        raced = true;
        files.set(path, bytes(`${JSON.stringify({ commitInfo: { userMetadata: '[]' } })}\n`));
        throw new Error('concurrent commit won');
      }
    },
    onDelete: async () => {
      throw new Error('temporary storage cleanup failure');
    },
  });
  const retryWriter = writerFor(retry.io);
  await retryWriter.ensureSchema(schema);
  await retryWriter.append([{ cflt_key: 'k', partition: 0, value: 'v' }], checkpoint(1));
  assert.equal((await retryWriter.load()).version, 2n);
  assert.equal([...retry.files.keys()].filter((path) => /part-.*\.parquet$/u.test(path)).length, 2);

  const encodeFailure = memoryFileIO();
  const encodeWriter = writerFor(encodeFailure.io);
  await encodeWriter.ensureSchema(schema);
  await assert.rejects(
    encodeWriter.append(
      [
        {
          cflt_key: 'k',
          partition: 'not-an-int',
          value: 'v',
        },
      ],
      checkpoint(1),
    ),
    { code: 'MATERIALIZATION_FAILED', message: /encode/u },
  );
});

test('validates Delta add, remove, commit, and transaction actions', async (t) => {
  const invalidActions = [
    [{}, 'KAFKA_RECORD_INVALID'],
    [{ add: {}, remove: {} }, 'KAFKA_RECORD_INVALID'],
    [{ unsupportedAction: {} }, 'SCHEMA_UNSUPPORTED'],
    [{ add: null }, 'KAFKA_RECORD_INVALID'],
    [{ add: { ...validAdd(), partitionValues: [] } }, 'KAFKA_RECORD_INVALID'],
    [{ add: { ...validAdd(), partitionValues: { p: 1 } } }, 'KAFKA_RECORD_INVALID'],
    [{ add: { ...validAdd(), size: -1 } }, 'KAFKA_RECORD_INVALID'],
    [{ add: { ...validAdd(), size: Number.MAX_SAFE_INTEGER + 1 } }, 'KAFKA_RECORD_INVALID'],
    [{ add: { ...validAdd(), modificationTime: 1.5 } }, 'KAFKA_RECORD_INVALID'],
    [{ add: { ...validAdd(), dataChange: 1 } }, 'KAFKA_RECORD_INVALID'],
    [{ add: { ...validAdd(), path: '' } }, 'KAFKA_RECORD_INVALID'],
    [{ add: { ...validAdd(), path: 'bad%2' } }, 'KAFKA_RECORD_INVALID'],
    [{ add: { ...validAdd(), path: 'bad\u0000path' } }, 'KAFKA_RECORD_INVALID'],
    [{ add: { ...validAdd(), deletionVector: {} } }, 'SCHEMA_UNSUPPORTED'],
    [{ add: { ...validAdd(), baseRowId: 0 } }, 'SCHEMA_UNSUPPORTED'],
    [{ add: { ...validAdd(), defaultRowCommitVersion: 0 } }, 'SCHEMA_UNSUPPORTED'],
    [{ remove: null }, 'KAFKA_RECORD_INVALID'],
    [{ remove: { path: 'part-file.parquet' } }, 'KAFKA_RECORD_INVALID'],
    [{ remove: { ...validRemove(), deletionTimestamp: 'now' } }, 'KAFKA_RECORD_INVALID'],
    [{ remove: { ...validRemove(), path: '%xx' } }, 'KAFKA_RECORD_INVALID'],
    [{ remove: { ...validRemove(), extendedFileMetadata: 'true' } }, 'KAFKA_RECORD_INVALID'],
    [{ remove: { ...validRemove(), deletionVector: {} } }, 'SCHEMA_UNSUPPORTED'],
    [{ remove: { ...validRemove(), baseRowId: 0 } }, 'SCHEMA_UNSUPPORTED'],
    [{ remove: { ...validRemove(), defaultRowCommitVersion: 0 } }, 'SCHEMA_UNSUPPORTED'],
    [{ commitInfo: null }, 'KAFKA_RECORD_INVALID'],
    [{ txn: null }, 'KAFKA_RECORD_INVALID'],
    [{ txn: { appId: '', version: 1 } }, 'KAFKA_RECORD_INVALID'],
    [{ txn: { appId: 'other', version: 1.5 } }, 'KAFKA_RECORD_INVALID'],
    [{ txn: { appId: 'tests:orders', version: -1 } }, 'KAFKA_RECORD_INVALID'],
  ];

  for (const [index, [action, code]] of invalidActions.entries()) {
    await t.test(`rejects invalid action ${index + 1}`, async () => {
      const storage = memoryFileIO();
      await writerFor(storage.io).ensureSchema(schema);
      addCommit(storage.files, 1, [action]);
      await assert.rejects(writerFor(storage.io).load(), { code });
    });
  }

  const storage = memoryFileIO();
  await writerFor(storage.io).ensureSchema(schema);
  const initialActions = new TextDecoder()
    .decode(storage.files.get(logPath(0)))
    .trim()
    .split(/\r?\n/u)
    .map((line) => JSON.parse(line));
  const metadata = initialActions.find((action) => action.metaData).metaData;
  metadata.configuration['tableflow.kafka.offsets'] = '[{"topic":"orders","partition":0,"nextOffset":"8"}]';
  addCommit(storage.files, 1, [
    { metaData: metadata },
    { add: validAdd({ path: 'part-file.parquet', stats: '{"numRecords":1}' }) },
    { add: validAdd({ path: 'part-file.parquet', size: 2, stats: '{"numRecords":1}' }) },
    {
      remove: validRemove({
        path: 'missing-file.parquet',
        deletionTimestamp: -1,
        extendedFileMetadata: true,
      }),
    },
    { commitInfo: { operation: 'WRITE' } },
    { txn: { appId: 'other', version: 1 } },
    { txn: { appId: 'tableflow-source:orders:0', version: 8 } },
    { txn: { appId: 'tableflow-source:%ZZ:0', version: 4 } },
    { txn: { appId: 'tableflow-source:negative:0', version: -1 } },
  ]);
  const snapshot = await writerFor(storage.io).load();
  assert.equal(snapshot.activeFiles.length, 1);
  assert.equal(snapshot.activeFiles[0].size, 2);
  assert.equal(snapshot.activeFiles[0].stats, '{"numRecords":1}');
  assert.equal(snapshot.sourceTxnOffsets.get('orders\u00000').nextOffset, 8n);
  assert.equal(snapshot.sourceTxnOffsets.has('negative\u00000'), false);
});

test('recovers legacy commit-info offsets and tracks materializer transactions', async () => {
  const storage = memoryFileIO();
  const writer = await legacyWriterFor(storage);
  addCommit(storage.files, 1, [
    { commitInfo: { userMetadata: '[{"topic":"orders","partition":0,"nextOffset":"4"}]' } },
    { txn: { appId: 'tests:orders', version: 1 } },
    { txn: { appId: 'tableflow-source:orders:0', version: 2 } },
    { txn: { appId: 'tableflow-source:orders:0', version: 5 } },
  ]);
  const snapshot = await writer.load();
  assert.equal(snapshot.hasMaterializerTransaction, true);
  assert.equal(snapshot.materializerTxnVersion, 1n);
  assert.equal(snapshot.sourceOffsetsFromCommitInfo, true);
  assert.equal(snapshot.sourceOffsets.get('orders\u00000').nextOffset, 4n);
  assert.equal(snapshot.sourceTxnOffsets.get('orders\u00000').nextOffset, 5n);
});

test('reads legacy source transactions with encoded topics', async () => {
  const storage = memoryFileIO();
  const writer = await legacyWriterFor(storage);
  addCommit(storage.files, 1, [
    { txn: { appId: 'tableflow-source:%6Frders:3', version: 7 } },
    { txn: { appId: 'tableflow-source:%ZZ:1', version: 1 } },
    { commitInfo: { userMetadata: '[{"topic":"orders","partition":3,"nextOffset":"7"}]' } },
    { txn: { appId: 'tests:orders', version: 1 } },
  ]);
  const snapshot = await writer.load();
  assert.equal(snapshot.sourceOffsets.get('orders\u00003').nextOffset, 7n);
  assert.equal(snapshot.sourceTxnOffsets.size, 1);
});

test('rejects nonempty Tableflow tables without any source offsets', async () => {
  const storage = memoryFileIO();
  await writerFor(storage.io).ensureSchema(schema);
  addCommit(storage.files, 1, [
    {
      add: { path: 'data/part.parquet', partitionValues: {}, size: 1, modificationTime: 1, dataChange: true },
    },
  ]);
  await assert.rejects(writerFor(storage.io).load(), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /no Kafka offsets for a nonempty table/u,
  });
});

test('rejects incomplete legacy checkpoints and malformed metadata offset summaries', async (t) => {
  const legacy = memoryFileIO();
  const legacyWriter = await legacyWriterFor(legacy);
  addCommit(legacy.files, 1, [{ commitInfo: {} }, { txn: { appId: 'tests:orders', version: 1 } }]);
  await assert.rejects(legacyWriter.load(), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /no complete Kafka offset checkpoint/u,
  });
  addCommit(legacy.files, 1, [
    { commitInfo: { userMetadata: '[{"topic":"orders","partition":0,"nextOffset":"2"}]' } },
    { txn: { appId: 'tests:orders', version: 1 } },
  ]);
  assert.equal((await legacyWriter.load()).sourceOffsets.get('orders\u00000').nextOffset, 2n);

  const summaries = [
    ['{', /invalid JSON/u],
    ['{}', /must be an array/u],
    ['[{"topic":"orders","partition":0,"nextOffset":"2","next\\u004fffset":"9"}]', /invalid JSON/u],
    ['[{"topic":"orders","partition":1.00000000000000001,"nextOffset":"2"}]', /invalid coordinates/u],
    ['[{"topic":"orders","partition":-1,"nextOffset":"2"}]', /invalid coordinates/u],
    [
      '[{"topic":"orders","partition":0,"nextOffset":"2"},{"topic":"orders","partition":0,"nextOffset":"3"}]',
      /duplicate partitions/u,
    ],
  ];
  for (const [index, [encoded, message]] of summaries.entries()) {
    await t.test('rejects legacy commit checkpoint ' + (index + 1), async () => {
      const storage = memoryFileIO();
      const writer = await legacyWriterFor(storage);
      addCommit(storage.files, 1, [
        { commitInfo: { userMetadata: encoded } },
        { txn: { appId: 'tests:orders', version: 1 } },
      ]);
      await assert.rejects(writer.load(), { code: 'KAFKA_RECORD_INVALID', message });
    });
    await t.test(`rejects metadata checkpoint ${index + 1}`, async () => {
      const storage = memoryFileIO();
      await writerFor(storage.io).ensureSchema(schema);
      const initialActions = new TextDecoder()
        .decode(storage.files.get(logPath(0)))
        .trim()
        .split(/\r?\n/u)
        .map((line) => JSON.parse(line));
      const metadata = initialActions.find((action) => action.metaData).metaData;
      metadata.configuration['tableflow.kafka.offsets'] = encoded;
      addCommit(storage.files, 1, [{ metaData: metadata }]);
      await assert.rejects(writerFor(storage.io).load(), {
        code: 'KAFKA_RECORD_INVALID',
        message,
      });
    });
  }
});

function restoreAction(version) {
  return { commitInfo: { operation: 'RESTORE', operationParameters: { version: String(version) } } };
}

for (const target of [0, 1]) {
  test('replaying a Delta RESTORE to version ' + target + ' survives another restart', async () => {
    const { io, files } = memoryFileIO();
    const writer = writerFor(io);
    await writer.ensureSchema(schema);
    const rows = ['first', 'second'].map((value) => ({ cflt_key: value, partition: 0, value }));
    await writer.append([rows[0]], checkpoint(1));
    const before = await writer.append([rows[1]], checkpoint(2));
    addCommit(files, 3, [
      restoreAction(target),
      ...before.activeFiles.slice(target).map(({ path }) => ({ remove: { path, dataChange: true } })),
    ]);
    const restored = await writer.load();
    assert.deepEqual(await activeRows(io, restored), rows.slice(0, target));
    assert.equal(restored.sourceOffsets.get('orders\u00000').nextOffset, BigInt(target));
    const replay = rows.slice(target);
    await writer.append(replay, checkpoint(2));

    // The replay ended exactly at the pre-restore offset. Retrying it after a
    // cold start must reuse the same version, even before a Parquet checkpoint.
    const fresh = writerFor(io);
    assert.equal((await fresh.load()).sourceOffsets.get('orders\u00000').nextOffset, 2n);
    const retry = await fresh.append(replay, checkpoint(2));
    assert.equal(retry.version, 4n);
    assert.deepEqual(await activeRows(io, retry), rows);
  });
}

test('an empty external restore target still needs a verified Kafka checkpoint', async () => {
  const { io, files } = memoryFileIO();
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  rewriteCommit(files, 0, (action) => {
    if (action.metaData) action.metaData.configuration = {};
  });
  await writerFor(io).append([], checkpoint(1));
  addCommit(files, 2, [restoreAction(0)]);
  await assert.rejects(writerFor(io).load(), {
    code: 'MATERIALIZATION_FAILED',
    message: /RESTORE target version 0 has no complete Kafka checkpoint/u,
  });
});

const schemaWithNote = defineSchema([
  { name: 'cflt_key', type: 'string', required: true },
  { name: 'partition', type: 'int', required: true },
  { name: 'value', type: 'string', required: false },
  { name: 'note', type: 'string', required: false },
]);

test('a metadata rollback survives a schema checkpoint and replays the next missing row', async () => {
  const { io, files } = memoryFileIO();
  const writer = writerFor(io);
  const initial = await writer.ensureSchema(schema);
  const row = (n) => ({ cflt_key: String(n), partition: 0, value: String(n) });
  for (let n = 1; n <= 8; n++) {
    const positions = n === 8 ? new Map([...checkpoint(n), ...checkpoint(4, 'orders', 1)]) : checkpoint(n);
    await writer.append([row(n)], positions);
  }
  const before = await writer.load();
  const metadata = structuredClone(initial.metadata);
  metadata.configuration['tableflow.kafka.offsets'] = '[{"topic":"orders","partition":0,"nextOffset":"1"}]';
  addCommit(files, 9, [
    { commitInfo: { operation: 'WRITE' } },
    { metaData: metadata },
    ...before.activeFiles.slice(1).map(({ path }) => ({ remove: { path, dataChange: true } })),
  ]);
  const offset = (snapshot) => snapshot.sourceOffsets.get('orders\u00000').nextOffset;
  assert.equal(offset(await writerFor(io).load()), 1n);
  const evolved = await writer.ensureSchema(schemaWithNote);
  assert.equal(offset(evolved), 1n);
  const cold = await writerFor(io).load();
  assert.equal(offset(cold), 1n);
  // This partition first appeared after the restored version.
  assert.equal(cold.sourceOffsets.get('orders\u00001').nextOffset, 0n);

  // A schema checkpoint must stand on its own after the JSON log is compacted.
  for (let n = 0; n <= 10; n++) files.delete(logPath(n));
  const fresh = writerFor(io);
  assert.equal(offset(await fresh.load()), 1n);
  const replay = await fresh.append([row(2)], checkpoint(2));
  assert.equal(replay.version, 11n);
  assert.equal(offset(replay), 2n);
  assert.deepEqual(
    (await activeRows(io, replay)).map((item) => item.value),
    ['1', '2'],
  );
});

test('a legacy schema checkpoint recovers metadata offsets over stale transactions', async () => {
  const { io, files } = memoryFileIO();
  const writer = writerFor(io);
  const initial = await writer.ensureSchema(schema);
  const prior = await writer.append([], checkpoint(8));
  const metadata = structuredClone(initial.metadata);
  metadata.configuration['tableflow.kafka.offsets'] = '[{"topic":"orders","partition":0,"nextOffset":"1"}]';
  addCommit(files, 2, [{ metaData: metadata }]);
  const evolved = await writer.ensureSchema(schemaWithNote);
  // Earlier releases updated the offset property on schema changes and
  // copied the previous transaction rows into the Parquet checkpoint.
  addCommit(files, 3, [
    { commitInfo: { engineInfo: 'tableflow', operation: 'UPDATE SCHEMA' } },
    { metaData: evolved.metadata },
  ]);
  addCheckpoint(files, 3, [
    { metaData: evolved.metadata },
    { protocol: evolved.protocol },
    ...prior.transactions.map((txn) => ({ txn })),
  ]);
  const fresh = await writerFor(io).load();
  assert.equal(fresh.sourceOffsets.get('orders\u00000').nextOffset, 1n);
  assert.equal(fresh.sourceTxnOffsets.get('orders\u00000').nextOffset, 8n);
});

test('an idle partition keeps its restored offset through schema evolution and checkpoint compaction', async () => {
  const { io, files } = memoryFileIO();
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  const positions = (n) => new Map([...checkpoint(n), ...checkpoint(n, 'orders', 1)]);
  await writer.append([], positions(1));
  await writer.append([], positions(2));
  addCommit(files, 3, [restoreAction(1)]);
  await writer.ensureSchema(schemaWithNote);
  for (let n = 2; n <= 7; n++) await writer.append([], checkpoint(n));
  assert.ok(files.has(`${location}/_delta_log/00000000000000000010.checkpoint.parquet`));
  for (let n = 0; n <= 10; n++) files.delete(logPath(n));
  const fresh = await writerFor(io).load();
  assert.equal(fresh.sourceOffsets.get('orders\u00000').nextOffset, 7n);
  assert.equal(fresh.sourceOffsets.get('orders\u00001').nextOffset, 1n);
});

test('a chain of Delta restores reads each historical target at most once per load', async () => {
  let reads = 0;
  const { io, files } = memoryFileIO({
    onRead(path) {
      if (path === logPath(0)) reads++;
    },
  });
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  await writer.append([], checkpoint(1));
  await writer.append([], checkpoint(2));
  for (let version = 3; version <= 15; version++) {
    addCommit(files, version, [restoreAction(version - 2)]);
  }
  reads = 0;
  const fresh = await writerFor(io).load();
  assert.equal(fresh.sourceOffsets.get('orders\u00000').nextOffset, 1n);
  assert.ok(reads <= 14, 'one current load and at most thirteen historical targets, got ' + reads);
});

test('detects a concurrent rollback of the Delta source checkpoint', async () => {
  let injected = false;
  const storage = memoryFileIO({
    onWrite: async (path, _data, files) => {
      if (path !== logPath(2) || injected) return;
      injected = true;
      const committed = new TextDecoder()
        .decode(files.get(logPath(0)))
        .trim()
        .split(/\r?\n/u)
        .map((line) => JSON.parse(line));
      const metadata = committed.find((action) => action.metaData).metaData;
      metadata.configuration['tableflow.kafka.offsets'] =
        '[{"topic":"orders","partition":0,"nextOffset":"1"}]';
      files.set(path, bytes(`${JSON.stringify({ metaData: metadata })}\n`));
      throw new Error('concurrent rollback');
    },
  });
  const writer = writerFor(storage.io);
  await writer.ensureSchema(schema);
  await writer.append([{ cflt_key: 'k', partition: 0, value: 'v' }], checkpoint(2));
  await assert.rejects(writer.append([], checkpoint(3)), {
    code: 'MATERIALIZATION_FAILED',
    message: /source checkpoint moved backwards/u,
  });
});

test('rejects malformed Delta log encoding and source markers', async (t) => {
  const invalidUtf8 = memoryFileIO();
  invalidUtf8.files.set(logPath(0), Uint8Array.of(0xff));
  await assert.rejects(writerFor(invalidUtf8.io).load(), {
    code: 'KAFKA_RECORD_INVALID',
    message: /not valid UTF-8/u,
  });

  const emptyCommit = memoryFileIO();
  addCommit(emptyCommit.files, 0, []);
  await assert.rejects(writerFor(emptyCommit.io).load(), {
    code: 'KAFKA_RECORD_INVALID',
    message: /commit has no actions/u,
  });

  const malformedSchemaJson = memoryFileIO();
  addCommit(malformedSchemaJson.files, 0, [
    { protocol: { minReaderVersion: 1, minWriterVersion: 2 } },
    {
      metaData: {
        id: 'id',
        format: { provider: 'parquet', options: {} },
        schemaString: '{',
        partitionColumns: [],
        configuration: {},
      },
    },
  ]);
  await assert.rejects(writerFor(malformedSchemaJson.io).load());

  const markerCases = [
    ['_tableflow_source.json', bytes('{'), 'MATERIALIZATION_FAILED'],
    ['_tableflow_source.json', bytes('{"version":2,"topic":"orders"}'), 'SCHEMA_UNSUPPORTED'],
    ['_tableflow_source.json', bytes('{"version":1,"topic":"elsewhere"}'), 'MATERIALIZATION_FAILED'],
    [
      '_tableflow_source_cluster.json',
      bytes('{"version":2,"topic":"orders","clusterId":"c"}'),
      'SCHEMA_UNSUPPORTED',
    ],
    [
      '_tableflow_source_cluster.json',
      bytes('{"version":1,"topic":"elsewhere","clusterId":"c"}'),
      'MATERIALIZATION_FAILED',
    ],
    [
      '_tableflow_source_cluster.json',
      bytes('{"version":1,"topic":"orders","clusterId":"other"}'),
      'MATERIALIZATION_FAILED',
    ],
  ];
  for (const [index, [filename, value, code]] of markerCases.entries()) {
    await t.test(`rejects source marker ${index + 1}`, async () => {
      const storage = memoryFileIO();
      storage.files.set(`${location}/${filename}`, value);
      const writer = writerFor(storage.io);
      if (filename.endsWith('cluster.json')) writer.setSourceClusterId('cluster');
      await assert.rejects(writer.load(), { code });
    });
  }
});

test('recovers source marker write races and checks marker consistency', async () => {
  const sourceMarkerPath = `${location}/_tableflow_source.json`;
  const clusterMarkerPath = `${location}/_tableflow_source_cluster.json`;
  let sourceRace = false;
  let clusterRace = false;
  const raced = memoryFileIO({
    onWrite: async (path, value, files) => {
      if (path === sourceMarkerPath && !sourceRace) {
        sourceRace = true;
        files.set(path, value);
        throw new Error('source marker write acknowledgment was lost');
      }
      if (path === clusterMarkerPath && !clusterRace) {
        clusterRace = true;
        files.set(path, value);
        throw new Error('cluster marker write acknowledgment was lost');
      }
    },
  });
  const writer = writerFor(raced.io, { sourceClusterId: 'cluster-a' });
  await writer.ensureSchema(schema);
  await writer.append([{ cflt_key: 'k', partition: 0, value: 'v' }], checkpoint(1));
  assert.equal(sourceRace, true);
  assert.equal(clusterRace, true);
  assert.equal((await writerFor(raced.io).load()).sourceOffsets.get('orders\u00000').nextOffset, 1n);

  const occupied = memoryFileIO({
    onWrite: async (path, value, files) => {
      if ((path === sourceMarkerPath || path === clusterMarkerPath) && !files.has(path)) {
        files.set(path, value);
      }
    },
  });
  const occupiedWriter = writerFor(occupied.io, { sourceClusterId: 'cluster-a' });
  await occupiedWriter.ensureSchema(schema);
  await occupiedWriter.append([{ cflt_key: 'k', partition: 0, value: 'v' }], checkpoint(1));
  assert.equal((await writerFor(occupied.io).load()).sourceOffsets.get('orders\u00000').nextOffset, 1n);

  const mismatched = memoryFileIO();
  const clusteredWriter = writerFor(mismatched.io, { sourceClusterId: 'cluster-a' });
  await clusteredWriter.ensureSchema(schema);
  await clusteredWriter.append([{ cflt_key: 'k', partition: 0, value: 'v' }], checkpoint(1));
  const actions = new TextDecoder()
    .decode(mismatched.files.get(logPath(0)))
    .trim()
    .split(/\r?\n/u)
    .map((line) => JSON.parse(line));
  actions.find((action) => action.metaData).metaData.configuration['tableflow.kafka.cluster.id'] =
    'cluster-b';
  mismatched.files.set(logPath(0), bytes(`${actions.map((action) => JSON.stringify(action)).join('\n')}\n`));
  await assert.rejects(writerFor(mismatched.io).load(), {
    code: 'MATERIALIZATION_FAILED',
    message: /source marker cluster 'cluster-a'.*metadata cluster 'cluster-b'/u,
  });
});

test('reports unreadable Delta source markers', async () => {
  for (const [filename, message] of [
    ['_tableflow_source.json', /Could not read the Delta source marker/u],
    ['_tableflow_source_cluster.json', /Could not read the Delta source cluster marker/u],
  ]) {
    const storage = memoryFileIO();
    const path = `${location}/${filename}`;
    const io = {
      ...storage.io,
      async read(readPath, signal) {
        if (readPath === path) {
          const failure = new Error('permission denied');
          failure.code = 'EACCES';
          throw failure;
        }
        return storage.io.read(readPath, signal);
      },
    };
    await assert.rejects(writerFor(io).load(), {
      code: 'MATERIALIZATION_FAILED',
      message,
    });
  }
});

test('validates Delta writer identity and cluster settings', () => {
  const fileIO = memoryFileIO().io;
  for (const options of [
    { location: ' ', appId: 'tests:orders' },
    { location, appId: ' ' },
    { location, appId: 'tests:orders', sourceTopic: ' ' },
  ]) {
    assert.throws(() => new DeltaTableWriter({ ...options, fileIO }), { code: 'INVALID_CONFIG' });
  }
  assert.throws(
    () =>
      new DeltaTableWriter({
        location,
        appId: 'tests:orders',
        fileIO: { read: fileIO.read, write: fileIO.write },
      }),
    { code: 'INVALID_CONFIG', message: /listFiles/u },
  );

  const writer = writerFor(fileIO, { sourceClusterId: 'cluster-a' });
  assert.throws(() => writer.setSourceClusterId(' '), { code: 'INVALID_CONFIG' });
});

test('rejects checkpoint reuse across Kafka topics and clusters', async () => {
  const topicStorage = memoryFileIO();
  const topicWriter = writerFor(topicStorage.io);
  await topicWriter.ensureSchema(schema);
  await topicWriter.append([{ cflt_key: 'k', partition: 0, value: 'v' }], checkpoint(1));
  const actions = new TextDecoder()
    .decode(topicStorage.files.get(logPath(1)))
    .trim()
    .split(/\r?\n/u)
    .map((line) => JSON.parse(line));
  actions.find((action) => action.txn?.appId === 'tableflow-source:orders:0').txn.appId =
    'tableflow-source:customers:0';
  topicStorage.files.set(
    logPath(1),
    bytes(`${actions.map((action) => JSON.stringify(action)).join('\n')}\n`),
  );
  await assert.rejects(writerFor(topicStorage.io).load(), {
    code: 'MATERIALIZATION_FAILED',
    message: /checkpoint belongs to Kafka topic 'customers'/u,
  });

  const clusterStorage = memoryFileIO();
  const clusterWriter = writerFor(clusterStorage.io, { sourceClusterId: 'cluster-a' });
  await clusterWriter.ensureSchema(schema);
  await clusterWriter.append([{ cflt_key: 'k', partition: 0, value: 'v' }], checkpoint(1));
  const markerReader = writerFor(clusterStorage.io);
  await markerReader.load();
  assert.throws(() => markerReader.setSourceClusterId('cluster-b'), {
    code: 'MATERIALIZATION_FAILED',
    message: /marked for Kafka cluster 'cluster-a'/u,
  });
  await assert.rejects(writerFor(clusterStorage.io, { sourceClusterId: 'cluster-b' }).load(), {
    code: 'MATERIALIZATION_FAILED',
    message: /marked for Kafka cluster 'cluster-a'.*not configured cluster 'cluster-b'/u,
  });

  clusterStorage.files.delete(`${location}/_tableflow_source_cluster.json`);
  await assert.rejects(writerFor(clusterStorage.io, { sourceClusterId: 'cluster-b' }).load(), {
    code: 'MATERIALIZATION_FAILED',
    message: /Delta table is marked for Kafka cluster 'cluster-a'/u,
  });
});

test('wraps malformed checkpoint Parquet data with the checkpoint version', async () => {
  const storage = memoryFileIO();
  storage.files.set(`${location}/_delta_log/00000000000000000003.checkpoint.parquet`, bytes('not Parquet'));
  storage.files.set(`${location}/_delta_log/_last_checkpoint`, bytes('{"version":3}'));
  await assert.rejects(writerFor(storage.io).load(), {
    code: 'MATERIALIZATION_FAILED',
    message: /Could not load Delta checkpoint at version 3/u,
  });
});

test('loads V1 Delta checkpoint actions and rejects unsupported checkpoint rows', async (t) => {
  const base = memoryFileIO();
  await writerFor(base.io).ensureSchema(schema);
  const initialActions = new TextDecoder()
    .decode(base.files.get(logPath(0)))
    .trim()
    .split(/\r?\n/u)
    .map((line) => JSON.parse(line));
  const metadata = initialActions.find((action) => action.metaData).metaData;
  const configuration = new Map(
    Object.entries({
      ...metadata.configuration,
      'tableflow.kafka.offsets': '[{"topic":"orders","partition":2,"nextOffset":"9"}]',
    }),
  );
  addCheckpoint(base.files, 0, [
    {
      metaData: {
        ...metadata,
        name: 'orders',
        description: 'Order events',
        format: { provider: 'parquet', options: new Map() },
        configuration,
      },
    },
    { protocol: { minReaderVersion: 1, minWriterVersion: 2, readerFeatures: null, writerFeatures: null } },
    { txn: { appId: 'tableflow-source:orders:2', version: 9 } },
    {
      add: {
        path: 'checkpoint-file.parquet',
        partitionValues: new Map([['p', null]]),
        size: 0,
        modificationTime: -1,
        dataChange: false,
        stats: '{}',
      },
    },
    {
      add: {
        path: 'removed-file.parquet',
        partitionValues: new Map(),
        size: 0,
        modificationTime: 0,
        dataChange: false,
      },
    },
    {
      remove: {
        path: 'removed-file.parquet',
        deletionTimestamp: 1,
        dataChange: false,
        extendedFileMetadata: true,
        partitionValues: new Map(),
        size: 0,
      },
    },
  ]);
  base.files.delete(logPath(0));
  const snapshot = await writerFor(base.io).load();
  assert.equal(snapshot.version, 0n);
  assert.equal(snapshot.protocol.readerFeatures, undefined);
  assert.equal(snapshot.protocol.writerFeatures, undefined);
  assert.equal(snapshot.metadata.name, 'orders');
  assert.equal(snapshot.metadata.description, 'Order events');
  assert.equal(snapshot.sourceOffsets.get('orders\u00002').nextOffset, 9n);
  assert.equal(snapshot.sourceTxnOffsets.get('orders\u00002').nextOffset, 9n);
  assert.deepEqual(snapshot.activeFiles, [
    {
      path: 'checkpoint-file.parquet',
      partitionValues: { p: null },
      size: 0,
      modificationTime: -1,
      dataChange: false,
      stats: '{}',
    },
  ]);

  const invalidRows = [
    [{ checkpointMetadata: { version: 0 } }, 'SCHEMA_UNSUPPORTED'],
    [{ sidecar: { path: 'sidecar.parquet' } }, 'SCHEMA_UNSUPPORTED'],
    [{}, 'KAFKA_RECORD_INVALID'],
    [
      { protocol: { minReaderVersion: 1, minWriterVersion: 2 }, txn: { appId: 'source', version: 1 } },
      'KAFKA_RECORD_INVALID',
    ],
    [
      { metaData: { format: { provider: 'parquet', options: null }, configuration: new Map() } },
      'KAFKA_RECORD_INVALID',
    ],
    [{ txn: { appId: 'source' } }, 'KAFKA_RECORD_INVALID'],
    [
      {
        add: {
          path: 'part.parquet',
          partitionValues: new Map(),
          size: -1,
          modificationTime: 0,
          dataChange: true,
        },
      },
      'KAFKA_RECORD_INVALID',
    ],
    [
      { add: { path: '', partitionValues: new Map(), size: 1, modificationTime: 0, dataChange: true } },
      'KAFKA_RECORD_INVALID',
    ],
    [
      {
        add: {
          path: '../outside.parquet',
          partitionValues: new Map(),
          size: 1,
          modificationTime: 0,
          dataChange: true,
        },
      },
      'KAFKA_RECORD_INVALID',
    ],
  ];
  for (const [index, [row, code]] of invalidRows.entries()) {
    await t.test(`rejects checkpoint row ${index + 1}`, async () => {
      const storage = memoryFileIO();
      addCheckpoint(storage.files, 0, [row]);
      await assert.rejects(writerFor(storage.io).load(), { code });
    });
  }
});

test('loads multipart checkpoints and rejects unreadable checkpoint metadata', async (t) => {
  const valid = memoryFileIO();
  await writerFor(valid.io).ensureSchema(schema);
  const initialActions = new TextDecoder()
    .decode(valid.files.get(logPath(0)))
    .trim()
    .split(/\r?\n/u)
    .map((line) => JSON.parse(line));
  const metadata = initialActions.find((action) => action.metaData).metaData;
  addMultipartCheckpoint(valid.files, 0, [
    [
      {
        metaData: {
          ...metadata,
          format: { provider: 'parquet', options: new Map() },
          configuration: new Map(Object.entries(metadata.configuration)),
        },
      },
    ],
    [{ protocol: { minReaderVersion: 1, minWriterVersion: 2 } }],
  ]);
  const snapshot = await writerFor(valid.io).load();
  assert.equal(snapshot.version, 0n);
  assert.equal(snapshot.schema.fields.length, schema.fields.length);

  const invalidCases = [
    { lastCheckpoint: '{' },
    { lastCheckpoint: '{"version":"bad"}' },
    { incomplete: true, code: 'SCHEMA_UNSUPPORTED' },
  ];
  for (const [index, item] of invalidCases.entries()) {
    await t.test(`rejects checkpoint metadata ${index + 1}`, async () => {
      const storage = memoryFileIO();
      if (item.incomplete) {
        const part = `${location}/_delta_log/00000000000000000000.checkpoint.0000000001.0000000002.parquet`;
        storage.files.set(
          part,
          encodeParquet(checkpointSchema, [{ protocol: { minReaderVersion: 1, minWriterVersion: 2 } }]),
        );
        storage.files.set(`${location}/_delta_log/_last_checkpoint`, bytes('{"version":0}'));
      } else {
        storage.files.set(`${location}/_delta_log/_last_checkpoint`, bytes(item.lastCheckpoint));
      }
      if (item.incomplete) {
        await assert.rejects(writerFor(storage.io).load(), { code: 'SCHEMA_UNSUPPORTED' });
      } else {
        await assert.rejects(
          writerFor(storage.io).load(),
          (error) => error.code === 'MATERIALIZATION_FAILED' && error.cause?.code === 'KAFKA_RECORD_INVALID',
        );
      }
    });
  }

  const v2 = memoryFileIO();
  await writerFor(v2.io).ensureSchema(schema);
  v2.files.set(
    `${location}/_delta_log/00000000000000000001.checkpoint.12345678-1234-1234-1234-123456789abc.parquet`,
    bytes('v2'),
  );
  await assert.rejects(writerFor(v2.io).load(), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /Delta V2 checkpoint at version 1 is newer/u,
  });
});

test('orders complete single and multipart checkpoints at the same version', async () => {
  const storage = memoryFileIO();
  await writerFor(storage.io).ensureSchema(schema);
  const initialActions = new TextDecoder()
    .decode(storage.files.get(logPath(0)))
    .trim()
    .split(/\r?\n/u)
    .map((line) => JSON.parse(line));
  const metadata = initialActions.find((action) => action.metaData).metaData;
  const metadataRow = {
    metaData: {
      ...metadata,
      format: { provider: 'parquet', options: new Map() },
      configuration: new Map(Object.entries(metadata.configuration)),
    },
  };
  const protocolRow = { protocol: { minReaderVersion: 1, minWriterVersion: 2 } };
  addCheckpoint(storage.files, 0, [metadataRow, protocolRow]);
  addMultipartCheckpoint(storage.files, 0, [[metadataRow], [protocolRow]]);

  const snapshot = await writerFor(storage.io).load();
  assert.equal(snapshot.version, 0n);
  assert.deepEqual(snapshot.schema, schema);
});

test('recovers from unreadable checkpoints only when commit history covers them', async () => {
  const storage = memoryFileIO();
  const writer = writerFor(storage.io);
  await writer.ensureSchema(schema);
  await writer.append([], checkpoint(1));
  const checkpointPath = (version) =>
    `${location}/_delta_log/${String(version).padStart(20, '0')}.checkpoint.parquet`;
  const lastCheckpoint = `${location}/_delta_log/_last_checkpoint`;

  storage.files.set(checkpointPath(1), bytes('corrupt checkpoint'));
  storage.files.set(lastCheckpoint, bytes('{"version":1}'));
  const recovered = await writerFor(storage.io).load();
  assert.equal(recovered.version, 1n);
  assert.equal(recovered.sourceOffsets.get('orders\u00000').nextOffset, 1n);

  storage.files.set(checkpointPath(2), bytes('corrupt newer checkpoint'));
  await assert.rejects(writerFor(storage.io).load(), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /checkpoint at version 2 could not be read/u,
  });

  storage.files.delete(checkpointPath(2));
  storage.files.set(lastCheckpoint, bytes('{"version":2}'));
  await assert.rejects(writerFor(storage.io).load(), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /before its checkpoint version 2/u,
  });
});

test('rejects a log that moves behind the cached version', async () => {
  const storage = memoryFileIO();
  const writer = writerFor(storage.io);
  await writer.ensureSchema(schema);
  await writer.append([], checkpoint(1));
  assert.equal((await writer.load()).version, 1n);
  storage.files.delete(logPath(1));
  await assert.rejects(writer.load(), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /behind the cached version 1/u,
  });
});

test('rejects an incremental log that loses offsets while retaining data', async () => {
  const storage = memoryFileIO();
  const writer = writerFor(storage.io);
  await writer.ensureSchema(schema);
  await writer.append([], checkpoint(5));
  const metadata = JSON.parse(
    new TextDecoder()
      .decode(storage.files.get(logPath(0)))
      .trim()
      .split(/\r?\n/u)
      .find((line) => JSON.parse(line).metaData),
  );
  metadata.metaData.configuration['tableflow.kafka.offsets'] =
    '[{"topic":"orders","partition":0,"nextOffset":"2"}]';
  addCommit(storage.files, 2, [metadata]);
  metadata.metaData.configuration['tableflow.kafka.offsets'] = '[]';
  addCommit(storage.files, 3, [
    metadata,
    {
      add: { path: 'data/part.parquet', partitionValues: {}, size: 1, modificationTime: 1, dataChange: true },
    },
  ]);
  await assert.rejects(writer.load(), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /no Kafka offsets for a nonempty table/u,
  });
});

test('rejects an ahead checkpoint hint and discovers history when the hint is malformed', async () => {
  for (const hint of ['{"version":5}', '{']) {
    const storage = memoryFileIO();
    const writer = writerFor(storage.io);
    await writer.ensureSchema(schema);
    await writer.append([], checkpoint(1));
    storage.files.set(`${location}/_delta_log/_last_checkpoint`, bytes(hint));
    if (hint === '{') {
      assert.equal((await writer.load()).sourceOffsets.get('orders\u00000').nextOffset, 1n);
    } else {
      await assert.rejects(writer.load(), { code: 'SCHEMA_UNSUPPORTED' });
    }
  }
});

test('requires an explicit option before loading existing data without source offsets', async () => {
  const storage = memoryFileIO();
  await writerFor(storage.io).ensureSchema(schema);
  const actions = new TextDecoder()
    .decode(storage.files.get(logPath(0)))
    .trim()
    .split(/\r?\n/u)
    .map((line) => JSON.parse(line));
  delete actions.find((action) => action.metaData).metaData.configuration['tableflow.iceberg.schema'];
  actions.push({
    add: {
      path: 'existing.parquet',
      partitionValues: {},
      size: 1,
      modificationTime: 0,
      dataChange: true,
    },
  });
  storage.files.set(logPath(0), bytes(`${actions.map((action) => JSON.stringify(action)).join('\n')}\n`));
  storage.files.delete(`${location}/_tableflow_source.json`);

  await assert.rejects(writerFor(storage.io).load(), {
    code: 'MATERIALIZATION_FAILED',
    message: /data but no Kafka offset checkpoint/u,
  });
  const allowed = await writerFor(storage.io, { allowUncheckpointedExistingTable: true }).load();
  assert.equal(allowed.activeFiles.length, 1);
  await assert.rejects(writerFor(storage.io).load(), {
    code: 'MATERIALIZATION_FAILED',
    message: /data but no active source checkpoint/u,
  });
});

function validAdd(overrides = {}) {
  return {
    path: 'part-file.parquet',
    partitionValues: {},
    size: 1,
    modificationTime: 0,
    dataChange: true,
    ...overrides,
  };
}

function validRemove(overrides = {}) {
  return { path: 'part-file.parquet', dataChange: true, ...overrides };
}

test('Delta UPSERT waits for sibling uploads and cleans up the whole failed group', async () => {
  let running = 0;
  let peak = 0;
  let calls = 0;
  const { io, files } = memoryFileIO({
    async onWrite(path) {
      if (!path.endsWith('.parquet')) return;
      running++;
      peak = Math.max(peak, running);
      try {
        if (++calls === 2) throw new Error('upload failed');
        await new Promise((resolve) => setImmediate(resolve));
      } finally {
        running--;
      }
    },
  });
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  const before = [...files.keys()];
  const rows = Array.from({ length: 100 }, (_, i) => ({
    cflt_key: String(i),
    partition: 0,
    value: String(i),
  }));
  const merge = () => writer.upsert(rows, [], ['cflt_key', 'partition'], checkpoint(100));
  await assert.rejects(merge(), /upload failed/);
  assert.equal(running, 0);
  assert.ok(peak > 1 && peak <= 4);
  assert.deepEqual([...files.keys()], before);
  const snapshot = await merge();
  assert.ok(peak <= 4);
  assert.equal(snapshot.version, 1n);
  assert.deepEqual(
    (await activeRows(io, snapshot)).sort((a, b) => Number(a.value) - Number(b.value)),
    rows,
  );
});

test('a loaded checkpoint must still cover a replay after a later Delta restore', async () => {
  const { io, files } = memoryFileIO();
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  await writer.append([], checkpoint(1));
  const before = await writer.append([], checkpoint(4));
  addCommit(files, 3, [restoreAction(1)]);
  const row = { cflt_key: 'two', partition: 0, value: 'replay' };
  await assert.rejects(writer.append([row], checkpoint(2), undefined, before), {
    code: 'MATERIALIZATION_FAILED',
    message: /reload/u,
  });
  const actual = await writerFor(io).load();
  assert.equal(actual.version, 3n);
  assert.deepEqual(actual.sourceOffsets, checkpoint(1));
  const replay = await writer.append([row], checkpoint(2), undefined, actual);
  assert.deepEqual(await activeRows(io, replay), [row]);
  addCommit(files, 5, [{ commitInfo: { operation: 'OPTIMIZE' } }]);
  const covered = await writer.append([row], checkpoint(2), undefined, replay);
  assert.equal(covered.version, 5n);
  assert.deepEqual(await activeRows(io, covered), [row]);
});

test('an idle poll reads the next commit alongside retained history', async () => {
  const pending = new Set();
  let overlap = false;
  let checking = false;
  const { io } = memoryFileIO({
    async onRead(path) {
      if (!checking || !path.endsWith('.json')) return;
      pending.add(path);
      if (pending.has(logPath(1)) && pending.has(logPath(2))) overlap = true;
      await new Promise((resolve) => setImmediate(resolve));
      pending.delete(path);
    },
  });
  const writer = writerFor(io);
  await writer.ensureSchema(schema);
  await writer.append([], checkpoint(1));
  checking = true;
  assert.equal((await writer.load()).version, 1n);
  assert.equal(overlap, true);
});
