import assert from 'node:assert/strict';
import { registerHooks } from 'node:module';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

// Expose private helpers only in this test process, keeping their implementation
// and module URLs intact so coverage includes the code being exercised.
const helpers = new Map([
  ['delta-schema.js', ['deltaSchemaShape', 'mergeTypeByName']],
  ['delta-table.js', ['replaceOffsetCheckpoint', 'sourceCheckpointMovedBackwards']],
  ['json-schema.js', ['isMultipleOf', 'valueAtInstancePath']],
  ['source-schemas.js', ['expandAvroReferences']],
  ['materializer.js', ['localDeltaFileIO']],
]);
const hooks = registerHooks({
  load(url, context, nextLoad) {
    const result = nextLoad(url, context);
    const names = helpers.get(url.split('/').at(-1));
    if (!names || !url.includes('/dist/')) return result;
    return {
      ...result,
      source: `${Buffer.from(result.source).toString()}\nexport { ${names.join(', ')} };\n`,
    };
  },
});
const deltaSchema = await import('../dist/delta/delta-schema.js');
const deltaTable = await import('../dist/delta/delta-table.js');
const jsonSchema = await import('../dist/schema/json-schema.js');
const sourceSchemas = await import('../dist/schema/source-schemas.js');
const materializer = await import('../dist/materializer.js');
hooks.deregister();

test('validates Delta schema and type shapes independently', () => {
  assert.throws(() => deltaSchema.deltaSchemaShape({ type: 'array', fields: [] }), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /must describe a struct/u,
  });
  for (const [before, after, message] of [
    ['long', 'string', /type.*changed/u],
    [{ type: 'list', element: 'long' }, { type: 'map', key: 'string', value: 'long' }, /type.*changed/u],
    [
      { type: 'struct', fields: [{ name: 'id', type: 'long' }] },
      { type: 'struct', fields: [] },
      /structure.*changed/u,
    ],
    [
      { type: 'struct', fields: [{ name: 'id', type: 'long' }] },
      { type: 'struct', fields: [{ name: 'other', type: 'long' }] },
      /field.*dropped/u,
    ],
  ]) {
    assert.throws(() => deltaSchema.mergeTypeByName(before, after, 'data'), {
      code: 'SCHEMA_EVOLUTION_REQUIRED',
      message,
    });
  }
});

test('validates checkpoint replacements and detects lost checkpoint markers', () => {
  assert.throws(() => deltaTable.replaceOffsetCheckpoint(new Map(), null), {
    code: 'KAFKA_RECORD_INVALID',
    message: /must be a string/u,
  });
  const previous = {
    sourceOffsetsReset: false,
    hasMaterializerTransaction: true,
    hasSourceOffsetFormatMarker: true,
    sourceOffsets: new Map(),
  };
  for (const current of [
    { ...previous, sourceOffsetsReset: true },
    { ...previous, hasMaterializerTransaction: false },
    { ...previous, hasSourceOffsetFormatMarker: false },
  ])
    assert.equal(deltaTable.sourceCheckpointMovedBackwards(previous, current), true);
  assert.equal(deltaTable.sourceCheckpointMovedBackwards(previous, previous), false);
});

test('handles exact decimal multiples and invalid JSON pointer paths', () => {
  assert.equal(
    jsonSchema.isMultipleOf({ coefficient: 100n, scale: 2n }, { coefficient: 1n, scale: 0n }),
    true,
  );
  assert.equal(
    jsonSchema.isMultipleOf({ coefficient: 10n, scale: 2n }, { coefficient: 1n, scale: 0n }),
    false,
  );
  assert.equal(jsonSchema.valueAtInstancePath({ items: [1] }, '/items/01'), undefined);
  assert.equal(jsonSchema.valueAtInstancePath({ items: [1] }, '/missing/value'), undefined);
});

test('expands Avro references inside object-valued type declarations', () => {
  const definition = { type: 'record', name: 'Item', fields: [{ name: 'id', type: 'long' }] };
  const expanded = sourceSchemas.expandAvroReferences({ type: { type: 'array', items: 'Item' } }, [
    { name: 'Item', schema: definition },
  ]);
  assert.deepEqual(expanded, { type: { type: 'array', items: definition } });
});

test('propagates local write errors and leaves no temporary files', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'tableflow-io-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const io = materializer.localDeltaFileIO();
  await assert.rejects(io.writeIfAbsent(join(directory, 'x'.repeat(256)), Uint8Array.of(1)), {
    code: 'ENAMETOOLONG',
  });
  assert.deepEqual(await readdir(directory), []);
});
