import assert from 'node:assert/strict';
import test from 'node:test';
import { decodeConfluentAvro } from '../dist/confluent/confluent-avro.js';

test('decodes Avro floats and doubles from plain Uint8Array views', () => {
  const schema = JSON.stringify({
    type: 'record',
    name: 'Reading',
    fields: [
      { name: 'single', type: 'float' },
      { name: 'double', type: 'double' },
    ],
  });
  const bytes = new Uint8Array(20);
  const view = new DataView(bytes.buffer);
  bytes.set([0, 0, 0, 0, 42], 2);
  view.setFloat32(7, -3.5, true);
  view.setFloat64(11, Math.PI, true);
  const framed = decodeConfluentAvro(bytes.subarray(2, 19), { schema });
  const raw = decodeConfluentAvro(bytes.subarray(7, 19), { schema }, false);
  assert.equal(framed.schemaId, 42);
  for (const { value } of [framed, raw]) {
    assert.equal(value.single, -3.5);
    assert.equal(value.double, Math.PI);
  }
});
