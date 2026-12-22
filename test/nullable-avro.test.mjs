import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decodeConfluentAvro } from '../dist/confluent-avro.js';

const schema = JSON.stringify({
  type: 'record',
  name: 'Order',
  fields: [
    { name: 'id', type: 'string' },
    { name: 'name', type: ['null', 'string'], default: null },
  ],
});

test('decodes nullable fields from Confluent Python AvroSerializer', () => {
  // Produced with confluent-kafka 2.16.2 and schema ID 42.
  for (const [frame, name] of [
    ['AAAAACoCYQA=', null],
    ['AAAAACoCYQIEb2s=', 'ok'],
  ]) {
    const bytes = Buffer.from(frame, 'base64');
    const padded = new Uint8Array(bytes.length + 2);
    padded.set(bytes, 1);
    const decoded = decodeConfluentAvro(padded.subarray(1, -1), { schema });
    assert.equal(decoded.schemaId, 42);
    assert.equal(decoded.value.id, 'a');
    assert.equal(decoded.value.name, name);
  }
});
