import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decodeConfluentAvro } from '../dist/confluent/confluent-avro.js';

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

test('decodes raw and framed Avro strings from padded Uint8Array views', () => {
  const citySchema = JSON.stringify({
    type: 'record',
    name: 'City',
    fields: [
      { name: 'id', type: 'int' },
      { name: 'label', type: 'string' },
    ],
  });
  for (const label of ['Paris', '', '東京\0😀', 'e\u0301']) {
    const text = new TextEncoder().encode(label);
    const bytes = Uint8Array.of(255, 0, 0, 0, 0, 1, 84, text.length * 2, ...text, 255);
    for (const framed of [true, false]) {
      const input = bytes.subarray(framed ? 1 : 6, -1);
      const { value } = decodeConfluentAvro(input, { schema: citySchema }, framed);
      assert.equal(value.id, 42);
      assert.equal(value.label, label);
    }
  }
});
