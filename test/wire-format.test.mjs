import assert from 'node:assert/strict';
import test from 'node:test';
import {
  confluentSchemaId,
  decodeConfluentAvro,
  hasConfluentSchemaId,
} from '../dist/confluent-avro.js';
import { decodeConfluentJson } from '../dist/confluent-json.js';

const avroText = JSON.stringify({
  type: 'record', name: 'Order', fields: [{ name: 'id', type: 'long' }],
});
const jsonText = JSON.stringify({ type: 'object', properties: { id: { type: 'integer' } } });

test('reads Confluent schema IDs from framed and unframed Avro records', () => {
  const framed = Buffer.from([0, 0, 0, 0, 42, 2]);
  assert.equal(hasConfluentSchemaId(framed), true);
  assert.equal(hasConfluentSchemaId(framed.subarray(0, 4)), false);
  assert.equal(hasConfluentSchemaId(Buffer.from([1, 0, 0, 0, 42])), false);
  assert.equal(confluentSchemaId(framed), 42);
  assert.throws(() => confluentSchemaId(Buffer.from([1])), { code: 'KAFKA_RECORD_INVALID' });

  const decoded = decodeConfluentAvro(framed, { schema: avroText, schemaType: 'AVRO' });
  assert.equal(decoded.schemaId, 42);
  assert.equal(decoded.value.id, 1n);
  const raw = decodeConfluentAvro(Buffer.from([2]), { schema: avroText }, false);
  assert.equal(raw.schemaId, undefined);
  assert.equal(raw.value.id, 1n);
});

test('rejects invalid Avro registry schemas and malformed datums', () => {
  assert.throws(() => decodeConfluentAvro(Buffer.from([0, 0, 0, 0, 1, 2]), {
    schema: avroText, schemaType: 'PROTOBUF',
  }), { code: 'SCHEMA_UNSUPPORTED' });
  assert.throws(() => decodeConfluentAvro(new Uint8Array(), { schema: '{' }, false), {
    code: 'KAFKA_RECORD_INVALID', message: /invalid Avro schema JSON/u,
  });
  assert.throws(() => decodeConfluentAvro(new Uint8Array(), { schema: '[]' }, false), {
    code: 'SCHEMA_UNSUPPORTED', message: /root schema must be a record/u,
  });
  assert.throws(() => decodeConfluentAvro(new Uint8Array(), { schema: avroText }, false), /Truncated Avro record/u);
});

test('decodes raw and Confluent-framed JSON values', () => {
  const raw = decodeConfluentJson(Buffer.from('{"id":7}'), jsonText, false);
  assert.deepEqual(raw.value, { id: 7 });
  const framed = decodeConfluentJson(Buffer.from([0, 0, 0, 0, 1, ...Buffer.from('{"id":8}')]), jsonText, true);
  assert.deepEqual(framed.value, { id: 8 });
  assert.equal(framed.schema.type, 'object');
});

test('rejects malformed JSON Schema text, roots, and record values', () => {
  assert.throws(() => decodeConfluentJson(Buffer.from('{}'), '{', false), {
    code: 'KAFKA_RECORD_INVALID', message: /invalid JSON Schema text/u,
  });
  assert.throws(() => decodeConfluentJson(Buffer.from('{}'), '[]', false), {
    code: 'SCHEMA_UNSUPPORTED', message: /root must be an object/u,
  });
  assert.throws(() => decodeConfluentJson(Buffer.from('{'), jsonText, false), {
    code: 'KAFKA_RECORD_INVALID', message: /not valid JSON/u,
  });
});
