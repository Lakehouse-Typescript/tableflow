import assert from 'node:assert/strict';
import test from 'node:test';
import {
  confluentSchemaId,
  decodeConfluentAvro,
  hasConfluentSchemaId,
} from '../dist/confluent/confluent-avro.js';
import { decodeConfluentJson, parseLosslessJson } from '../dist/confluent/confluent-json.js';
import { LosslessJsonNumber } from '../dist/json-number.js';
import { TableflowError } from '../dist/errors.js';

const avroText = JSON.stringify({
  type: 'record',
  name: 'Order',
  fields: [{ name: 'id', type: 'long' }],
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

test('preserves exact Avro longs and map keys', () => {
  const schema = JSON.stringify({
    type: 'record',
    name: 'Order',
    fields: [
      { name: 'id', type: 'long' },
      { name: 'tags', type: { type: 'map', values: 'string' } },
    ],
  });
  const bytes = Buffer.from('feffffffffffffffff0102125f5f70726f746f5f5f0a76616c756500', 'hex');
  const { value } = decodeConfluentAvro(bytes, { schema }, false);
  assert.equal(value.id, (1n << 63n) - 1n);
  assert.equal(Object.hasOwn(value.tags, '__proto__'), true);
  assert.equal(value.tags.__proto__, 'value');
});

test('decodes UTF-8 strings and map keys from a plain Kafka byte view', () => {
  const schema = JSON.stringify({
    type: 'record',
    name: 'TextRecord',
    fields: [
      { name: 'text', type: 'string' },
      { name: 'tags', type: { type: 'map', values: 'string' } },
    ],
  });
  // Avro lengths are zigzag encoded. The key and value contain multibyte UTF-8.
  const payload = Buffer.concat([
    Buffer.from([12]),
    Buffer.from('héllo'),
    Buffer.from([2, 4]),
    Buffer.from('é'),
    Buffer.from([8]),
    Buffer.from('😀'),
    Buffer.from([0]),
  ]);
  const padded = new Uint8Array(payload.length + 7);
  padded.set([0, 0, 0, 0, 42], 1);
  padded.set(payload, 6);
  const decoded = decodeConfluentAvro(padded.subarray(1, -1), { schema });
  assert.equal(decoded.value.text, 'héllo');
  assert.deepEqual(decoded.value.tags, { é: '😀' });
});

test('decodes bytes and decimals from offset Uint8Array views', () => {
  const schema = JSON.stringify({
    type: 'record',
    name: 'CdcRecord',
    fields: [
      { name: 'payload', type: 'bytes' },
      { name: 'amount', type: { type: 'bytes', logicalType: 'decimal', precision: 8, scale: 2 } },
    ],
  });
  const bytes = Uint8Array.from([255, 0, 0, 0, 0, 42, 4, 1, 2, 4, 0x04, 0xd2, 255]);
  const framed = decodeConfluentAvro(bytes.subarray(1, -1), { schema });
  const raw = decodeConfluentAvro(bytes.subarray(6, -1), { schema }, false);
  assert.equal(framed.schemaId, 42);
  for (const { value } of [framed, raw]) {
    assert.deepEqual([...value.payload], [1, 2]);
    assert.deepEqual([...value.amount], [0x04, 0xd2]);
  }
});

test('bounds compiled Avro schema caching and rejects schemas the Avro compiler cannot load', () => {
  assert.throws(
    () =>
      decodeConfluentAvro(
        Buffer.from([2]),
        {
          schema: JSON.stringify({
            type: 'record',
            name: 'InvalidType',
            fields: [{ name: 'id', type: 'not-an-avro-type' }],
          }),
        },
        false,
      ),
    { code: 'SCHEMA_REGISTRY_INVALID', message: /invalid Avro schema/u },
  );

  for (let index = 0; index < 300; index += 1) {
    const schema = JSON.stringify({
      type: 'record',
      name: `CachedSchema${index}`,
      fields: [{ name: 'id', type: 'long' }],
    });
    assert.equal(decodeConfluentAvro(Buffer.from([2]), { schema }, false).value.id, 1n);
  }
});

test('rejects invalid Avro registry schemas and malformed datums', () => {
  assert.throws(
    () =>
      decodeConfluentAvro(Buffer.from([0, 0, 0, 0, 1, 2]), {
        schema: avroText,
        schemaType: 'PROTOBUF',
      }),
    { code: 'SCHEMA_UNSUPPORTED' },
  );
  assert.throws(() => decodeConfluentAvro(new Uint8Array(), { schema: '{' }, false), {
    code: 'SCHEMA_REGISTRY_INVALID',
    message: /invalid Avro schema JSON/u,
  });
  assert.throws(() => decodeConfluentAvro(new Uint8Array(), { schema: '[]' }, false), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /root schema must be a record/u,
  });
  assert.throws(
    () => decodeConfluentAvro(new Uint8Array(), { schema: avroText }, false),
    (error) =>
      error.code === 'KAFKA_RECORD_INVALID' &&
      /Avro datum is invalid/u.test(error.message) &&
      /Truncated Avro record/u.test(error.cause?.message ?? ''),
  );
});

test('decodes raw and Confluent-framed JSON values', () => {
  const raw = decodeConfluentJson(Buffer.from('{"id":7}'), jsonText, false);
  assert.deepEqual(raw.value, { id: 7 });
  const framed = decodeConfluentJson(
    Buffer.from([0, 0, 0, 0, 1, ...Buffer.from('{"id":8}')]),
    jsonText,
    true,
  );
  assert.deepEqual(framed.value, { id: 8 });
  assert.equal(framed.schema.type, 'object');
});

test('rejects malformed JSON Schema text, roots, and record values', () => {
  assert.throws(() => decodeConfluentJson(Buffer.from('{}'), '{', false), {
    code: 'SCHEMA_REGISTRY_INVALID',
    message: /invalid JSON Schema text/u,
  });
  assert.throws(() => decodeConfluentJson(Buffer.from('{}'), '[]', false), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /root must be an object/u,
  });
  assert.throws(() => decodeConfluentJson(Buffer.from('{'), jsonText, false), {
    code: 'KAFKA_RECORD_INVALID',
    message: /not valid JSON/u,
  });
});

test('parses escaped strings and preserves numeric precision', () => {
  const text =
    '{"quoted":"a \\"large number\\" 9007199254740993","large":9007199254740993,"fraction":1.25,"safe":12}';
  const parsed = parseLosslessJson(text);
  assert.equal(parsed.quoted, 'a "large number" 9007199254740993');
  assert.equal(parsed.large, 9007199254740993n);
  assert.ok(parsed.fraction instanceof LosslessJsonNumber);
  assert.equal(parsed.fraction.text, '1.25');
  assert.equal(parsed.safe, 12);
});

test('reports duplicate JSON fields as record or registry errors before schema validation', () => {
  const data = Buffer.from('{"id":7,"\\u0069d":9}');
  const framed = Buffer.concat([Buffer.from([0, 0, 0, 0, 1]), data]);
  for (const [value, hasFrame] of [
    [data, false],
    [framed, true],
  ]) {
    assert.throws(() => decodeConfluentJson(value, jsonText, hasFrame, { validate: assert.fail }), {
      code: 'KAFKA_RECORD_INVALID',
      message: /duplicate JSON field/iu,
    });
  }
  assert.throws(() => decodeConfluentJson(Buffer.from('{}'), '{"type":"null","type":"object"}', false), {
    code: 'SCHEMA_REGISTRY_INVALID',
  });
});

test('validates caller supplied schemas and reports invalid UTF-8 distinctly', () => {
  const schema = { type: 'object' };
  let validated;
  const decoded = decodeConfluentJson(Buffer.from('{"id":2}'), 'ignored', false, {
    schema,
    validate(value) {
      validated = value;
    },
  });
  assert.strictEqual(decoded.schema, schema);
  assert.deepEqual(validated, { id: 2 });

  assert.throws(() => decodeConfluentJson(Uint8Array.of(0xff), jsonText, false), {
    code: 'KAFKA_RECORD_INVALID',
    message: /not valid UTF-8/u,
  });
  assert.throws(
    () =>
      decodeConfluentJson(Buffer.from('{}'), jsonText, false, {
        schema,
        validate() {
          throw new TableflowError('KAFKA_RECORD_INVALID', 'record rejected');
        },
      }),
    { code: 'KAFKA_RECORD_INVALID', message: 'record rejected' },
  );
  assert.throws(
    () =>
      decodeConfluentJson(Buffer.from('{}'), jsonText, false, {
        schema,
        validate() {
          throw new Error('validator crashed');
        },
      }),
    (error) => error.code === 'KAFKA_RECORD_INVALID' && error.cause.message === 'validator crashed',
  );
});
