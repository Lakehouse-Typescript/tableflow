import assert from 'node:assert/strict';
import test from 'node:test';
import { confluentSchemaId, decodeConfluentAvro, hasConfluentSchemaId } from '../dist/confluent-avro.js';
import { decodeConfluentJson, parseLosslessJson } from '../dist/confluent-json.js';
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
