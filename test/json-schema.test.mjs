import assert from 'node:assert/strict';
import test from 'node:test';
import {
  jsonSchemaFieldDefinitions,
  jsonSchemaForEvolution,
  normalizeJsonRecord,
  normalizeJsonValue,
} from '../dist/json-schema.js';

test('maps JSON Schema records, ordered fields, logical types, Connect types, and maps', () => {
  const fields = jsonSchemaFieldDefinitions({
    type: 'object',
    required: ['id', 'name'],
    properties: {
      z: { type: 'string', description: 'last' },
      a: { type: ['null', 'integer'] },
      id: { type: 'integer', 'connect.index': 1, 'connect.type': 'int32' },
      name: { type: 'string', 'connect.index': 0 },
      time: { title: 'org.apache.kafka.connect.data.Time', type: 'integer' },
      date: { format: 'date', type: 'string' },
      instant: { format: 'date-time', type: 'string' },
      decimal: { title: 'org.apache.kafka.connect.data.Decimal', 'connect.parameters': { precision: '8', scale: '2' } },
      enumeration: { enum: ['one', 'two'] },
      items: { type: 'array', items: { type: 'boolean', nullable: true } },
      attributes: { type: 'object', additionalProperties: { type: 'integer' } },
      nested: { type: 'object', properties: { ok: { type: 'boolean' } } },
      int64: { 'connect.type': 'int64' },
      float32: { 'connect.type': 'float32' },
      float64: { 'connect.type': 'float64' },
      bytes: { 'connect.type': 'bytes' },
      timestamp: { 'flink.type': 'timestamp' },
    },
  });
  assert.deepEqual(fields.slice(0, 4).map((field) => field.name), ['name', 'id', 'a', 'attributes']);
  assert.equal(fields.find((field) => field.name === 'name').required, true);
  assert.equal(fields.find((field) => field.name === 'a').required, false);
  assert.equal(fields.find((field) => field.name === 'z').doc, 'last');
  assert.equal(fields.find((field) => field.name === 'time').type, 'time');
  assert.equal(fields.find((field) => field.name === 'date').type, 'date');
  assert.equal(fields.find((field) => field.name === 'instant').type, 'timestamptz');
  assert.equal(fields.find((field) => field.name === 'timestamp').type, 'timestamp');
  assert.equal(fields.find((field) => field.name === 'decimal').type, 'decimal(8,2)');
  assert.equal(fields.find((field) => field.name === 'enumeration').type, 'string');
  assert.deepEqual(fields.find((field) => field.name === 'items').type, {
    type: 'list', element: 'boolean', elementRequired: false,
  });
  assert.deepEqual(fields.find((field) => field.name === 'attributes').type, {
    type: 'map', key: 'string', value: 'long', valueRequired: true,
  });
  assert.deepEqual(fields.find((field) => field.name === 'nested').type, {
    type: 'struct', fields: [{ name: 'ok', type: 'boolean', required: false }],
  });
  assert.equal(fields.find((field) => field.name === 'int64').type, 'long');
  assert.equal(fields.find((field) => field.name === 'float32').type, 'float');
  assert.equal(fields.find((field) => field.name === 'float64').type, 'double');
  assert.equal(fields.find((field) => field.name === 'bytes').type, 'binary');
});

test('rejects unsupported JSON Schema forms and invalid definitions', () => {
  const invalid = [
    [null, /JSON object schema/u],
    [{ type: 'object' }, /JSON Schema properties/u],
    [{ type: 'object', properties: { ref: { $ref: '#/definitions/X' } } }, /references are not supported/u],
    [{ type: 'object', properties: { branch: { oneOf: [{ type: 'string' }] } } }, /multi-branch/u],
    [{ type: 'object', properties: { union: { type: ['integer', 'string'] } } }, /unions must have one/u],
    [{ type: 'object', properties: { decimal: { title: 'x.Decimal', 'connect.parameters': { precision: 40, scale: 1 } } } }, /precision and scale/u],
    [{ type: 'object', properties: { map: { type: 'object', additionalProperties: true } } }, /need properties or a typed/u],
    [{ type: 'object', properties: { nope: { type: 'null' } } }, /not supported/u],
  ];
  for (const [schema, message] of invalid) {
    assert.throws(() => jsonSchemaFieldDefinitions(schema), { code: 'SCHEMA_UNSUPPORTED', message });
  }
});

test('normalizes Connect decimals, bytes, timestamps, nested records, arrays, and maps', () => {
  const decimal = { title: 'connect.Decimal', 'connect.parameters': { scale: 2 } };
  assert.equal(normalizeJsonValue(12.3, decimal), '12.3');
  assert.equal(normalizeJsonValue('12.30', decimal), '12.30');
  assert.equal(normalizeJsonValue(Buffer.from([0x04, 0xd2]).toString('base64'), decimal), '12.34');
  assert.equal(normalizeJsonValue(Uint8Array.of(0xfb, 0x2e), decimal), '-12.34');
  assert.equal(normalizeJsonValue('AQ==', { 'connect.type': 'bytes' })[0], 1);
  assert.equal(normalizeJsonValue('2024-01-01T00:00:00Z', { type: 'string', format: 'date-time' }), 1_704_067_200_000_000n);
  assert.equal(normalizeJsonValue(12, { title: 'connect.Time' }), 12_000n);
  assert.equal(normalizeJsonValue(12n, { 'flink.type': 'timestamp', 'flink.precision': 6 }), 12n);
  assert.equal(normalizeJsonValue(null, 'string'), null);
  assert.deepEqual(normalizeJsonValue({ id: 1 }, {
    type: 'object', properties: { id: 'integer', missing: { type: ['null', 'string'] } },
  }), { id: 1, missing: null });
  assert.deepEqual(normalizeJsonValue({ a: 1 }, {
    type: 'object', additionalProperties: { type: 'integer' },
  }), { a: 1 });
  assert.deepEqual(normalizeJsonValue([1, 2], { type: 'array', items: 'integer' }), [1, 2]);
  assert.throws(() => normalizeJsonValue({}, decimal), { code: 'KAFKA_RECORD_INVALID' });
  assert.throws(() => normalizeJsonValue('not-date', { format: 'date-time' }), { code: 'KAFKA_RECORD_INVALID' });
  assert.throws(() => normalizeJsonRecord('no', { type: 'object' }), { code: 'KAFKA_RECORD_INVALID' });
});

test('converts JSON Schema to the value Avro shape used for evolution', () => {
  const schema = jsonSchemaForEvolution({
    type: 'object',
    required: ['id'],
    properties: {
      id: { type: 'integer' },
      name: { type: ['null', 'string'] },
      tags: { type: 'array', items: { type: 'string' } },
      values: { type: 'object', additionalProperties: { type: 'number' } },
      nested: { type: 'object', properties: { active: { type: 'boolean' } } },
    },
  });
  assert.equal(schema.type, 'record');
  assert.deepEqual(schema.fields.find((field) => field.name === 'id'), { name: 'id', type: 'integer' });
  assert.deepEqual(schema.fields.find((field) => field.name === 'name'), {
    name: 'name', type: ['null', 'string'], default: null,
  });
  assert.equal(schema.fields.find((field) => field.name === 'tags').type[1].type, 'array');
  assert.equal(schema.fields.find((field) => field.name === 'values').type[1].type, 'map');
  assert.throws(() => jsonSchemaForEvolution({ type: 'string' }), { code: 'SCHEMA_UNSUPPORTED' });
});
