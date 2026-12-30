import assert from 'node:assert/strict';
import test from 'node:test';
import { normalizeSourceRecord, schemaIsRecord } from '../dist/schema/source-schemas.js';
import {
  sameSchema,
  schemaAllowsHistoricalProjection,
  schemaFieldsRetainedInLatest,
} from '../dist/schema/table-schema.js';

const field = (name, type, required = false) => ({ name, type, required });
const schema = (...fields) => ({ fields });
const struct = (...fields) => ({ type: 'struct', fields });
const list = (element, required = false) => ({ type: 'list', element, 'element-required': required });
const map = (value, required = false) => ({
  type: 'map',
  key: 'string',
  value,
  'value-required': required,
});

test('checks historical projection and retention across nested types', () => {
  const current = schema(
    field('profile', struct(field('id', 'long', true), field('note', 'string'))),
    field('items', list(struct(field('name', 'string', true)))),
    field('scores', map('int', true)),
  );
  const old = schema(
    field('scores', map('int', true)),
    field('items', list(struct(field('name', 'string', true)))),
    field('profile', struct(field('id', 'long', true))),
  );
  assert.equal(sameSchema(current, old), false);
  assert.equal(sameSchema(current, schema(...current.fields.toReversed())), true);
  assert.equal(schemaAllowsHistoricalProjection(current, old), true);
  assert.equal(schemaFieldsRetainedInLatest(old, current), true);
  assert.equal(schemaFieldsRetainedInLatest(current, old), false);

  for (const [table, record] of [
    [schema(field('a', 'long', true)), schema()],
    [schema(field('a', 'long', true)), schema(field('a', 'long'))],
    [schema(field('a', struct(field('b', 'long', true)))), schema(field('a', struct()))],
    [schema(field('a', struct())), schema(field('a', struct(field('b', 'long'))))],
    [schema(field('a', list('long', true))), schema(field('a', list('long')))],
    [schema(field('a', map('long', true))), schema(field('a', map('long')))],
    [schema(field('a', list('long'))), schema(field('a', map('long')))],
    [schema(field('a', map('long'))), schema(field('a', map('string')))],
  ]) {
    assert.equal(schemaAllowsHistoricalProjection(table, record), false);
  }
  assert.equal(
    schemaFieldsRetainedInLatest(schema(field('a', list('long'))), schema(field('a', map('long')))),
    false,
  );
  assert.equal(
    schemaFieldsRetainedInLatest(schema(field('a', map('long'))), schema(field('a', map('string')))),
    false,
  );
});

test('compares decimal types by precision and scale throughout nested schemas', () => {
  const table = schema(field('amounts', list(map('decimal(20, 0)'))));
  const source = schema(field('amounts', list(map('decimal(20,0)'))));
  assert.equal(sameSchema(table, source), true);
  assert.equal(schemaAllowsHistoricalProjection(table, source), true);
  assert.equal(schemaFieldsRetainedInLatest(table, source), true);
  assert.equal(sameSchema(table, schema(field('amounts', list(map('decimal(20,1)'))))), false);
  assert.equal(
    schemaAllowsHistoricalProjection(table, schema(field('amounts', list(map('decimal(19,0)'))))),
    false,
  );
});

test('requires a record when normalizing Protobuf values', () => {
  assert.equal(schemaIsRecord('PROTOBUF', { type: 'record' }), true);
  assert.equal(schemaIsRecord('JSON', { type: ['null', 'object'], properties: {} }), true);
  assert.deepEqual(normalizeSourceRecord({ schemaType: 'PROTOBUF', value: { id: 1 } }), { id: 1 });
  for (const value of [null, [], 'bad']) {
    assert.throws(() => normalizeSourceRecord({ schemaType: 'PROTOBUF', value }), {
      code: 'KAFKA_RECORD_INVALID',
      message: /Protobuf value must decode to a record/u,
    });
  }
});
