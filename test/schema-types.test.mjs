import assert from 'node:assert/strict';
import { test } from 'node:test';
import { mutableSchema } from '../dist/schema/schema-types.js';

test('copies immutable schemas for clients that require mutable input', () => {
  const schema = Object.freeze({
    type: 'struct',
    'schema-id': 1,
    'identifier-field-ids': Object.freeze([1]),
    fields: Object.freeze([
      Object.freeze({ id: 1, name: 'id', required: true, type: 'long' }),
      Object.freeze({
        id: 2,
        name: 'nested',
        required: false,
        type: Object.freeze({
          type: 'struct',
          fields: Object.freeze([Object.freeze({ id: 3, name: 'name', required: false, type: 'string' })]),
        }),
      }),
    ]),
  });
  const copy = mutableSchema(schema);
  assert.deepEqual(copy, schema);
  copy['identifier-field-ids'].push(2);
  copy.fields[1].type.fields[0].name = 'changed';
  assert.deepEqual(schema['identifier-field-ids'], [1]);
  assert.equal(schema.fields[1].type.fields[0].name, 'name');
});
