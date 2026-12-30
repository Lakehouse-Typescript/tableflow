import assert from 'node:assert/strict';
import test from 'node:test';
import { defineSchema } from 'iceberg-typescript';
import {
  deltaSchemaFromIceberg,
  deltaSchemaMetadata,
  icebergSchemaFromDelta,
  unionIcebergSchemasByName,
} from '../dist/delta/delta-schema.js';

function schema(fields) {
  return defineSchema(fields);
}

test('maps Iceberg primitives, complex types, nullable flags, and field IDs to Delta', () => {
  const input = schema([
    { name: 'bool', type: 'boolean', required: true },
    { name: 'int', type: 'int', required: true },
    { name: 'long', type: 'long', required: true },
    { name: 'float', type: 'float', required: true },
    { name: 'double', type: 'double', required: true },
    { name: 'date', type: 'date', required: true },
    { name: 'time', type: 'time', required: true },
    { name: 'timestamp', type: 'timestamp', required: true },
    { name: 'timestamptz', type: 'timestamptz', required: true },
    { name: 'uuid', type: 'uuid', required: true },
    { name: 'fixed', type: 'fixed[8]', required: true },
    { name: 'decimal', type: 'decimal(8,2)', required: true },
    { name: 'timestamp_ns', type: 'timestamp_ns', required: true },
    { name: 'timestamptz_ns', type: 'timestamptz_ns', required: true },
    { name: 'binary', type: 'binary', required: true },
    { name: 'string', type: 'string', required: true },
    { name: 'unknown', type: 'unknown', required: false },
    { name: 'array', type: { type: 'list', element: 'string', elementRequired: false }, required: false },
    { name: 'map', type: { type: 'map', key: 'string', value: 'long', valueRequired: true }, required: true },
    {
      name: 'struct',
      type: { type: 'struct', fields: [{ name: 'nested', type: 'int', required: false }] },
      required: true,
    },
  ]);
  const delta = deltaSchemaFromIceberg(input);
  assert.equal(delta.type, 'struct');
  assert.equal(delta.fields.find((field) => field.name === 'bool').type, 'boolean');
  assert.equal(delta.fields.find((field) => field.name === 'int').type, 'integer');
  assert.equal(delta.fields.find((field) => field.name === 'time').type, 'long');
  assert.equal(delta.fields.find((field) => field.name === 'timestamptz').type, 'timestamp');
  assert.equal(delta.fields.find((field) => field.name === 'uuid').type, 'string');
  assert.equal(delta.fields.find((field) => field.name === 'fixed').type, 'binary');
  assert.equal(delta.fields.find((field) => field.name === 'decimal').type, 'decimal(8,2)');
  assert.equal(delta.fields.find((field) => field.name === 'timestamp_ns').type, 'long');
  assert.equal(delta.fields.find((field) => field.name === 'timestamptz_ns').type, 'long');
  assert.equal(delta.fields.find((field) => field.name === 'binary').type, 'binary');
  assert.equal(delta.fields.find((field) => field.name === 'string').type, 'string');
  assert.equal(delta.fields.find((field) => field.name === 'unknown').type, 'string');
  assert.deepEqual(delta.fields.find((field) => field.name === 'array').type, {
    type: 'array',
    elementType: 'string',
    containsNull: true,
  });
  assert.deepEqual(delta.fields.find((field) => field.name === 'map').type, {
    type: 'map',
    keyType: 'string',
    valueType: 'long',
    valueContainsNull: false,
  });
  assert.equal(delta.fields.find((field) => field.name === 'struct').type.type, 'struct');
  assert.deepEqual(delta.fields[0].metadata, { 'tableflow.iceberg.field.id': input.fields[0].id });
  assert.equal(delta.fields.find((field) => field.name === 'array').nullable, true);
  assert.throws(
    () =>
      deltaSchemaFromIceberg({
        fields: [{ name: 'void', type: 'void', required: true, id: 1 }],
      }),
    {
      code: 'SCHEMA_UNSUPPORTED',
    },
  );
});

test('maps Delta schema JSON back to Iceberg and honors stored Iceberg IDs', () => {
  const deltaText = JSON.stringify({
    type: 'struct',
    fields: [
      { name: 'id', type: 'integer', nullable: false },
      { name: 'enabled', type: 'boolean', nullable: false },
      { name: 'count', type: 'long', nullable: true },
      { name: 'ratio', type: 'float', nullable: true },
      { name: 'measure', type: 'double', nullable: false },
      { name: 'day', type: 'date', nullable: true },
      { name: 'instant', type: 'timestamp', nullable: false },
      { name: 'label', type: 'string', nullable: true },
      { name: 'payload', type: 'binary', nullable: false },
      { name: 'amount', type: 'decimal(8,2)', nullable: true },
      { name: 'items', type: { type: 'array', elementType: 'string', containsNull: true }, nullable: false },
      {
        name: 'props',
        type: { type: 'map', keyType: 'string', valueType: 'long', valueContainsNull: false },
        nullable: true,
      },
      {
        name: 'nested',
        type: { type: 'struct', fields: [{ name: 'flag', type: 'boolean', nullable: true }] },
        nullable: false,
      },
    ],
  });
  const parsed = icebergSchemaFromDelta(deltaText);
  assert.equal(parsed.fields.find((field) => field.name === 'id').type, 'int');
  assert.equal(parsed.fields.find((field) => field.name === 'enabled').type, 'boolean');
  assert.equal(parsed.fields.find((field) => field.name === 'count').type, 'long');
  assert.equal(parsed.fields.find((field) => field.name === 'ratio').type, 'float');
  assert.equal(parsed.fields.find((field) => field.name === 'measure').type, 'double');
  assert.equal(parsed.fields.find((field) => field.name === 'day').type, 'date');
  assert.equal(parsed.fields.find((field) => field.name === 'instant').type, 'timestamptz');
  assert.equal(parsed.fields.find((field) => field.name === 'label').type, 'string');
  assert.equal(parsed.fields.find((field) => field.name === 'payload').type, 'binary');
  assert.equal(parsed.fields.find((field) => field.name === 'amount').type, 'decimal(8,2)');
  assert.equal(parsed.fields.find((field) => field.name === 'items').type.type, 'list');
  assert.equal(parsed.fields.find((field) => field.name === 'props').type.type, 'map');
  assert.equal(parsed.fields.find((field) => field.name === 'nested').type.type, 'struct');
  assert.equal(parsed.fields.find((field) => field.name === 'nested').type.fields[0].required, false);

  const stored = schema([{ name: 'id', type: 'long', required: false }]);
  const storedDeltaText = JSON.stringify(deltaSchemaFromIceberg(stored));
  const restored = icebergSchemaFromDelta(storedDeltaText, JSON.stringify(stored));
  assert.equal(restored.fields[0].id, stored.fields[0].id);
  assert.equal(restored.fields[0].type, 'long');
});

test('rejects malformed Delta schemas and falls back from invalid stored schemas', () => {
  for (const text of [
    '{',
    '[]',
    JSON.stringify({ type: 'array', fields: [] }),
    JSON.stringify({ type: 'struct', fields: [null] }),
  ]) {
    assert.throws(() => icebergSchemaFromDelta(text), {
      code: text === '{' ? 'KAFKA_RECORD_INVALID' : 'SCHEMA_UNSUPPORTED',
    });
  }
  assert.throws(
    () =>
      icebergSchemaFromDelta(
        JSON.stringify({ type: 'struct', fields: [{ name: 'x', type: 'interval', nullable: false }] }),
      ),
    {
      code: 'SCHEMA_UNSUPPORTED',
      message: /not supported/u,
    },
  );
  assert.throws(
    () =>
      icebergSchemaFromDelta(
        JSON.stringify({
          type: 'struct',
          fields: [{ name: 'x', type: { type: 'struct', fields: [null] }, nullable: false }],
        }),
      ),
    {
      code: 'SCHEMA_UNSUPPORTED',
      message: /invalid field/u,
    },
  );
  assert.throws(
    () =>
      icebergSchemaFromDelta(
        JSON.stringify({ type: 'struct', fields: [{ name: 'x', type: { type: 'set' }, nullable: false }] }),
      ),
    {
      code: 'SCHEMA_UNSUPPORTED',
      message: /complex type/u,
    },
  );
  assert.throws(
    () =>
      icebergSchemaFromDelta(
        JSON.stringify({ type: 'struct', fields: [{ name: 'x', type: null, nullable: false }] }),
      ),
    {
      code: 'SCHEMA_UNSUPPORTED',
      message: /string or object/u,
    },
  );
  const fallback = icebergSchemaFromDelta(
    JSON.stringify({ type: 'struct', fields: [{ name: 'x', type: 'integer', nullable: false }] }),
    '{',
  );
  assert.equal(fallback.fields[0].type, 'int');
  assert.deepEqual(deltaSchemaMetadata(fallback), { 'tableflow.iceberg.schema': JSON.stringify(fallback) });
});

test('validates Delta nullability, decimal ranges, and stored schema consistency', () => {
  const invalidArrayNullability = JSON.stringify({
    type: 'struct',
    fields: [
      {
        name: 'items',
        type: { type: 'array', elementType: 'integer', containsNull: 'false' },
        nullable: false,
      },
    ],
  });
  assert.throws(() => icebergSchemaFromDelta(invalidArrayNullability), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /containsNull.*boolean/u,
  });

  for (const type of ['decimal(39,0)', 'decimal(3,4)']) {
    const invalidDecimal = JSON.stringify({
      type: 'struct',
      fields: [{ name: 'amount', type, nullable: true }],
    });
    assert.throws(() => icebergSchemaFromDelta(invalidDecimal), {
      code: 'SCHEMA_UNSUPPORTED',
      message: /precision and scale range/u,
    });
  }

  const stored = schema([{ name: 'id', type: 'long', required: false }]);
  const changed = JSON.stringify({
    type: 'struct',
    fields: [{ name: 'id', type: 'integer', nullable: true }],
  });
  assert.throws(() => icebergSchemaFromDelta(changed, JSON.stringify(stored)), {
    code: 'SCHEMA_EVOLUTION_REQUIRED',
    message: /no longer matches/u,
  });
});

test('checks stored schemas against nested Delta field shapes', () => {
  const stored = schema([
    { name: 'amount', type: 'decimal(8,2)', required: false },
    {
      name: 'details',
      type: {
        type: 'struct',
        fields: [
          {
            name: 'tags',
            type: { type: 'list', element: 'string', elementRequired: false },
            required: false,
          },
          {
            name: 'counts',
            type: { type: 'map', key: 'string', value: 'long', valueRequired: true },
            required: false,
          },
        ],
      },
      required: false,
    },
  ]);
  const delta = deltaSchemaFromIceberg(stored);
  const restore = (value) => icebergSchemaFromDelta(JSON.stringify(value), JSON.stringify(stored));
  assert.deepEqual(restore(delta), stored);
  const reordered = structuredClone(delta);
  reordered.fields.reverse();
  reordered.fields.find((field) => field.name === 'details').type.fields.reverse();
  assert.deepEqual(restore(reordered), stored);

  const invalidField = structuredClone(delta);
  invalidField.fields[0] = null;
  assert.throws(() => restore(invalidField), { code: 'SCHEMA_UNSUPPORTED', message: /invalid field/u });
  const invalidType = structuredClone(delta);
  invalidType.fields[0].type = { type: 'set' };
  assert.throws(() => restore(invalidType), { code: 'SCHEMA_UNSUPPORTED', message: /complex type/u });
  const changed = structuredClone(delta);
  changed.fields.find((field) => field.name === 'details').type.fields[0].nullable = false;
  assert.throws(() => restore(changed), { code: 'SCHEMA_EVOLUTION_REQUIRED' });
});

test('unions compatible schemas by name, preserves IDs, and assigns nested new IDs', () => {
  const oldSchema = schema([
    { name: 'id', type: 'long', required: true },
    {
      name: 'profile',
      type: { type: 'struct', fields: [{ name: 'name', type: 'string', required: true }] },
      required: true,
    },
    { name: 'tags', type: { type: 'list', element: 'string', elementRequired: true }, required: true },
    {
      name: 'props',
      type: { type: 'map', key: 'string', value: 'int', valueRequired: true },
      required: true,
    },
  ]);
  const incoming = schema([
    { name: 'id', type: 'long', required: false },
    {
      name: 'profile',
      type: { type: 'struct', fields: [{ name: 'name', type: 'string', required: false }] },
      required: true,
    },
    { name: 'tags', type: { type: 'list', element: 'string', elementRequired: false }, required: true },
    {
      name: 'props',
      type: { type: 'map', key: 'string', value: 'int', valueRequired: false },
      required: true,
    },
    {
      name: 'new_struct',
      type: { type: 'struct', fields: [{ name: 'x', type: 'long', required: true }] },
      required: false,
    },
    {
      name: 'new_list',
      type: {
        type: 'list',
        element: { type: 'struct', fields: [{ name: 'y', type: 'int', required: true }] },
        elementRequired: true,
      },
      required: false,
    },
    {
      name: 'new_map',
      type: {
        type: 'map',
        key: 'string',
        value: { type: 'struct', fields: [{ name: 'z', type: 'boolean', required: true }] },
        valueRequired: true,
      },
      required: false,
    },
  ]);
  const merged = unionIcebergSchemasByName(oldSchema, incoming);
  assert.deepEqual(
    merged.fields.slice(0, 4).map((field) => field.id),
    oldSchema.fields.map((field) => field.id),
  );
  assert.equal(merged.fields[0].required, false);
  assert.equal(merged.fields[1].type.fields[0].required, false);
  assert.equal(merged.fields[2].type['element-required'], false);
  assert.equal(merged.fields[3].type['value-required'], false);
  const nestedIds = [
    merged.fields[4].id,
    merged.fields[4].type.fields[0].id,
    merged.fields[5].id,
    merged.fields[5].type['element-id'],
    merged.fields[5].type.element.fields[0].id,
    merged.fields[6].id,
    merged.fields[6].type['key-id'],
    merged.fields[6].type['value-id'],
    merged.fields[6].type.value.fields[0].id,
  ];
  assert.equal(new Set(nestedIds).size, nestedIds.length);
  assert.ok(Math.min(...nestedIds) > Math.max(...oldSchema.fields.map((field) => field.id)));
});

test('rejects dropped, required-new, and reshaped Delta fields', () => {
  const current = schema([{ name: 'id', type: 'long', required: true }]);
  assert.throws(() => unionIcebergSchemasByName(current, schema([])), {
    code: 'SCHEMA_EVOLUTION_REQUIRED',
    message: /drops/u,
  });
  assert.throws(
    () =>
      unionIcebergSchemasByName(
        current,
        schema([
          { name: 'id', type: 'long', required: true },
          { name: 'required', type: 'string', required: true },
        ]),
      ),
    { code: 'SCHEMA_EVOLUTION_REQUIRED', message: /must be nullable/u },
  );
  assert.throws(
    () => unionIcebergSchemasByName(current, schema([{ name: 'id', type: 'string', required: true }])),
    {
      code: 'SCHEMA_EVOLUTION_REQUIRED',
      message: /type.*changed/u,
    },
  );
  assert.throws(
    () =>
      unionIcebergSchemasByName(
        schema([
          {
            name: 'nested',
            type: { type: 'struct', fields: [{ name: 'id', type: 'long', required: true }] },
            required: true,
          },
        ]),
        schema([
          {
            name: 'nested',
            type: {
              type: 'struct',
              fields: [
                { name: 'id', type: 'long', required: true },
                { name: 'new', type: 'int', required: false },
              ],
            },
            required: true,
          },
        ]),
      ),
    { code: 'SCHEMA_EVOLUTION_REQUIRED', message: /type.*changed/u },
  );
});
