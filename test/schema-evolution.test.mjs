import assert from 'node:assert/strict';
import test from 'node:test';
import { SchemaEvolutionTracker } from '../dist/schema/schema-evolution.js';

const record = (fields) => ({ type: 'record', fields });
const field = (name, type, extra = {}) => ({ name, type, ...extra });
const optional = (name, type) => field(name, ['null', type], { default: null });

test('tracks schema versions, ignores older versions, and canonicalizes object keys', () => {
  const tracker = new SchemaEvolutionTracker();
  tracker.observe('value', 'orders-value', 2, record([field('id', 'long', { custom: 1 })]));
  tracker.observe('value', 'orders-value', 1, record([field('id', 'string')]));
  tracker.observe('value', 'orders-value', 2, {
    fields: [{ custom: 1, type: 'long', name: 'id' }],
    type: 'record',
  });
  tracker.observe('value', 'orders-value', 3, record([field('id', 'long'), optional('note', 'string')]));
  assert.throws(
    () => tracker.observe('value', 'orders-value', 3, record([field('id', 'long'), field('note', 'string')])),
    { code: 'SCHEMA_REGISTRY_INVALID', message: /different schemas/u },
  );
});

test('requires key schemas to remain stable and new top-level value fields to be nullable', () => {
  const keyTracker = new SchemaEvolutionTracker();
  keyTracker.observe('key', 'orders-key', 1, record([field('id', 'long')]));
  assert.throws(
    () =>
      keyTracker.observe('key', 'orders-key', 2, record([field('id', 'long'), optional('extra', 'string')])),
    { code: 'SCHEMA_EVOLUTION_REQUIRED', message: /Key schema/u },
  );

  const tracker = new SchemaEvolutionTracker();
  tracker.observe('value', 'orders-value', 1, record([field('id', 'long')]));
  assert.throws(
    () =>
      tracker.observe('value', 'orders-value', 2, record([field('id', 'long'), field('required', 'string')])),
    { code: 'SCHEMA_EVOLUTION_REQUIRED', message: /must be nullable/u },
  );
  assert.throws(
    () =>
      tracker.observe(
        'value',
        'orders-value',
        2,
        record([field('id', 'long'), field('missingDefault', ['null', 'string'])]),
      ),
    { code: 'SCHEMA_EVOLUTION_REQUIRED', message: /null default/u },
  );
  tracker.observe('value', 'orders-value', 2, record([field('id', 'long'), optional('extra', 'string')]));
});

test('rejects dropped fields and Protobuf field number changes', () => {
  const dropped = new SchemaEvolutionTracker();
  dropped.observe('value', 's', 1, record([field('id', 'long'), optional('name', 'string')]));
  assert.throws(() => dropped.observe('value', 's', 2, record([field('id', 'long')])), {
    code: 'SCHEMA_EVOLUTION_REQUIRED',
    message: /drops column 'name'/u,
  });

  const ids = new SchemaEvolutionTracker();
  ids.observe('value', 'p', 1, record([field('id', 'long', { protobufId: 1 })]));
  assert.throws(() => ids.observe('value', 'p', 2, record([field('id', 'long', { protobufId: 2 })])), {
    code: 'SCHEMA_EVOLUTION_REQUIRED',
    message: /Protobuf field number/u,
  });

  const invalid = new SchemaEvolutionTracker();
  invalid.observe('value', 'p', 1, { type: 'array', items: 'string' });
  assert.throws(() => invalid.observe('value', 'p', 2, { type: 'record', fields: [] }), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /Previous value schema must be an Avro record/u,
  });
});

test('rejects malformed fields, changed nullability, and incompatible primitive types', () => {
  const unnamed = new SchemaEvolutionTracker();
  unnamed.observe('value', 'unnamed', 1, record([{}]));
  assert.throws(() => unnamed.observe('value', 'unnamed', 2, record([])), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /unnamed field/u,
  });

  const nullability = new SchemaEvolutionTracker();
  nullability.observe('value', 'nullable', 1, record([optional('value', 'string')]));
  assert.throws(() => nullability.observe('value', 'nullable', 2, record([field('value', 'string')])), {
    code: 'SCHEMA_EVOLUTION_REQUIRED',
    message: /Nullability/u,
  });

  const primitive = new SchemaEvolutionTracker();
  primitive.observe('value', 'primitive', 1, record([field('value', 'long')]));
  assert.throws(() => primitive.observe('value', 'primitive', 2, record([field('value', 'string')])), {
    code: 'SCHEMA_EVOLUTION_REQUIRED',
    message: /Type at 'value' changed/u,
  });
});

test('checks nested records, arrays, maps, enums, and nullable unions', () => {
  const nested = new SchemaEvolutionTracker();
  nested.observe(
    'value',
    'nested',
    1,
    record([
      field('profile', { type: 'record', name: 'Profile', fields: [field('name', 'string')] }),
      field('items', {
        type: 'array',
        items: { type: 'record', name: 'Item', fields: [field('sku', 'string')] },
      }),
      field('mapping', {
        type: 'map',
        keys: 'string',
        values: { type: 'record', name: 'Value', fields: [field('code', 'string')] },
      }),
      field('status', { type: 'enum', name: 'Status', values: { NEW: 0 } }),
    ]),
  );
  assert.throws(
    () =>
      nested.observe(
        'value',
        'nested',
        2,
        record([
          field('profile', {
            type: 'record',
            name: 'Profile',
            fields: [field('name', 'string'), optional('age', 'long')],
          }),
          field('items', {
            type: 'array',
            items: { type: 'record', name: 'Item', fields: [field('sku', 'string')] },
          }),
          field('mapping', {
            type: 'map',
            keys: 'string',
            values: { type: 'record', name: 'Value', fields: [field('code', 'string')] },
          }),
          field('status', { type: 'enum', name: 'Status', values: { NEW: 0, DONE: 1 } }),
        ]),
      ),
    { code: 'SCHEMA_EVOLUTION_REQUIRED', message: /Nested field 'profile.age'/u },
  );

  const nestedIds = new SchemaEvolutionTracker();
  nestedIds.observe(
    'value',
    'nested-ids',
    1,
    record([
      field('profile', {
        type: 'record',
        name: 'Profile',
        fields: [field('id', 'long', { protobufId: 1 })],
      }),
    ]),
  );
  assert.throws(
    () =>
      nestedIds.observe(
        'value',
        'nested-ids',
        2,
        record([
          field('profile', {
            type: 'record',
            name: 'Profile',
            fields: [field('id', 'long', { protobufId: 2 })],
          }),
        ]),
      ),
    { code: 'SCHEMA_EVOLUTION_REQUIRED', message: /Protobuf field number/u },
  );

  const enumIdentity = new SchemaEvolutionTracker();
  enumIdentity.observe(
    'value',
    'enum',
    1,
    record([field('status', { type: 'enum', name: 'One', values: { A: 0 } })]),
  );
  assert.throws(
    () =>
      enumIdentity.observe(
        'value',
        'enum',
        2,
        record([field('status', { type: 'enum', name: 'Two', values: { A: 0 } })]),
      ),
    {
      code: 'SCHEMA_EVOLUTION_REQUIRED',
      message: /Enum schema.*identity/u,
    },
  );

  const enumValue = new SchemaEvolutionTracker();
  enumValue.observe(
    'value',
    'enum-value',
    1,
    record([field('status', { type: 'enum', name: 'E', values: { A: 0 } })]),
  );
  assert.throws(
    () =>
      enumValue.observe(
        'value',
        'enum-value',
        2,
        record([field('status', { type: 'enum', name: 'E', values: { A: 1 } })]),
      ),
    {
      code: 'SCHEMA_EVOLUTION_REQUIRED',
      message: /changed or was removed/u,
    },
  );

  const keyShape = new SchemaEvolutionTracker();
  keyShape.observe('value', 'map', 1, record([field('m', { type: 'map', keys: 'string', values: 'long' })]));
  assert.throws(
    () =>
      keyShape.observe(
        'value',
        'map',
        2,
        record([field('m', { type: 'map', keys: 'long', values: 'long' })]),
      ),
    {
      code: 'SCHEMA_EVOLUTION_REQUIRED',
      message: /Map key type/u,
    },
  );

  const enumSymbols = new SchemaEvolutionTracker();
  enumSymbols.observe(
    'value',
    'enum-symbols',
    1,
    record([field('status', { type: 'enum', name: 'Status', symbols: ['NEW'] })]),
  );
  enumSymbols.observe(
    'value',
    'enum-symbols',
    2,
    record([field('status', { type: 'enum', name: 'Status', symbols: ['NEW', 'DONE'] })]),
  );
});

test('rejects ambiguous Avro unions during nested schema validation', () => {
  const tracker = new SchemaEvolutionTracker();
  tracker.observe('value', 'union', 1, record([field('item', ['null', 'long'])]));
  assert.throws(
    () => tracker.observe('value', 'union', 2, record([field('item', ['null', 'long', 'string'])])),
    {
      code: 'SCHEMA_UNSUPPORTED',
      message: /one Avro data type/u,
    },
  );
});
