import assert from 'node:assert/strict';
import test from 'node:test';
import {
  avroFields,
  avroFieldsForRecord,
  icebergSchemaForAvroRecords,
  icebergSchemaFromFields,
  normalizeAvroRecord,
} from '../dist/schema/avro-schema.js';

const metadata = ['_topic', '_partition', '_offset', '_timestamp', '_key'];

test('resolves Avro names across namespaces and rejects recursive references', () => {
  const schema = {
    type: 'record',
    name: 'Order',
    namespace: 'shop',
    fields: [
      {
        name: 'address',
        type: {
          type: 'record',
          name: 'Address',
          namespace: 'common',
          fields: [{ name: 'city', type: 'string' }],
        },
      },
      {
        name: 'qualified',
        type: { type: 'record', name: 'geo.Coordinate', fields: [{ name: 'lat', type: 'double' }] },
      },
      { name: 'billing', type: 'common.Address' },
      { name: 'addresses', type: { type: 'array', items: ['null', 'common.Address'] } },
      { name: 'byLabel', type: { type: 'map', values: 'common.Address' } },
    ],
  };
  const fields = avroFieldsForRecord(schema);
  assert.deepEqual(
    fields.map((field) => field.name),
    ['address', 'qualified', 'billing', 'addresses', 'byLabel'],
  );
  assert.deepEqual(fields[2].type, fields[0].type);
  assert.equal(fields[1].type.type, 'struct');
  assert.deepEqual(fields[3].type, {
    type: 'list',
    element: fields[0].type,
    elementRequired: false,
  });
  assert.deepEqual(fields[4].type, {
    type: 'map',
    key: 'string',
    value: fields[0].type,
    valueRequired: true,
  });
  assert.equal(
    avroFieldsForRecord({ type: 'record', namespace: 'root', fields: [{ name: 'id', type: 'int' }] })[0].type,
    'int',
  );

  const recursive = { type: 'record', name: 'Node', namespace: 'tree', fields: [] };
  recursive.fields.push({ name: 'next', type: ['null', 'Node'] });
  assert.throws(() => avroFieldsForRecord(recursive), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /Recursive Avro type/u,
  });
});

test('validates fixed and decimal logical types against Iceberg limits', () => {
  const fields = avroFields([
    {
      name: 'small',
      type: { type: 'fixed', name: 'Small', size: 1, logicalType: 'decimal', precision: 2, scale: 1 },
    },
    {
      name: 'large',
      type: { type: 'fixed', name: 'Large', size: 200, logicalType: 'decimal', precision: 38, scale: 2 },
    },
    { name: 'fixed', type: { type: 'fixed', name: 'Bytes', size: 16, logicalType: 'uuid' } },
    {
      name: 'fallback',
      type: { type: 'fixed', name: 'TooPrecise', size: 1, logicalType: 'decimal', precision: 3, scale: 0 },
    },
    { name: 'defaultScale', type: { type: 'bytes', logicalType: 'decimal', precision: 10 } },
    { name: 'invalidDateHint', type: { type: 'long', logicalType: 'date' } },
    { name: 'invalidUuidHint', type: { type: 'fixed', name: 'WrongUuid', size: 15, logicalType: 'uuid' } },
  ]);
  assert.equal(fields[0].type, 'decimal(2,1)');
  assert.equal(fields[1].type, 'decimal(38,2)');
  assert.equal(fields[2].type, 'string');
  assert.equal(fields[3].type, 'binary');
  assert.equal(fields[4].type, 'decimal(10,0)');
  assert.equal(fields[5].type, 'long');
  assert.equal(fields[6].type, 'binary');

  for (const schema of [
    { type: 'fixed', name: 'NoSize' },
    { type: 'fixed', name: 'Zero', size: 0 },
    { type: 'fixed', name: 'Float', size: 1.5 },
    { type: 'fixed', name: 'TooLarge', size: 0x8000_0000 },
  ]) {
    assert.throws(() => avroFields([{ name: 'bad', type: schema }]), { code: 'SCHEMA_UNSUPPORTED' });
  }
  for (const schema of [
    { type: 'bytes', logicalType: 'decimal', precision: 0 },
    { type: 'bytes', logicalType: 'decimal', precision: 10, scale: -1 },
    { type: 'bytes', logicalType: 'decimal', precision: 10, scale: 11 },
  ]) {
    assert.equal(avroFields([{ name: 'bad', type: schema }])[0].type, 'binary');
  }
  assert.throws(
    () =>
      avroFields([
        {
          name: 'bad',
          type: { type: 'bytes', logicalType: 'decimal', precision: 39, scale: 0 },
        },
      ]),
    { code: 'SCHEMA_UNSUPPORTED', message: /precision cannot be represented/u },
  );
  assert.equal(avroFields([{ name: 'nullObject', type: { type: 'null' } }])[0].type, 'unknown');
  assert.equal(avroFields([{ name: 'nestedType', type: { type: ['null', 'string'] } }])[0].type, 'string');
});

test('rejects unsupported Avro logical units, unions, field arrays, and record roots', () => {
  for (const logicalType of ['time-nanos', 'timestamp-nanos', 'local-timestamp-nanos']) {
    assert.throws(() => avroFields([{ name: 'time', type: { type: 'long', logicalType } }]), {
      code: 'SCHEMA_UNSUPPORTED',
      message: /without losing precision/u,
    });
  }
  assert.throws(() => avroFieldsForRecord({ type: 'record', fields: 'not an array' }), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /fields must be an array/u,
  });
  assert.throws(() => avroFieldsForRecord({ type: 'record', fields: [{ type: 'string' }] }), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /require a name/u,
  });
  assert.throws(() => avroFields([{ name: 'value', type: { type: 'array' } }]), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /Avro type/u,
  });
  assert.throws(
    () =>
      icebergSchemaForAvroRecords(
        undefined,
        {
          type: 'record',
          fields: [{ name: 'recursive', type: 'Missing' }],
        },
        metadata,
      ),
    { code: 'SCHEMA_UNSUPPORTED', message: /has no definition/u },
  );
  assert.throws(
    () =>
      avroFieldsForRecord({
        type: 'record',
        name: 'Node',
        namespace: 'tree',
        fields: [{ name: 'child', type: { type: 'record', name: 'Node', fields: [] } }],
      }),
    { code: 'SCHEMA_UNSUPPORTED', message: /Recursive Avro type/u },
  );
});

test('merges compatible named field types while enforcing schema name reservations', () => {
  const nestedA = {
    type: 'struct',
    fields: [
      { name: 'z', type: 'string', required: false },
      { name: 'a', type: 'long', required: true },
    ],
  };
  const nestedB = {
    type: 'struct',
    fields: [
      { name: 'a', type: 'long', required: true },
      { name: 'z', type: 'string', required: false, doc: 'additional documentation' },
    ],
  };
  const listA = { type: 'list', element: nestedA, elementRequired: false };
  const listB = { type: 'list', element: nestedB, elementRequired: false };
  const mapA = { type: 'map', key: 'string', value: nestedA, valueRequired: false };
  const mapB = { type: 'map', key: 'string', value: nestedB, valueRequired: false };
  const schema = icebergSchemaFromFields(
    [
      { name: 'profile', type: nestedA, required: true },
      { name: 'items', type: listA, required: true },
      { name: 'labels', type: mapA, required: true },
    ],
    [
      { name: 'profile', type: nestedB, required: false },
      { name: 'items', type: listB, required: true },
      { name: 'labels', type: mapB, required: true },
    ],
    metadata,
  );
  assert.equal(schema.fields.find((field) => field.name === 'profile').required, false);
  assert.deepEqual(
    schema.fields.find((field) => field.name === 'profile').type.fields.map((field) => field.name),
    ['a', 'z'],
  );

  assert.throws(
    () =>
      icebergSchemaFromFields(
        [{ name: 'profile', type: nestedA, required: true }],
        [
          {
            name: 'profile',
            type: {
              type: 'struct',
              fields: nestedA.fields.map((field) =>
                field.name === 'z' ? { ...field, type: 'long' } : field,
              ),
            },
            required: true,
          },
        ],
        metadata,
      ),
    { code: 'SCHEMA_UNSUPPORTED', message: /incompatible types/u },
  );
  assert.throws(
    () =>
      icebergSchemaFromFields(
        [{ name: 'labels', type: mapA, required: true }],
        [{ name: 'labels', type: { ...mapB, key: 'long' }, required: true }],
        metadata,
      ),
    { code: 'SCHEMA_UNSUPPORTED', message: /incompatible types/u },
  );
  assert.throws(
    () => icebergSchemaFromFields([], [{ name: 'cflt_key', type: 'long', required: false }], metadata, true),
    { code: 'SCHEMA_UNSUPPORTED', message: /reserved column/u },
  );
  assert.throws(
    () => icebergSchemaFromFields([], [{ name: '_topic', type: 'string', required: true }], metadata),
    {
      code: 'SCHEMA_UNSUPPORTED',
      message: /metadata column/u,
    },
  );
});

test('normalizes named records, exact decimals, UUIDs, temporal units, and Maps', () => {
  const schema = {
    type: 'record',
    name: 'Order',
    namespace: 'shop',
    fields: [
      {
        name: 'address',
        type: { type: 'record', name: 'Address', fields: [{ name: 'city', type: 'string' }] },
      },
      { name: 'billing', type: 'Address' },
      { name: 'addresses', type: { type: 'array', items: 'Address' } },
      { name: 'labels', type: { type: 'map', values: 'Address' } },
      { name: 'amount', type: { type: 'bytes', logicalType: 'decimal', precision: 8, scale: 2 } },
      { name: 'zero', type: { type: 'bytes', logicalType: 'decimal', precision: 8, scale: 2 } },
      { name: 'time', type: { type: 'int', logicalType: 'time-millis' } },
      { name: 'instant', type: { type: 'long', logicalType: 'timestamp-millis' } },
      { name: 'local', type: { type: 'long', logicalType: 'local-timestamp-micros' } },
      { name: 'uuid', type: { type: 'string', logicalType: 'uuid' } },
      { name: 'bytesUuid', type: { type: 'fixed', name: 'UuidBytes', size: 16, logicalType: 'uuid' } },
      { name: 'maybe', type: ['null', 'string'] },
    ],
  };
  const result = normalizeAvroRecord(
    {
      address: { city: 'City02' },
      billing: { city: 'City12' },
      addresses: [{ city: 'City13' }],
      labels: new Map([['home', { city: 'City11' }]]),
      amount: Uint8Array.of(0x04, 0xd2),
      zero: new Uint8Array(),
      time: 15,
      instant: 2_000,
      local: 22n,
      uuid: '550E8400-E29B-41D4-A716-446655440000',
      bytesUuid: Uint8Array.from({ length: 16 }, (_, index) => index),
      maybe: 'present',
    },
    schema,
  );
  assert.deepEqual(result.address, { city: 'City02' });
  assert.deepEqual(result.billing, { city: 'City12' });
  assert.deepEqual(result.addresses, [{ city: 'City13' }]);
  assert.deepEqual(result.labels, { home: { city: 'City11' } });
  assert.equal(result.amount, '12.34');
  assert.equal(result.zero, '0');
  assert.equal(result.time, 15_000n);
  assert.equal(result.instant, 2_000_000n);
  assert.equal(result.local, 22n);
  assert.equal(result.uuid, '550e8400-e29b-41d4-a716-446655440000');
  assert.equal(result.bytesUuid, '00010203-0405-0607-0809-0a0b0c0d0e0f');
  assert.equal(result.maybe, 'present');

  assert.throws(
    () =>
      normalizeAvroRecord(
        { uuid: 'invalid' },
        {
          type: 'record',
          fields: [{ name: 'uuid', type: { type: 'string', logicalType: 'uuid' } }],
        },
      ),
    { code: 'KAFKA_RECORD_INVALID', message: /UUID/u },
  );
  assert.throws(
    () =>
      normalizeAvroRecord(
        { uuid: Uint8Array.of(1) },
        {
          type: 'record',
          fields: [{ name: 'uuid', type: { type: 'fixed', name: 'Uuid', size: 16, logicalType: 'uuid' } }],
        },
      ),
    { code: 'KAFKA_RECORD_INVALID', message: /UUID/u },
  );
  assert.throws(() => normalizeAvroRecord('not a record', { type: 'string' }), {
    code: 'KAFKA_RECORD_INVALID',
    message: /must be an object/u,
  });
});

test('a projected Avro key resolves named types from the whole image and follows schema changes', () => {
  const image = (logicalType) => ({
    type: 'record',
    name: 'Order',
    namespace: 'shop',
    fields: [
      {
        name: 'other',
        type: {
          type: 'record',
          name: 'Stamp',
          fields: [{ name: 'at', type: { type: 'long', logicalType } }],
        },
      },
      { name: 'key', type: ['null', 'Stamp'] },
      { name: 'unrelated', type: { type: 'string', logicalType: 'uuid' } },
    ],
  });
  const millis = image('timestamp-millis');
  const micros = image('timestamp-micros');
  const before = { other: { at: 8n }, key: { at: 4n }, unrelated: 'ignored' };
  for (const [schema, at] of [
    [millis, 4000n],
    [micros, 4n],
    [millis, 4000n],
  ]) {
    assert.deepEqual(normalizeAvroRecord(before, schema, ['key']), { key: { at } });
    assert.deepEqual(normalizeAvroRecord({ key: null }, schema, ['key']), { key: null });
    assert.throws(() => normalizeAvroRecord(before, schema), { code: 'KAFKA_RECORD_INVALID' });
  }
});
