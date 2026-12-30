import assert from 'node:assert/strict';
import test from 'node:test';
import {
  resolveJsonSchemaReferences,
  jsonSchemaFieldDefinitions,
  jsonSchemaForEvolution,
  normalizeJsonRecord,
  normalizeJsonValue,
} from '../dist/schema/json-schema.js';
import { LosslessJsonNumber } from '../dist/json-number.js';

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
      decimal: {
        title: 'org.apache.kafka.connect.data.Decimal',
        'connect.parameters': { precision: '8', scale: '2' },
      },
      enumeration: { enum: ['one', 'two'] },
      items: { type: 'array', items: { type: 'boolean', nullable: true } },
      attributes: { type: 'object', additionalProperties: { type: 'integer' } },
      nested: { type: 'object', properties: { ok: { type: 'boolean' } } },
      int64: { 'connect.type': 'int64' },
      float32: { 'connect.type': 'float32' },
      float64: { 'connect.type': 'float64' },
      number: { type: 'number' },
      bytes: { 'connect.type': 'bytes' },
      timestamp: { 'flink.type': 'timestamp' },
    },
  });
  assert.deepEqual(
    fields.slice(0, 4).map((field) => field.name),
    ['name', 'id', 'a', 'attributes'],
  );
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
    type: 'list',
    element: 'boolean',
    elementRequired: false,
  });
  assert.deepEqual(fields.find((field) => field.name === 'attributes').type, {
    type: 'map',
    key: 'string',
    value: 'long',
    valueRequired: true,
  });
  assert.deepEqual(fields.find((field) => field.name === 'nested').type, {
    type: 'struct',
    fields: [{ name: 'ok', type: 'boolean', required: false }],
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
    [{ type: 'object', properties: { tuple: { type: 'array', prefixItems: ['string'] } } }, /tuple arrays/u],
    [
      {
        type: 'object',
        properties: { decimal: { title: 'x.Decimal', 'connect.parameters': { precision: 40, scale: 1 } } },
      },
      /precision and scale/u,
    ],
    [
      { type: 'object', properties: { map: { type: 'object', additionalProperties: true } } },
      /need properties or a typed/u,
    ],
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
  assert.equal(
    normalizeJsonValue('2024-01-01T00:00:00Z', { type: 'string', format: 'date-time' }),
    1_704_067_200_000_000n,
  );
  assert.equal(normalizeJsonValue(12, { title: 'connect.Time' }), 12_000n);
  assert.equal(normalizeJsonValue(12n, { 'flink.type': 'timestamp', 'flink.precision': 6 }), 12n);
  assert.equal(normalizeJsonValue(null, 'string'), null);
  assert.deepEqual(
    normalizeJsonValue(
      { id: 1 },
      {
        type: 'object',
        properties: { id: 'integer', missing: { type: ['null', 'string'] } },
      },
    ),
    { id: 1, missing: null },
  );
  assert.deepEqual(
    normalizeJsonValue(
      { a: 1 },
      {
        type: 'object',
        additionalProperties: { type: 'integer' },
      },
    ),
    { a: 1 },
  );
  assert.deepEqual(normalizeJsonValue([1, 2], { type: 'array', items: 'integer' }), [1, 2]);
  assert.throws(() => normalizeJsonValue({}, decimal), { code: 'KAFKA_RECORD_INVALID' });
  assert.throws(() => normalizeJsonValue('not-date', { format: 'date-time' }), {
    code: 'KAFKA_RECORD_INVALID',
  });
  assert.throws(() => normalizeJsonValue('not-a-date', { format: 'date' }), { code: 'KAFKA_RECORD_INVALID' });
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
  assert.deepEqual(
    schema.fields.find((field) => field.name === 'id'),
    { name: 'id', type: 'integer' },
  );
  assert.deepEqual(
    schema.fields.find((field) => field.name === 'name'),
    {
      name: 'name',
      type: ['null', 'string'],
      default: null,
    },
  );
  assert.equal(schema.fields.find((field) => field.name === 'tags').type[1].type, 'array');
  assert.equal(schema.fields.find((field) => field.name === 'values').type[1].type, 'map');
  assert.throws(() => jsonSchemaForEvolution({ type: 'string' }), { code: 'SCHEMA_UNSUPPORTED' });
});

test('maps Connect integer widths, date-time hints, and nullable logical types', () => {
  const fields = jsonSchemaFieldDefinitions({
    type: 'object',
    required: ['small', 'time', 'timestamp', 'maybe'],
    properties: {
      small: { type: 'integer', 'connect.type': 'int8' },
      medium: { type: 'integer', 'connect.type': 'int16' },
      dateTitle: { title: 'connect.Date' },
      time: { title: 'connect.Time' },
      flinkTime: { 'flink.type': 'time', 'flink.precision': 0 },
      timestamp: { title: 'connect.Timestamp', 'flink.precision': 6 },
      maybe: { type: 'string', nullable: true },
      stringEnum: { enum: ['x', 'y'] },
      unspecified: { enum: ['x'], nullable: true },
    },
  });
  assert.equal(fields.find((field) => field.name === 'small').type, 'int');
  assert.equal(fields.find((field) => field.name === 'medium').type, 'int');
  assert.equal(fields.find((field) => field.name === 'dateTitle').type, 'date');
  assert.equal(fields.find((field) => field.name === 'time').type, 'time');
  assert.equal(fields.find((field) => field.name === 'flinkTime').type, 'time');
  assert.equal(fields.find((field) => field.name === 'timestamp').type, 'timestamptz');
  assert.equal(fields.find((field) => field.name === 'maybe').required, false);
  assert.equal(fields.find((field) => field.name === 'stringEnum').type, 'string');
  assert.equal(fields.find((field) => field.name === 'unspecified').type, 'string');

  for (const property of [
    { title: 'connect.Time', 'flink.precision': -1 },
    { title: 'connect.Time', 'flink.precision': 4 },
    { title: 'connect.Timestamp', 'flink.precision': 7 },
    { title: 'connect.Decimal', 'connect.parameters': { precision: 0 } },
    { title: 'connect.Decimal', 'connect.parameters': { precision: 2, scale: 3 } },
  ]) {
    assert.throws(
      () =>
        jsonSchemaFieldDefinitions({
          type: 'object',
          properties: { value: property },
        }),
      { code: 'SCHEMA_UNSUPPORTED' },
    );
  }
  for (const keyword of ['allOf', 'anyOf', 'oneOf', 'if', 'then', 'else']) {
    assert.throws(
      () =>
        jsonSchemaFieldDefinitions({
          type: 'object',
          properties: {},
          [keyword]: [],
        }),
      { code: 'SCHEMA_UNSUPPORTED' },
    );
  }
});

test('normalizes exact integers and Connect integer ranges', () => {
  assert.equal(normalizeJsonValue(new LosslessJsonNumber('1.23e2'), 'integer'), 123n);
  assert.throws(() => normalizeJsonValue(new LosslessJsonNumber('1.25'), 'integer'), {
    code: 'KAFKA_RECORD_INVALID',
  });
  assert.equal(normalizeJsonValue(new LosslessJsonNumber('1e2'), { 'connect.type': 'int64' }), 100n);
  assert.equal(normalizeJsonValue(-128, { 'connect.type': 'int8' }), -128n);
  assert.equal(normalizeJsonValue(new LosslessJsonNumber('32767'), { 'connect.type': 'int16' }), 32767n);
  assert.equal(normalizeJsonValue(2_147_483_647, { 'connect.type': 'int32' }), 2_147_483_647n);

  for (const [value, schema] of [
    [128, { 'connect.type': 'int8' }],
    [-32769n, { 'connect.type': 'int16' }],
    [new LosslessJsonNumber('1.5'), { 'connect.type': 'int32' }],
    [Number.MAX_SAFE_INTEGER + 1, { 'connect.type': 'int8' }],
  ]) {
    assert.throws(() => normalizeJsonValue(value, schema), { code: 'KAFKA_RECORD_INVALID' });
  }
  assert.equal(normalizeJsonValue(null, 'string'), null);
  assert.equal(normalizeJsonValue(undefined, 'string'), null);
  assert.equal(normalizeJsonValue('x', { type: ['null', 'string', 'integer'] }), 'x');
});

test('normalizes signed Connect decimal bytes and rejects malformed values', () => {
  const decimal = { title: 'connect.Decimal', 'connect.parameters': { scale: 2 } };
  assert.equal(normalizeJsonValue(Uint8Array.of(0x7f), decimal), '1.27');
  assert.equal(normalizeJsonValue(Uint8Array.of(0xff), decimal), '-0.01');
  assert.equal(normalizeJsonValue(Uint8Array.of(0x80), decimal), '-1.28');
  assert.equal(normalizeJsonValue(new Uint8Array(), decimal), '0.00');
  assert.equal(normalizeJsonValue(new LosslessJsonNumber('1.2300'), decimal), '1.23');
  assert.throws(() => normalizeJsonValue(new LosslessJsonNumber('1e1001'), decimal), {
    code: 'KAFKA_RECORD_INVALID',
  });
  assert.throws(() => normalizeJsonValue({}, decimal), { code: 'KAFKA_RECORD_INVALID' });
  assert.throws(() => normalizeJsonValue('%%%=', decimal), { code: 'KAFKA_RECORD_INVALID' });
  assert.throws(() => normalizeJsonValue('Zh==', decimal), { code: 'KAFKA_RECORD_INVALID' });
  assert.deepEqual([...normalizeJsonValue('AQ==', { 'connect.type': 'bytes' })], [1]);
  assert.throws(() => normalizeJsonValue('invalid*', { 'connect.type': 'bytes' }), {
    code: 'KAFKA_RECORD_INVALID',
  });
});

test('validates calendar dates and normalizes timezone-aware timestamps', () => {
  assert.equal(normalizeJsonValue('0000-01-01', { type: 'string', format: 'date' }), -719528);
  assert.equal(normalizeJsonValue('2024-02-29', { format: 'date' }), 19_782);
  assert.throws(() => normalizeJsonValue('2023-02-29', { format: 'date' }), {
    code: 'KAFKA_RECORD_INVALID',
  });
  assert.throws(() => normalizeJsonValue('2024-13-01', { format: 'date' }), {
    code: 'KAFKA_RECORD_INVALID',
  });
  assert.throws(() => normalizeJsonValue(2024, { format: 'date' }), { code: 'KAFKA_RECORD_INVALID' });

  const dateTime = { type: 'string', format: 'date-time' };
  assert.equal(normalizeJsonValue('1970-01-01T01:00:00+01:00', dateTime), 0n);
  assert.equal(normalizeJsonValue('1970-01-01t00:00:00.123456000z', dateTime), 123_456n);
  for (const value of [
    'not-a-time',
    '2024-01-01T24:00:00Z',
    '2024-01-01T00:00:00+24:00',
    '2024-01-01T00:00:00.0000001Z',
  ]) {
    assert.throws(() => normalizeJsonValue(value, dateTime), { code: 'KAFKA_RECORD_INVALID' });
  }
  assert.doesNotThrow(() => normalizeJsonValue('2024-01-01T00:00:00Z', { format: 'date-time' }));
  assert.throws(() => normalizeJsonValue(1, dateTime), { code: 'KAFKA_RECORD_INVALID' });
});

test('normalizes Flink time values and guards Iceberg double precision', () => {
  assert.equal(normalizeJsonValue(12, { title: 'connect.Time' }), 12_000n);
  assert.equal(normalizeJsonValue(12n, { 'flink.type': 'timestamp', 'flink.precision': 6 }), 12n);
  assert.equal(
    normalizeJsonValue(new LosslessJsonNumber('12'), {
      'flink.type': 'time',
      'flink.precision': 3,
    }),
    12_000n,
  );
  assert.throws(() => normalizeJsonValue(new LosslessJsonNumber('1.5'), { title: 'connect.Time' }), {
    code: 'KAFKA_RECORD_INVALID',
  });
  assert.throws(() => normalizeJsonValue(Number.MAX_SAFE_INTEGER + 1, { title: 'connect.Timestamp' }), {
    code: 'KAFKA_RECORD_INVALID',
  });

  assert.equal(normalizeJsonValue(new LosslessJsonNumber('1.25'), 'number'), 1.25);
  assert.throws(() => normalizeJsonValue(new LosslessJsonNumber('1e1001'), 'number'), {
    code: 'KAFKA_RECORD_INVALID',
  });
  assert.throws(() => normalizeJsonValue(new LosslessJsonNumber('1e-1001'), 'number'), {
    code: 'KAFKA_RECORD_INVALID',
  });
  assert.throws(() => normalizeJsonValue(new LosslessJsonNumber('0.123456789012345678'), 'number'), {
    code: 'KAFKA_RECORD_INVALID',
  });
  assert.throws(() => normalizeJsonValue(10n ** 400n, 'number'), { code: 'KAFKA_RECORD_INVALID' });
  const exponentOverflow = new LosslessJsonNumber(`0.${'0'.repeat(1000)}1e1001`);
  assert.throws(() => normalizeJsonValue(exponentOverflow, 'number'), { code: 'KAFKA_RECORD_INVALID' });
  assert.equal(normalizeJsonValue(new LosslessJsonNumber('2'), { type: ['null', 'integer'] }), 2n);
});

test('normalizes mapped objects, arrays, and maps without creating inherited fields', () => {
  const schema = {
    type: 'object',
    properties: {
      id: 'integer',
      nested: { type: 'object', properties: { toString: 'string' } },
      values: { type: 'array', items: { type: 'integer' } },
      attributes: { type: 'object', additionalProperties: { type: 'integer' } },
    },
  };
  const input = JSON.parse(
    '{"id":1,"nested":{"toString":"safe"},"values":[2,3],"attributes":{"__proto__":4}}',
  );
  const output = normalizeJsonRecord(input, schema);
  assert.deepEqual(output, {
    id: 1,
    nested: { toString: 'safe' },
    values: [2, 3],
    attributes: JSON.parse('{"__proto__":4}'),
  });
  assert.equal(Object.getPrototypeOf(output.attributes), Object.prototype);
  assert.equal(Object.hasOwn(output.attributes, '__proto__'), true);
  assert.throws(
    () =>
      normalizeJsonValue(
        { unknown: true },
        {
          type: 'object',
          properties: { known: 'string' },
        },
      ),
    { code: 'KAFKA_RECORD_INVALID' },
  );
  assert.deepEqual(
    normalizeJsonValue(
      { k: new LosslessJsonNumber('3') },
      {
        type: 'object',
        additionalProperties: { type: 'integer' },
      },
    ),
    { k: 3n },
  );
  for (const value of [null, [], 3]) {
    assert.throws(() => normalizeJsonRecord(value, { type: 'object' }), { code: 'KAFKA_RECORD_INVALID' });
  }
});

test('converts nullable unions, nested records, arrays, maps, and root validation for evolution', () => {
  const evolved = jsonSchemaForEvolution({
    type: 'object',
    properties: {
      requiredNested: {
        type: 'object',
        required: ['count'],
        properties: {
          count: { type: 'integer' },
          label: { type: 'string', nullable: true },
        },
      },
      optionalMap: { type: 'object', additionalProperties: { type: 'integer' } },
      optionalList: { type: 'array', items: { type: ['null', 'string'] } },
      multiType: { type: ['integer', 'string'] },
      explicitNullable: { type: 'string', nullable: true },
    },
  });
  const fields = evolved.fields;
  assert.deepEqual(fields.find((field) => field.name === 'requiredNested').type[1].fields[0], {
    name: 'count',
    type: 'integer',
  });
  assert.deepEqual(fields.find((field) => field.name === 'optionalMap').type[1], {
    type: 'map',
    values: 'integer',
  });
  assert.deepEqual(fields.find((field) => field.name === 'optionalList').type[1].items, ['null', 'string']);
  assert.deepEqual(fields.find((field) => field.name === 'multiType').type[1], ['integer', 'string']);
  assert.deepEqual(fields.find((field) => field.name === 'explicitNullable').type, ['null', 'string']);
  assert.throws(
    () =>
      jsonSchemaForEvolution({
        type: 'object',
        properties: { value: 1 },
      }),
    { code: 'SCHEMA_UNSUPPORTED' },
  );
});

test('maps optional Connect records and indexed fields while preserving their types', () => {
  const schema = resolveJsonSchemaReferences({
    oneOf: [
      { type: 'null' },
      {
        type: 'object',
        required: ['name', 'id'],
        properties: {
          name: { type: 'string', 'connect.index': 1 },
          id: { oneOf: [{ type: 'integer', 'connect.type': 'int32' }, { type: 'null' }], 'connect.index': 0 },
        },
      },
    ],
  });
  assert.deepEqual(
    jsonSchemaFieldDefinitions(schema).map((field) => [field.name, field.type, field.required]),
    [
      ['id', 'int', false],
      ['name', 'string', true],
    ],
  );
  assert.deepEqual(normalizeJsonRecord({ id: null, name: 'order' }, schema), { id: null, name: 'order' });
});

test('maps annotated nullable fields, list elements and map values through references', () => {
  const schema = resolveJsonSchemaReferences({
    $defs: {
      amount: { type: 'number', title: 'connect.Decimal', 'connect.parameters': { precision: 9, scale: 2 } },
      missing: { type: 'null', description: 'Missing amount' },
    },
    type: 'object',
    required: ['amount', 'items', 'dates'],
    properties: {
      amount: {
        anyOf: [{ $ref: '#/$defs/amount' }, { $ref: '#/$defs/missing' }],
        title: 'Order amount',
        description: 'Amount paid',
        default: null,
        'connect.index': 0,
      },
      items: {
        type: 'array',
        items: { description: 'Label', oneOf: [{ type: 'null' }, { type: 'string', minLength: 2 }] },
      },
      dates: {
        type: 'object',
        additionalProperties: { anyOf: [{ type: 'string', format: 'date' }, { type: 'null' }] },
      },
    },
  });
  assert.deepEqual(jsonSchemaFieldDefinitions(schema), [
    { name: 'amount', type: 'decimal(9,2)', required: false, doc: 'Amount paid' },
    {
      name: 'dates',
      type: { type: 'map', key: 'string', value: 'date', valueRequired: false },
      required: true,
    },
    { name: 'items', type: { type: 'list', element: 'string', elementRequired: false }, required: true },
  ]);
  assert.deepEqual(
    normalizeJsonRecord(
      {
        amount: new LosslessJsonNumber('123.40'),
        items: ['ok', null],
        dates: { sent: '1970-01-04', paid: null },
      },
      schema,
    ),
    { amount: '123.4', items: ['ok', null], dates: { sent: 3, paid: null } },
  );
  assert.deepEqual(jsonSchemaForEvolution(schema).fields, [
    { name: 'amount', type: ['null', 'number'], default: null },
    { name: 'items', type: { type: 'array', items: ['null', 'string'] } },
    { name: 'dates', type: { type: 'map', values: ['null', 'string'] } },
  ]);
});

test('a nullable wrapper title leaves the logical type to its data branch', () => {
  for (const title of ['Shipping.Decimal', 'Shipping.Date', 'Shipping.Timestamp']) {
    const schema = resolveJsonSchemaReferences({
      type: 'object',
      properties: { label: { title, anyOf: [{ type: 'null' }, { type: 'string' }] } },
    });
    assert.deepEqual(jsonSchemaFieldDefinitions(schema), [
      { name: 'label', type: 'string', required: false },
    ]);
    assert.deepEqual(normalizeJsonRecord({ label: 'hello' }, schema), { label: 'hello' });
  }
});

test('leaves ambiguous unions and shape constraints for explicit schema handling', () => {
  const nil = { type: 'null' };
  const text = { type: 'string' };
  for (const field of [
    { anyOf: [text, { type: 'integer' }] },
    { oneOf: [nil, text, { type: 'integer' }] },
    { anyOf: [nil, nil] },
    { oneOf: [nil, { ...text, nullable: true }] },
    { oneOf: [nil, text], type: 'string' },
    { anyOf: [nil, text], oneOf: [nil, text] },
    { anyOf: [nil, { type: 'object', properties: {} }], properties: { id: text } },
  ]) {
    const schema = resolveJsonSchemaReferences({ type: 'object', properties: { field } });
    assert.throws(() => jsonSchemaFieldDefinitions(schema), { code: 'SCHEMA_UNSUPPORTED' });
  }
});

test('distinguishes scientific zero from a nonzero value that underflows a double', () => {
  for (const token of ['0e+12', '-0.0e-9', '0E-5000', '-0.000E+99999']) {
    assert.equal(normalizeJsonValue(new LosslessJsonNumber(token), 'number'), Number(token));
  }
  for (const token of ['1e-324', '-2e-324', '1e309', '0.123456789012345678']) {
    assert.throws(() => normalizeJsonValue(new LosslessJsonNumber(token), 'number'), {
      code: 'KAFKA_RECORD_INVALID',
    });
  }
});
