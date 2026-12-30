import assert from 'node:assert/strict';
import test from 'node:test';
import { compileJsonSchemaValidator, resolveJsonSchemaReferences } from '../dist/schema/json-schema.js';
import { LosslessJsonNumber } from '../dist/json-number.js';

const drafts = {
  'draft-04': 'http://json-schema.org/draft-04/schema#',
  'draft-06': 'http://json-schema.org/draft-06/schema#',
  'draft-07': 'http://json-schema.org/draft-07/schema#',
  'draft-2019-09': 'https://json-schema.org/draft/2019-09/schema#',
  'draft-2020-12': 'https://json-schema.org/draft/2020-12/schema#',
};

function validator(schema, references) {
  return compileJsonSchemaValidator(schema, references);
}

test('compiles JSON Schema drafts and validates common constraints', () => {
  for (const uri of Object.values(drafts)) {
    const validate = validator({
      $schema: uri,
      type: 'object',
      required: ['id'],
      properties: {
        id: { type: 'integer', minimum: 1 },
        name: { type: 'string', minLength: 2 },
      },
      additionalProperties: false,
    });
    assert.doesNotThrow(() => validate({ id: 1, name: 'ok' }), uri);
    assert.throws(() => validate({ id: 0 }), { code: 'KAFKA_RECORD_INVALID' }, uri);
    assert.throws(() => validate({ id: 1, extra: true }), { code: 'KAFKA_RECORD_INVALID' }, uri);
  }
});

test('reports invalid, unsupported, and malformed draft declarations', () => {
  for (const schema of [
    { $schema: 1 },
    { $schema: '' },
    { $schema: ' https://json-schema.org/draft/2020-12/schema' },
    { $schema: 'relative-schema' },
  ]) {
    assert.throws(() => validator(schema), { code: 'SCHEMA_REGISTRY_INVALID' });
  }
  assert.throws(() => validator({ $schema: 'https://json-schema.org/draft/next/schema' }), {
    code: 'SCHEMA_UNSUPPORTED',
  });
  assert.throws(() => validator({ type: 'not-a-json-schema-type' }), { code: 'SCHEMA_REGISTRY_INVALID' });
});

test('handles scalar mismatches and documents without identifiers', () => {
  assert.throws(() => validator({ const: { id: 1 } })('not-an-object'), {
    code: 'KAFKA_RECORD_INVALID',
  });
  assert.throws(() => validator({ const: { id: 1 } })(null), {
    code: 'KAFKA_RECORD_INVALID',
  });
  assert.doesNotThrow(() => resolveJsonSchemaReferences({ type: 'string' }));
  assert.throws(
    () =>
      resolveJsonSchemaReferences({
        $schema: drafts['draft-04'],
        id: '#%ZZ',
        properties: { value: { $ref: '#missing' } },
      }),
    (error) => error.code === 'SCHEMA_UNSUPPORTED' && /anchor.*not found/u.test(error.message),
  );
});

test('bounds JSON Schema reference expansion depth', () => {
  let schema = { type: 'string' };
  for (let depth = 0; depth < 130; depth += 1) {
    schema = { type: 'object', properties: { child: schema } };
  }
  assert.throws(() => resolveJsonSchemaReferences(schema), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /reference expansion exceeded/u,
  });
});

test('supports nullable schemas and normalizes integer types for Ajv', () => {
  const nullableString = validator({ type: 'string', nullable: true });
  assert.doesNotThrow(() => nullableString(null));
  assert.doesNotThrow(() => nullableString('value'));
  assert.throws(() => nullableString(2), { code: 'KAFKA_RECORD_INVALID' });

  const nullableWithoutType = validator({ nullable: true, minimum: 5 });
  assert.doesNotThrow(() => nullableWithoutType(null));
  assert.doesNotThrow(() => nullableWithoutType(new LosslessJsonNumber('5')));
  assert.throws(() => nullableWithoutType(new LosslessJsonNumber('4')), { code: 'KAFKA_RECORD_INVALID' });

  const nullableUnion = validator({ type: ['string', 'integer'], nullable: true });
  assert.doesNotThrow(() => nullableUnion(null));
  assert.doesNotThrow(() => nullableUnion(12n));
  assert.doesNotThrow(() => nullableUnion('text'));

  const draft4Nullable = validator({ $schema: drafts['draft-04'], type: 'string', nullable: true });
  assert.doesNotThrow(() => draft4Nullable(null));
  assert.doesNotThrow(() => draft4Nullable('text'));
});

test('validates exact integer and decimal constraints using original number tokens', () => {
  const exactInteger = validator({
    type: 'integer',
    minimum: new LosslessJsonNumber('9007199254740993'),
    maximum: new LosslessJsonNumber('9007199254740995'),
  });
  assert.doesNotThrow(() => exactInteger(new LosslessJsonNumber('9007199254740993')));
  assert.throws(() => exactInteger(new LosslessJsonNumber('9007199254740992')), {
    code: 'KAFKA_RECORD_INVALID',
  });
  assert.throws(() => exactInteger(new LosslessJsonNumber('9007199254740996')), {
    code: 'KAFKA_RECORD_INVALID',
  });
  assert.throws(() => exactInteger(new LosslessJsonNumber('1.5')), { code: 'KAFKA_RECORD_INVALID' });
  assert.doesNotThrow(() => exactInteger(9007199254740993n));
  assert.doesNotThrow(() => validator({ type: 'integer' })(10n ** 400n));

  const decimal = validator({ type: 'number', minimum: new LosslessJsonNumber('0.1'), multipleOf: 0.1 });
  assert.doesNotThrow(() => decimal(new LosslessJsonNumber('0.3')));
  assert.throws(() => decimal(new LosslessJsonNumber('0.25')), { code: 'KAFKA_RECORD_INVALID' });
  assert.throws(() => decimal(new LosslessJsonNumber('0.09')), { code: 'KAFKA_RECORD_INVALID' });

  const bounds = validator({ type: 'number', exclusiveMinimum: 1, exclusiveMaximum: 3 });
  assert.doesNotThrow(() => bounds(2));
  assert.throws(() => bounds(1), { code: 'KAFKA_RECORD_INVALID' });
  assert.throws(() => bounds(3), { code: 'KAFKA_RECORD_INVALID' });

  const decimalBounds = validator({ type: 'number', minimum: 1.2, maximum: 1.3 });
  assert.doesNotThrow(() => decimalBounds(1.2));
  assert.throws(() => decimalBounds(new LosslessJsonNumber('1.19')), { code: 'KAFKA_RECORD_INVALID' });
  assert.doesNotThrow(() => decimalBounds(new LosslessJsonNumber('1.30')));
  assert.throws(() => decimalBounds(-1), { code: 'KAFKA_RECORD_INVALID' });

  const zeroBounds = validator({ type: 'number', minimum: 0, maximum: 0 });
  assert.doesNotThrow(() => zeroBounds(0));
  assert.throws(() => zeroBounds(-1), { code: 'KAFKA_RECORD_INVALID' });
  assert.throws(() => zeroBounds(1), { code: 'KAFKA_RECORD_INVALID' });

  for (const [divisor, value, accepted] of [
    [0.2, 1, true],
    [0.05, 1, true],
    [0.3, 1, false],
    [1, new LosslessJsonNumber('0.1'), false],
    [1, 0, true],
  ]) {
    const multiple = validator({ type: 'number', multipleOf: divisor });
    if (accepted) assert.doesNotThrow(() => multiple(value));
    else assert.throws(() => multiple(value), { code: 'KAFKA_RECORD_INVALID' });
  }
});

test('applies Draft 4 exclusive bounds and its integer token rules', () => {
  const validate = validator({
    $schema: drafts['draft-04'],
    type: 'integer',
    minimum: 2,
    exclusiveMinimum: false,
    maximum: 5,
    exclusiveMaximum: false,
  });
  assert.doesNotThrow(() => validate(new LosslessJsonNumber('3')));
  assert.doesNotThrow(() => validate(new LosslessJsonNumber('2')));
  assert.doesNotThrow(() => validate(new LosslessJsonNumber('5')));
  assert.throws(() => validate(new LosslessJsonNumber('3.0')), { code: 'KAFKA_RECORD_INVALID' });
  assert.throws(() => validate(new LosslessJsonNumber('3e0')), { code: 'KAFKA_RECORD_INVALID' });
  assert.doesNotThrow(() => validate(3));

  assert.throws(
    () =>
      validator({
        $schema: drafts['draft-04'],
        type: 'number',
        minimum: 2,
        exclusiveMinimum: true,
      })(2),
    { code: 'KAFKA_RECORD_INVALID' },
  );
  assert.doesNotThrow(() =>
    validator({
      $schema: drafts['draft-04'],
      type: 'number',
      minimum: 2,
      exclusiveMinimum: true,
    })(3),
  );
  assert.throws(
    () =>
      validator({
        $schema: drafts['draft-04'],
        type: 'number',
        maximum: 5,
        exclusiveMaximum: true,
      })(5),
    { code: 'KAFKA_RECORD_INVALID' },
  );
  assert.doesNotThrow(() =>
    validator({
      $schema: drafts['draft-04'],
      type: 'number',
      maximum: 5,
      exclusiveMaximum: true,
    })(4),
  );

  assert.throws(
    () =>
      validator({
        $schema: drafts['draft-04'],
        type: 'number',
        exclusiveMinimum: 1,
      }),
    { code: 'SCHEMA_REGISTRY_INVALID' },
  );
  assert.throws(
    () =>
      validator({
        $schema: drafts['draft-04'],
        type: 'number',
        minimum: 1,
        exclusiveMinimum: 1,
      }),
    { code: 'SCHEMA_REGISTRY_INVALID' },
  );
});

test('validates patterns with RE2 and rejects unsupported backreferences', () => {
  const validate = validator({ type: 'string', pattern: '^(a+)+$' });
  assert.doesNotThrow(() => validate(`${'a'.repeat(10_000)}`));
  assert.throws(() => validate(`${'a'.repeat(100)}!`), { code: 'KAFKA_RECORD_INVALID' });
  assert.throws(() => validator({ type: 'string', pattern: '^(.)\\1$' }), {
    code: 'SCHEMA_REGISTRY_INVALID',
  });
});

test('validates exact const, enum, and unique array items', () => {
  const nestedConst = validator({ const: { flag: true, nested: { value: null } } });
  assert.doesNotThrow(() => nestedConst({ flag: true, nested: { value: null } }));
  assert.throws(() => nestedConst({ flag: false, nested: { value: null } }), {
    code: 'KAFKA_RECORD_INVALID',
  });
  assert.throws(() => nestedConst({ flag: true, nested: { value: false } }), {
    code: 'KAFKA_RECORD_INVALID',
  });
  assert.throws(() => nestedConst({ flag: true, nested: null }), { code: 'KAFKA_RECORD_INVALID' });
  const constValidator = validator({
    const: { id: new LosslessJsonNumber('9007199254740993'), values: [1, 2] },
  });
  assert.doesNotThrow(() =>
    constValidator({ id: new LosslessJsonNumber('9007199254740993'), values: [1, 2] }),
  );
  assert.throws(() => constValidator({ id: new LosslessJsonNumber('9007199254740992'), values: [1, 2] }), {
    code: 'KAFKA_RECORD_INVALID',
  });
  const scalarConst = validator({ const: 1 });
  assert.throws(() => scalarConst('1'), { code: 'KAFKA_RECORD_INVALID' });
  assert.throws(() => validator({ const: { a: 1 } })({ a: 1, extra: 2 }), {
    code: 'KAFKA_RECORD_INVALID',
  });

  const enumValidator = validator({
    enum: [{ a: 1, b: [2, 3] }, { other: true }],
  });
  assert.doesNotThrow(() => enumValidator({ b: [2, 3], a: 1 }));
  assert.throws(() => enumValidator({ a: 1, b: [2, 4] }), { code: 'KAFKA_RECORD_INVALID' });

  const uniqueValidator = validator({ type: 'array', uniqueItems: true });
  assert.doesNotThrow(() => uniqueValidator([1, 2]));
  assert.throws(() => uniqueValidator([1, 1]), { code: 'KAFKA_RECORD_INVALID' });
  assert.throws(
    () =>
      uniqueValidator([
        { a: 1, b: 2 },
        { b: 2, a: 1 },
      ]),
    {
      code: 'KAFKA_RECORD_INVALID',
    },
  );

  const exactEnum = validator({ enum: [new LosslessJsonNumber('9007199254740993')] });
  assert.doesNotThrow(() => exactEnum(new LosslessJsonNumber('9007199254740993')));
  assert.throws(() => exactEnum(new LosslessJsonNumber('9007199254740992')), {
    code: 'KAFKA_RECORD_INVALID',
  });
  assert.throws(() => validator({ enum: [] }), { code: 'SCHEMA_REGISTRY_INVALID' });
  assert.throws(() => validator({ enum: [1, new LosslessJsonNumber('1.0')] }), {
    code: 'SCHEMA_REGISTRY_INVALID',
  });
});

test('rejects unsupported or malformed exact-number keywords', () => {
  for (const schema of [
    { minimum: Number.NaN },
    { multipleOf: 0 },
    { multipleOf: -1 },
    { exclusiveMinimum: Number.POSITIVE_INFINITY },
    { const: Number.NaN },
    { enum: [{ nested: [Number.NEGATIVE_INFINITY] }] },
  ]) {
    assert.throws(() => validator(schema), { code: 'SCHEMA_REGISTRY_INVALID' });
  }
  assert.throws(() => validator({ tableflowExactJsonNumber: 'reserved', type: 'string' }), {
    code: 'SCHEMA_UNSUPPORTED',
  });
});

test('normalizes count constraints and validates contains counts in newer drafts', () => {
  const lengths = validator({ type: 'string', minLength: 2, maxLength: 4 });
  assert.doesNotThrow(() => lengths('abc'));
  assert.throws(() => lengths('a'), { code: 'KAFKA_RECORD_INVALID' });
  assert.throws(() => lengths('abcde'), { code: 'KAFKA_RECORD_INVALID' });
  assert.doesNotThrow(() => validator({ minItems: 0 })([]));
  assert.throws(() => validator({ minItems: -1 }), { code: 'SCHEMA_REGISTRY_INVALID' });
  assert.throws(() => validator({ maxProperties: 1.5 }), { code: 'SCHEMA_REGISTRY_INVALID' });
  assert.throws(() => validator({ minLength: new LosslessJsonNumber('1.5') }), {
    code: 'SCHEMA_REGISTRY_INVALID',
  });
  assert.throws(
    () =>
      validator({
        $schema: drafts['draft-04'],
        minLength: new LosslessJsonNumber('1.0'),
      }),
    { code: 'SCHEMA_REGISTRY_INVALID' },
  );

  for (const uri of [drafts['draft-2019-09'], drafts['draft-2020-12']]) {
    const contains = validator({
      $schema: uri,
      type: 'array',
      contains: { type: 'integer' },
      minContains: 2,
      maxContains: 3,
    });
    assert.doesNotThrow(() => contains([1, 2]));
    assert.throws(() => contains([1]), { code: 'KAFKA_RECORD_INVALID' });
    assert.throws(() => validator({ $schema: uri, minContains: -1 }), {
      code: 'SCHEMA_REGISTRY_INVALID',
    });
  }
});

test('rewrites nested schema keywords while preserving dependency property lists', () => {
  const validate = validator({
    $schema: drafts['draft-07'],
    type: 'object',
    properties: { count: { type: 'integer' }, name: { nullable: true, type: 'string' } },
    patternProperties: { '^x': { type: 'integer' } },
    definitions: { flag: { type: 'boolean' } },
    $defs: { positive: { type: 'integer', minimum: 1 } },
    dependentSchemas: { count: { properties: { name: { minLength: 2 } } } },
    dependencies: { count: ['name'], name: { properties: { count: { maximum: 10 } } } },
    items: [{ type: 'integer' }, true],
    additionalItems: { type: 'string' },
    additionalProperties: { type: 'string' },
    unevaluatedProperties: true,
    unevaluatedItems: true,
    contains: { type: 'integer' },
    propertyNames: { minLength: 1 },
    not: { type: 'null' },
    if: { type: 'object' },
    then: { minProperties: 1 },
    else: { maxProperties: 2 },
    contentSchema: { type: 'string' },
    allOf: [{ type: 'object' }],
    anyOf: [{ type: 'object' }, { type: 'array' }],
    oneOf: [{ type: 'object' }, { type: 'array' }],
    prefixItems: [{ type: 'integer' }],
  });
  assert.doesNotThrow(() => validate({ count: 1, name: 'ok', xValue: 3 }));
  assert.throws(() => validator({ type: ['integer', 'integer'] }), {
    code: 'SCHEMA_REGISTRY_INVALID',
  });

  const simpleArray = validator({ type: 'array', items: [{ type: 'integer' }, { type: 'string' }] });
  assert.doesNotThrow(() => simpleArray([1, 'a']));
  assert.throws(() => simpleArray([1, 2]), { code: 'KAFKA_RECORD_INVALID' });

  const modernArray = validator({
    $schema: drafts['draft-2020-12'],
    type: 'array',
    prefixItems: [{ type: 'integer' }, { type: 'string' }],
    items: false,
  });
  assert.doesNotThrow(() => modernArray([1, 'a']));
  assert.throws(() => modernArray([1, 'a', true]), { code: 'KAFKA_RECORD_INVALID' });
});

test('maps invalid schemas and record values to stable errors', () => {
  assert.throws(() => validator({ type: 'object', properties: [] }), { code: 'SCHEMA_REGISTRY_INVALID' });
  assert.throws(
    () => validator({ type: 'object', properties: { value: { type: 'integer', minItems: -1 } } }),
    { code: 'SCHEMA_REGISTRY_INVALID' },
  );

  const validate = validator({
    type: 'object',
    properties: { 'a/b~c': { type: 'integer', minimum: 3 } },
  });
  assert.doesNotThrow(() => validate({ 'a/b~c': 3 }));
  assert.throws(() => validate({ 'a/b~c': 2 }), {
    code: 'KAFKA_RECORD_INVALID',
    message: /\/a~1b~0c/u,
  });
  assert.doesNotThrow(() => validate({ 'a/b~c': 4 }));

  const nestedPath = validator({
    type: 'object',
    properties: {
      rows: {
        type: 'array',
        items: { properties: { 'a/b~c': { type: 'integer', minimum: 3 } } },
      },
    },
  });
  assert.doesNotThrow(() => nestedPath({ rows: [{ 'a/b~c': 3 }] }));
  assert.throws(() => nestedPath({ rows: [{ 'a/b~c': 2 }] }), { code: 'KAFKA_RECORD_INVALID' });

  const propertyName = validator({ type: 'object', propertyNames: { enum: ['valid'] } });
  assert.doesNotThrow(() => propertyName({ valid: 1 }));
  assert.throws(() => propertyName({ invalid: 1 }), { code: 'KAFKA_RECORD_INVALID' });

  const falseSchema = validator({ not: {} });
  assert.throws(() => falseSchema('any value'), { code: 'KAFKA_RECORD_INVALID' });
});

test('compiles local and registry references and validates referenced schemas', () => {
  const schema = {
    $id: 'https://schemas.example/orders.json',
    type: 'object',
    properties: {
      id: { $ref: '#/$defs/id' },
      common: { $ref: 'common.json#/$defs/common' },
    },
    required: ['id', 'common'],
    $defs: { id: { type: 'integer', minimum: 1 } },
  };
  const references = [
    {
      name: 'common.json',
      schema: {
        $defs: { common: { type: 'string', minLength: 2 } },
      },
    },
  ];
  const validate = validator(schema, references);
  assert.doesNotThrow(() => validate({ id: 2, common: 'ok' }));
  assert.throws(() => validate({ id: 0, common: 'ok' }), { code: 'KAFKA_RECORD_INVALID' });
  assert.throws(() => validate({ id: 2, common: 'x' }), { code: 'KAFKA_RECORD_INVALID' });

  const alias = validator({ $ref: 'shared.json' }, [
    {
      name: 'shared.json',
      schema: { type: 'string', minLength: 2 },
    },
  ]);
  assert.doesNotThrow(() => alias('ok'));
  assert.throws(() => alias('x'), { code: 'KAFKA_RECORD_INVALID' });
});

test('handles missing and conflicting Schema Registry aliases', () => {
  assert.throws(() => validator({ $ref: 'missing.json' }), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /was not provided/u,
  });
  assert.throws(
    () =>
      validator(
        {
          $id: 'https://schemas.example/root.json',
          $ref: 'common.json',
        },
        [
          { name: 'common.json', schema: { type: 'string' } },
          { name: 'common.json', schema: { type: 'integer' } },
        ],
      ),
    { code: 'SCHEMA_REGISTRY_INVALID' },
  );
  assert.throws(
    () =>
      validator(
        {
          $id: 'https://schemas.example/root.json',
          type: 'string',
        },
        [
          {
            name: 'https://schemas.example/root.json',
            schema: { type: 'integer' },
          },
        ],
      ),
    { code: 'SCHEMA_REGISTRY_INVALID' },
  );
  assert.doesNotThrow(() =>
    validator({ type: 'string' }, [{ name: '', schema: { type: 'integer' } }])('valid'),
  );
  assert.doesNotThrow(() =>
    validator(
      {
        $id: 'https://schemas.example/root.json',
        type: 'string',
      },
      [
        {
          name: 'https://schemas.example/root.json',
          schema: { $id: 'https://schemas.example/root.json', type: 'string' },
        },
      ],
    )('valid'),
  );
});

test('resolves local JSON Pointers with escaped property names', () => {
  const schema = {
    type: 'object',
    $defs: { 'a/b~c': { type: 'string', minLength: 2 } },
    properties: { value: { $ref: '#/$defs/a~1b~0c' } },
  };
  const expanded = resolveJsonSchemaReferences(schema);
  assert.deepEqual(expanded.properties.value, { type: 'string', minLength: 2 });
  const validate = validator(expanded);
  assert.doesNotThrow(() => validate({ value: 'ok' }));
  assert.throws(() => validate({ value: 'x' }), { code: 'KAFKA_RECORD_INVALID' });

  assert.throws(
    () =>
      resolveJsonSchemaReferences({
        type: 'object',
        properties: { value: { $ref: '#/$defs/missing' } },
        $defs: {},
      }),
    { code: 'SCHEMA_UNSUPPORTED', message: /was not found/u },
  );
  assert.throws(
    () =>
      resolveJsonSchemaReferences({
        type: 'object',
        properties: { value: { $ref: '#/$defs/a~2b' } },
        $defs: {},
      }),
    { code: 'SCHEMA_UNSUPPORTED', message: /invalid escape/u },
  );
  assert.throws(
    () =>
      resolveJsonSchemaReferences({
        type: 'object',
        properties: { value: { $ref: '#/$defs/value' } },
        $defs: { value: 42 },
      }),
    { code: 'SCHEMA_UNSUPPORTED', message: /does not identify a schema/u },
  );
});

test('expands references through properties, homogeneous items, tuples, and maps', () => {
  const schema = {
    type: 'object',
    properties: {
      nested: { type: 'object', properties: { value: { $ref: '#/$defs/text' } } },
      list: { type: 'array', items: { $ref: '#/$defs/text' } },
      tuple: { type: 'array', items: [{ $ref: '#/$defs/text' }, true] },
      map: { type: 'object', additionalProperties: { $ref: '#/$defs/text' } },
      allowed: true,
    },
    $defs: { text: { type: 'string', minLength: 1 } },
  };
  const expanded = resolveJsonSchemaReferences(schema);
  assert.deepEqual(expanded.properties.nested.properties.value, { type: 'string', minLength: 1 });
  assert.deepEqual(expanded.properties.list.items, { type: 'string', minLength: 1 });
  assert.deepEqual(expanded.properties.tuple.items, [{ type: 'string', minLength: 1 }, true]);
  assert.deepEqual(expanded.properties.map.additionalProperties, { type: 'string', minLength: 1 });
  assert.equal(expanded.properties.allowed, true);
});

test('merges reference siblings except under Draft 4', () => {
  const siblingSchema = {
    $schema: drafts['draft-2020-12'],
    type: 'object',
    $defs: { text: { type: 'string', minLength: 2 } },
    properties: { value: { $ref: '#/$defs/text', maxLength: 3 } },
  };
  const merged = resolveJsonSchemaReferences(siblingSchema);
  assert.deepEqual(merged.properties.value, { type: 'string', minLength: 2, maxLength: 3 });
  assert.doesNotThrow(() => validator(merged)({ value: 'abc' }));
  assert.throws(() => validator(merged)({ value: 'abcd' }), { code: 'KAFKA_RECORD_INVALID' });

  const draft4 = resolveJsonSchemaReferences({
    $schema: drafts['draft-04'],
    type: 'object',
    definitions: { text: { type: 'string', minLength: 2 } },
    properties: { value: { $ref: '#/definitions/text', maxLength: 3 } },
  });
  assert.deepEqual(draft4.properties.value, { type: 'string', minLength: 2 });
});

test('resolves local and external anchors for their supported drafts', () => {
  const draft2019 = resolveJsonSchemaReferences({
    $schema: drafts['draft-2019-09'],
    type: 'object',
    $defs: { text: { $anchor: 'textValue', type: 'string', minLength: 2 } },
    properties: { value: { $ref: '#textValue' } },
  });
  assert.deepEqual(draft2019.properties.value, { $anchor: 'textValue', type: 'string', minLength: 2 });

  const draft2020 = resolveJsonSchemaReferences({
    $schema: drafts['draft-2020-12'],
    type: 'object',
    $defs: { text: { $dynamicAnchor: 'dynamicText', type: 'string' } },
    properties: { value: { $ref: '#dynamicText' } },
  });
  assert.equal(draft2020.properties.value.type, 'string');

  const draft4 = resolveJsonSchemaReferences(
    {
      $schema: drafts['draft-04'],
      $ref: 'legacy.json#text',
    },
    [{ name: 'legacy.json', schema: { id: '#text', type: 'string' } }],
  );
  assert.equal(draft4.type, 'string');

  assert.throws(
    () =>
      resolveJsonSchemaReferences({
        type: 'object',
        properties: { value: { $ref: '#missing' } },
      }),
    { code: 'SCHEMA_UNSUPPORTED', message: /anchor '#missing' was not found/u },
  );
});

test('rejects malformed, unresolved, recursive, and non-schema references', () => {
  const refSchema = (reference) => ({ type: 'object', properties: { value: { $ref: reference } } });
  assert.throws(() => resolveJsonSchemaReferences(refSchema(1)), { code: 'SCHEMA_REGISTRY_INVALID' });
  assert.throws(() => resolveJsonSchemaReferences(refSchema('#%ZZ')), { code: 'SCHEMA_REGISTRY_INVALID' });
  assert.throws(() => resolveJsonSchemaReferences(refSchema('https://missing.example/schema.json')), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /was not provided/u,
  });
  assert.throws(
    () =>
      resolveJsonSchemaReferences({
        type: 'object',
        $defs: { node: { type: 'object', properties: { next: { $ref: '#/$defs/node' } } } },
        properties: { node: { $ref: '#/$defs/node' } },
      }),
    { code: 'SCHEMA_UNSUPPORTED', message: /Recursive JSON Schema reference/u },
  );
  assert.throws(
    () =>
      resolveJsonSchemaReferences({
        type: 'object',
        $defs: { notSchema: true },
        properties: { value: { $ref: '#/$defs/notSchema' } },
      }),
    { code: 'SCHEMA_UNSUPPORTED', message: /must resolve to an object schema/u },
  );
  assert.throws(
    () =>
      resolveJsonSchemaReferences({
        $id: 'https://schemas.example/root.json',
        type: 'object',
        properties: { value: { $ref: 'http://[' } },
      }),
    { code: 'SCHEMA_UNSUPPORTED', message: /was not provided/u },
  );
});

test('rejects reference scopes and dynamic reference forms that cannot be mapped', () => {
  for (const schema of [
    { type: 'object', $dynamicRef: '#node' },
    { type: 'object', $recursiveRef: '#' },
    { type: 'object', properties: { value: { $id: 'https://nested.example/value', type: 'string' } } },
  ]) {
    assert.throws(() => resolveJsonSchemaReferences(schema), { code: 'SCHEMA_UNSUPPORTED' });
  }
  assert.throws(
    () =>
      resolveJsonSchemaReferences({
        $schema: drafts['draft-04'],
        type: 'object',
        properties: { value: { id: 'nested', type: 'string' } },
      }),
    { code: 'SCHEMA_UNSUPPORTED' },
  );
  assert.throws(
    () =>
      resolveJsonSchemaReferences(
        {
          type: 'object',
        },
        [
          {
            name: 'nested.json',
            schema: { type: 'object', properties: { value: { $dynamicRef: '#node' } } },
          },
        ],
      ),
    {
      code: 'SCHEMA_UNSUPPORTED',
    },
  );

  const schema = {
    type: 'object',
    properties: { value: { type: 'string' } },
    patternProperties: { '^p': { type: 'string' } },
    definitions: { flag: { type: 'boolean' } },
    $defs: { count: { type: 'integer' } },
    dependentSchemas: { value: { type: 'object' } },
    dependencies: { value: ['extra'], typed: { properties: { extra: { type: 'string' } } } },
    items: { type: 'integer' },
    additionalItems: { type: 'string' },
    additionalProperties: { type: 'number' },
    unevaluatedProperties: { type: 'boolean' },
    unevaluatedItems: { type: 'integer' },
    contains: { type: 'string' },
    propertyNames: { type: 'string' },
    not: { type: 'null' },
    if: { type: 'object' },
    then: { type: 'object' },
    else: { type: 'array' },
    allOf: [{ type: 'object' }],
    anyOf: [{ type: 'object' }],
    oneOf: [{ type: 'array' }],
    prefixItems: [{ type: 'integer' }],
    contentSchema: { type: 'string' },
  };
  assert.deepEqual(resolveJsonSchemaReferences(schema), schema);
  assert.doesNotThrow(() =>
    resolveJsonSchemaReferences({ type: 'string' }, [
      { name: '', schema: { type: 'integer' } },
      { name: '#fragment', schema: { type: 'boolean' } },
    ]),
  );
  assert.throws(
    () =>
      resolveJsonSchemaReferences({ type: 'string' }, [
        { name: 'same.json', schema: { type: 'string' } },
        { name: 'same.json', schema: { type: 'integer' } },
      ]),
    { code: 'SCHEMA_REGISTRY_INVALID' },
  );
});
