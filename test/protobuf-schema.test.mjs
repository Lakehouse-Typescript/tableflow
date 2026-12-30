import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import {
  compileProtobufSchema,
  decodeConfluentProtobuf,
  protobufEvolutionSchema,
  protobufFieldDefinitions,
  protobufMessageIsRecord,
  protobufSchemaForMessage,
} from '../dist/schema/protobuf-schema.js';

const source = `syntax = "proto3";
package shop;
message Order {
  string id = 1;
  int64 amount = 2;
  uint64 exact_amount = 3;
  bytes payload = 4;
  repeated string tags = 5;
  map<string, int32> counts = 6;
  Status status = 7;
  Address address = 8;
  google.protobuf.Timestamp created_at = 9;
  google.protobuf.Duration duration = 10;
  google.protobuf.StringValue label = 11;
  google.protobuf.Value dynamic = 12;
  enum Status { UNKNOWN = 0; READY = 1; }
  message Address { string city = 1; }
}
import "google/protobuf/timestamp.proto";
import "google/protobuf/duration.proto";
import "google/protobuf/wrappers.proto";
import "google/protobuf/struct.proto";`;

function compile(text = source) {
  return compileProtobufSchema([{ schema: text }]);
}

test('reads serialized Protobuf descriptors and their references', () => {
  const fixtures = JSON.parse(
    readFileSync(new URL('./fixtures/serialized-protobuf.json', import.meta.url), 'utf8'),
  );
  for (const { sources, message, value } of fixtures) {
    const plain = compileProtobufSchema(sources.map(({ text }) => ({ schema: text })));
    const binary = compileProtobufSchema(sources.map(({ encoded }) => ({ schema: encoded })));
    const type = plain.root.lookupType(message);
    const bytes = type.encode(type.fromObject(value)).finish();
    const framed = Buffer.concat([Buffer.from([0, 0, 0, 0, 1, 0]), bytes]);
    assert.deepEqual(
      decodeConfluentProtobuf(framed, binary, true).value,
      decodeConfluentProtobuf(framed, plain, true).value,
    );
    assert.deepEqual(
      protobufFieldDefinitions(binary.root.lookupType(message)),
      protobufFieldDefinitions(type),
    );
  }
});

test('compiles Protobuf schemas, imports, packages, and reflected field types', () => {
  const compiled = compile();
  assert.equal(compiled.packageName, 'shop');
  assert.equal(compiled.topLevelMessageCount, 1);
  const message = compiled.root.lookupType('shop.Order');
  const described = protobufSchemaForMessage(compiled, '.shop.Order');
  assert.equal(described.messageType.fullName, message.fullName);
  assert.equal(described.fields.length, protobufFieldDefinitions(message).length);
  assert.equal(protobufMessageIsRecord(message.encode({ id: 'x' }).finish(), compiled, false), true);
  assert.throws(() => protobufSchemaForMessage(compiled, 'shop.Missing'), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /was not found/u,
  });
  const fields = protobufFieldDefinitions(message);
  assert.equal(fields.find((field) => field.name === 'id').type, 'string');
  assert.equal(fields.find((field) => field.name === 'amount').type, 'long');
  assert.equal(fields.find((field) => field.name === 'exact_amount').type, 'decimal(20,0)');
  assert.equal(fields.find((field) => field.name === 'payload').type, 'binary');
  assert.deepEqual(fields.find((field) => field.name === 'tags').type, {
    type: 'list',
    element: 'string',
    elementRequired: true,
  });
  assert.deepEqual(fields.find((field) => field.name === 'counts').type, {
    type: 'map',
    key: 'string',
    value: 'int',
    valueRequired: true,
  });
  assert.equal(fields.find((field) => field.name === 'status').type, 'string');
  assert.equal(fields.find((field) => field.name === 'address').type.type, 'struct');
  assert.equal(fields.find((field) => field.name === 'created_at').type, 'timestamptz');
  assert.equal(fields.find((field) => field.name === 'duration').type, 'long');
  assert.equal(fields.find((field) => field.name === 'label').type, 'string');
  assert.equal(fields.find((field) => field.name === 'dynamic').type, 'string');
  const evolution = protobufEvolutionSchema(message);
  assert.equal(evolution.type, 'record');
  assert.equal(evolution.fields.find((field) => field.name === 'amount').protobufId, 2);
  assert.deepEqual(protobufFieldDefinitions(compiled.root.lookupType('shop.Order.Address'))[0], {
    name: 'city',
    type: 'string',
    required: false,
  });
});

test('normalizes Protobuf values, enums, maps, messages, well-known types, and JSON values', () => {
  const compiled = compile();
  const type = compiled.root.lookupType('shop.Order');
  const message = type.fromObject({
    id: 'o-1',
    amount: '1234567890123',
    exact_amount: '18446744073709551615',
    payload: Uint8Array.of(1, 2),
    tags: ['fresh', 'sale'],
    counts: { 3: 4 },
    status: 'READY',
    address: { city: 'City02' },
    created_at: { seconds: '2', nanos: 500_000 },
    duration: { seconds: '3', nanos: 0 },
    label: { value: 'priority' },
    dynamic: { stringValue: 'hello' },
  });
  const decoded = decodeConfluentProtobuf(type.encode(message).finish(), compiled, false);
  assert.equal(decoded.value.id, 'o-1');
  assert.equal(decoded.value.amount, 1234567890123n);
  assert.equal(decoded.value.exact_amount, '18446744073709551615');
  assert.deepEqual([...decoded.value.payload], [1, 2]);
  assert.deepEqual(decoded.value.tags, ['fresh', 'sale']);
  assert.deepEqual([...decoded.value.counts.entries()], [['3', 4]]);
  assert.equal(decoded.value.status, 'READY');
  assert.deepEqual(decoded.value.address, { city: 'City02' });
  assert.equal(decoded.value.created_at, 2_000_500n);
  assert.equal(decoded.value.duration, 3_000_000n);
  assert.equal(decoded.value.label, 'priority');
  assert.equal(decoded.value.dynamic, '"hello"');
  assert.equal(decoded.schema.fields.find((field) => field.name === 'id').protobufId, 1);

  const unknownEnum = decodeConfluentProtobuf(Uint8Array.of(0x38, 0x02), compiled, false);
  assert.equal(unknownEnum.value.status, '2');
});

test('decodes Confluent top-level and nested message indexes', () => {
  const text = `syntax = "proto3"; package p;
    message First { message Nested { string value = 1; } }
    message Second { string value = 1; }`;
  const compiled = compile(text);
  const nested = compiled.root.lookupType('p.First.Nested');
  const nestedBytes = nested.encode(nested.fromObject({ value: 'nested' })).finish();
  const prefixNested = Buffer.from([0, 0, 0, 0, 1, 4, 0, 0]);
  const nestedResult = decodeConfluentProtobuf(Buffer.concat([prefixNested, nestedBytes]), compiled, true);
  assert.equal(nestedResult.messageType.fullName, '.p.First.Nested');
  assert.equal(nestedResult.value.value, 'nested');

  const second = compiled.root.lookupType('p.Second');
  const secondBytes = second.encode(second.fromObject({ value: 'second' })).finish();
  const prefixSecond = Buffer.from([0, 0, 0, 0, 1, 2, 2]);
  const secondResult = decodeConfluentProtobuf(Buffer.concat([prefixSecond, secondBytes]), compiled, true);
  assert.equal(secondResult.messageType.fullName, '.p.Second');
  assert.equal(secondResult.value.value, 'second');
});

test('rejects malformed schemas, recursion, invalid frames, and unsupported unframed message sets', () => {
  assert.throws(() => compileProtobufSchema([]), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /no Protobuf schemas/u,
  });
  assert.throws(() => compile('syntax = "proto3"; package p; message {'), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /Could not parse/u,
  });
  assert.throws(() => compile('syntax = "proto3"; package p; enum Only { X = 0; }'), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /at least one top-level message/u,
  });
  const recursive = compile('syntax = "proto3"; package p; message Node { Node child = 1; }');
  assert.throws(() => protobufFieldDefinitions(recursive.root.lookupType('p.Node')), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /Recursive Protobuf/u,
  });
  assert.throws(() => protobufEvolutionSchema(recursive.root.lookupType('p.Node')), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /Recursive Protobuf/u,
  });
  assert.throws(() => decodeConfluentProtobuf(Buffer.from([0]), recursive, true), {
    code: 'KAFKA_RECORD_INVALID',
    message: /invalid Confluent/u,
  });
  const multiple = compile(
    'syntax = "proto3"; package p; message A { string value = 1; } message B { string value = 1; }',
  );
  assert.throws(() => decodeConfluentProtobuf(new Uint8Array(), multiple, false), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /exactly one top-level message/u,
  });
  assert.throws(() => decodeConfluentProtobuf(Buffer.from([0, 0, 0, 0, 1, 1]), compile(), true), {
    code: 'KAFKA_RECORD_INVALID',
  });
});

test('maps scalar field families and rejects unsupported schema references', () => {
  const compiled = compile(`syntax = "proto2"; package primitives;
    message Values {
      required double f64 = 1; required float f32 = 2;
      required sint32 s32 = 3; required uint32 u32 = 4;
      required sfixed64 s64 = 5; required fixed64 u64 = 6;
      required bool yes = 7; required bytes raw = 8;
      optional string note = 9 [default = "default"];
      optional int32 i32 = 10; optional sfixed32 sf32 = 11;
      optional fixed32 f32u = 12; optional sint64 s64z = 13;
    }`);
  const fields = protobufFieldDefinitions(compiled.root.lookupType('primitives.Values'));
  assert.equal(fields.find((field) => field.name === 'f64').type, 'double');
  assert.equal(fields.find((field) => field.name === 'f32').type, 'float');
  assert.equal(fields.find((field) => field.name === 's32').type, 'int');
  assert.equal(fields.find((field) => field.name === 'u32').type, 'long');
  assert.equal(fields.find((field) => field.name === 's64').type, 'long');
  assert.equal(fields.find((field) => field.name === 'u64').type, 'decimal(20,0)');
  assert.equal(fields.find((field) => field.name === 'yes').type, 'boolean');
  assert.equal(fields.find((field) => field.name === 'raw').type, 'binary');
  assert.equal(fields.find((field) => field.name === 'note').required, false);
  assert.equal(fields.find((field) => field.name === 'i32').type, 'int');
  assert.equal(fields.find((field) => field.name === 'sf32').type, 'int');
  assert.equal(fields.find((field) => field.name === 'f32u').type, 'long');
  assert.equal(fields.find((field) => field.name === 's64z').type, 'long');
  const values = compiled.root.lookupType('primitives.Values');
  const valid = values.fromObject({
    f64: 1,
    f32: 1,
    s32: -1,
    u32: 1,
    s64: -1,
    u64: '1',
    yes: true,
    raw: Uint8Array.of(1),
    i32: -2,
    sf32: -3,
    f32u: 4,
    s64z: '-5',
  });
  const decoded = decodeConfluentProtobuf(values.encode(valid).finish(), compiled, false);
  assert.equal(decoded.value.note, null);
  assert.equal(decoded.value.i32, -2);
  assert.equal(decoded.value.sf32, -3);
  assert.equal(decoded.value.f32u, 4);
  assert.equal(decoded.value.s64z, -5n);

  assert.throws(() => compile('syntax = "proto3"; package p; message A { Missing value = 1; }'), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /references could not be resolved/u,
  });
});

test('maps the full Google Protobuf wrapper family', () => {
  const compiled = compile(`syntax = "proto3"; package wrappers;
    import "google/protobuf/wrappers.proto";
    message Values {
      google.protobuf.DoubleValue double_value = 1;
      google.protobuf.FloatValue float_value = 2;
      google.protobuf.Int32Value int32_value = 3;
      google.protobuf.UInt32Value uint32_value = 4;
      google.protobuf.Int64Value int64_value = 5;
      google.protobuf.UInt64Value uint64_value = 6;
      google.protobuf.BoolValue bool_value = 7;
      google.protobuf.StringValue string_value = 8;
      google.protobuf.BytesValue bytes_value = 9;
    }`);
  const fields = protobufFieldDefinitions(compiled.root.lookupType('wrappers.Values'));
  assert.deepEqual(
    fields.map((field) => field.type),
    ['double', 'float', 'int', 'long', 'long', 'decimal(20,0)', 'boolean', 'string', 'binary'],
  );
});

test('supports package-less schemas and reports malformed reference schemas', () => {
  const compiled = compile('syntax = "proto3"; message Root { int32 id = 1; }');
  assert.equal(compiled.packageName, undefined);
  const type = compiled.root.lookupType('Root');
  const decoded = decodeConfluentProtobuf(type.encode({ id: 7 }).finish(), compiled, false);
  assert.equal(decoded.value.id, 7);

  const missingPackage = compile('syntax = "proto3"; package missing; message Root { int32 id = 1; }');
  missingPackage.root.remove(missingPackage.root.lookup('missing'));
  assert.throws(() => decodeConfluentProtobuf(Uint8Array.of(), missingPackage, false), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /package 'missing' was not found/u,
  });

  assert.throws(
    () =>
      compileProtobufSchema([
        { schema: 'syntax = "proto3"; package p; message Root {}' },
        { schema: 'syntax = "proto3"; package p; message {' },
      ]),
    { code: 'SCHEMA_UNSUPPORTED', message: /schema reference/u },
  );
});

test('validates every Confluent Protobuf message index boundary and malformed payload', () => {
  const compiled = compile(
    'syntax = "proto3"; package p; message First { message Nested { string value = 1; } }',
  );
  const frame = (indexes) => Buffer.concat([Buffer.from([0, 0, 0, 0, 1]), Buffer.from(indexes)]);
  assert.throws(() => decodeConfluentProtobuf(frame([0x80]), compiled, true), {
    code: 'KAFKA_RECORD_INVALID',
    message: /truncated/u,
  });
  assert.throws(() => decodeConfluentProtobuf(frame(Array(10).fill(0x80)), compiled, true), {
    code: 'KAFKA_RECORD_INVALID',
    message: /too large/u,
  });
  assert.throws(() => decodeConfluentProtobuf(frame([1]), compiled, true), {
    code: 'KAFKA_RECORD_INVALID',
    message: /depth/u,
  });
  assert.throws(() => decodeConfluentProtobuf(frame([0x82, 0x02]), compiled, true), {
    code: 'KAFKA_RECORD_INVALID',
    message: /depth/u,
  });
  assert.throws(() => decodeConfluentProtobuf(frame([2, 1]), compiled, true), {
    code: 'KAFKA_RECORD_INVALID',
    message: /index is invalid/u,
  });
  assert.throws(() => decodeConfluentProtobuf(frame([2, 2]), compiled, true), {
    code: 'KAFKA_RECORD_INVALID',
    message: /top-level message index/u,
  });
  assert.throws(() => decodeConfluentProtobuf(frame([4, 0, 2]), compiled, true), {
    code: 'KAFKA_RECORD_INVALID',
    message: /nested message index/u,
  });
  assert.throws(() => decodeConfluentProtobuf(frame([0, 0x80]), compiled, true), {
    code: 'KAFKA_RECORD_INVALID',
    message: /not a valid Protobuf/u,
  });

  const removed = compile('syntax = "proto3"; package p; message Only { string value = 1; }');
  const type = removed.root.lookupType('p.Only');
  type.parent.remove(type);
  assert.throws(() => decodeConfluentProtobuf(frame([0]), removed, true), {
    code: 'KAFKA_RECORD_INVALID',
    message: /message index was not found/u,
  });
});

test('normalizes Protobuf JSON values, map keys, and implicit defaults', () => {
  const compiled = compile(`syntax = "proto3"; package rich;
    import "google/protobuf/struct.proto";
    message Values {
      map<bool, string> flags = 1;
      map<int32, string> counts = 2;
      map<int64, int32> long_counts = 3;
      google.protobuf.Value number = 4;
      google.protobuf.Value text = 5;
      google.protobuf.Value flag = 6;
      google.protobuf.Value empty = 7;
      google.protobuf.Value object = 8;
      google.protobuf.Value array = 9;
      google.protobuf.Struct structure = 10;
      google.protobuf.ListValue list = 11;
    }`);
  const messageType = compiled.root.lookupType('rich.Values');
  const input = messageType.fromObject({
    flags: { true: 'yes' },
    counts: { 3: 'three' },
    long_counts: { 4: 5 },
    number: { numberValue: 2 },
    text: { stringValue: 'hello' },
    flag: { boolValue: true },
    empty: { nullValue: 0 },
    object: { structValue: { fields: { answer: { numberValue: 42 } } } },
    array: { listValue: { values: [{ stringValue: 'x' }, { nullValue: 0 }] } },
    structure: { fields: { ready: { boolValue: true } } },
    list: { values: [{ stringValue: 'item' }] },
  });
  const decoded = decodeConfluentProtobuf(messageType.encode(input).finish(), compiled, false);
  assert.deepEqual([...decoded.value.flags.entries()], [[true, 'yes']]);
  assert.deepEqual([...decoded.value.counts.entries()], [[3, 'three']]);
  assert.deepEqual([...decoded.value.long_counts.entries()], [[4n, 5]]);
  assert.equal(decoded.value.number, '2');
  assert.equal(decoded.value.text, '"hello"');
  assert.equal(decoded.value.flag, 'true');
  assert.equal(decoded.value.empty, 'null');
  assert.equal(decoded.value.object, '{"answer":42}');
  assert.equal(decoded.value.array, '["x",null]');
  assert.equal(decoded.value.structure, '{"ready":true}');
  assert.equal(decoded.value.list, '["item"]');

  const defaults = compile(`syntax = "proto3"; package defaults; message Defaults {
    int64 count = 1; enum State { UNKNOWN = 0; READY = 1; } State state = 2; bytes payload = 3;
  }`);
  const defaultType = defaults.root.lookupType('defaults.Defaults');
  const defaultValue = decodeConfluentProtobuf(defaultType.encode({}).finish(), defaults, false).value;
  assert.equal(defaultValue.count, 0n);
  assert.equal(defaultValue.state, 'UNKNOWN');
  assert.ok(defaultValue.payload instanceof Uint8Array);
  assert.deepEqual([...defaultValue.payload], []);
});

test('distinct 64-bit Protobuf map keys survive nested decoding even when their bytes spell digits', () => {
  const schema = compile(`syntax = "proto3"; message Order {
    message Line { map<fixed64, string> labels = 1; map<sfixed64, string> codes = 2; }
    repeated Line lines = 1;
  }`);
  const entry = (field, id, label) => {
    const bytes = Buffer.alloc(8);
    bytes.writeBigUInt64LE(BigInt.asUintN(64, id));
    return [field * 8 + 2, 12, 9, ...bytes, 18, 1, label.charCodeAt(0)];
  };
  const digits = Buffer.from('12345678').readBigUInt64LE();
  const line = [
    ...entry(1, digits, 'A'),
    ...entry(1, 12345678n, 'B'),
    ...entry(1, (1n << 64n) - 1n, 'C'),
    ...entry(2, -(1n << 63n), 'D'),
    ...entry(2, digits, 'E'),
    ...entry(2, 12345678n, 'F'),
  ];
  const bytes = Buffer.from([0, 0, 0, 0, 1, 0, 10, line.length, ...line]);
  const [decoded] = decodeConfluentProtobuf(bytes, schema, true).value.lines;
  assert.deepEqual(
    decoded.labels,
    new Map([
      [digits, 'A'],
      [12345678n, 'B'],
      [(1n << 64n) - 1n, 'C'],
    ]),
  );
  assert.deepEqual(
    decoded.codes,
    new Map([
      [-(1n << 63n), 'D'],
      [digits, 'E'],
      [12345678n, 'F'],
    ]),
  );
});

test('Protobuf presence preserves implicit defaults, selected oneofs and empty wrappers', () => {
  const compiled = compile(`syntax="proto3"; message Row {
    message Details { optional string name=1; int64 count=2; }
    Details details=1; optional int64 id=2; oneof choice { bool flag=3; string description=4; }
    google.protobuf.Int64Value lower=5; google.protobuf.UInt64Value upper=6;
    google.protobuf.StringValue label=7; repeated int32 items=8; map<string, string> labels=9;
  }`);
  const type = compiled.root.lookupType('Row');
  const absent = decodeConfluentProtobuf(Buffer.alloc(0), compiled, false, true).value;
  assert.deepEqual(absent, { items: [], labels: new Map() });
  const bytes = type
    .encode(
      type.fromObject({
        details: {},
        id: '0',
        flag: false,
        label: {},
        lower: { value: '-9223372036854775808' },
        upper: { value: '18446744073709551615' },
      }),
    )
    .finish();
  const decoded = decodeConfluentProtobuf(bytes, compiled, false, true).value;
  assert.deepEqual(decoded, {
    details: { count: 0n },
    id: 0n,
    flag: false,
    label: '',
    items: [],
    labels: new Map(),
    lower: -(1n << 63n),
    upper: (1n << 64n) - 1n,
  });
  assert.equal(decodeConfluentProtobuf(bytes, compiled, false).value.details.name, null);
});

test('rejects invalid Protobuf JSON variants, maps, and required values', () => {
  const variants = compile(`syntax = "proto3"; package variants;
    import "google/protobuf/struct.proto";
    message Values {
      google.protobuf.Value value = 1;
      google.protobuf.Struct structure = 2;
      google.protobuf.ListValue list = 3;
      map<int32, string> counts = 4;
      repeated string tags = 5;
    }`);
  const type = variants.root.lookupType('variants.Values');
  for (const value of [{ value: {} }, { value: { nullValue: 1 } }, { value: { numberValue: Number.NaN } }]) {
    const bytes = type.encode(type.fromObject(value)).finish();
    assert.throws(() => decodeConfluentProtobuf(bytes, variants, false), {
      code: 'KAFKA_RECORD_INVALID',
    });
  }

  const originalDecode = type.decode;
  try {
    type.decode = () => ({ structure: { fields: [] } });
    assert.throws(() => decodeConfluentProtobuf(Uint8Array.of(), variants, false), {
      code: 'KAFKA_RECORD_INVALID',
      message: /Struct fields are invalid/u,
    });
    type.decode = () => ({ list: { values: 'not-an-array' } });
    assert.throws(() => decodeConfluentProtobuf(Uint8Array.of(), variants, false), {
      code: 'KAFKA_RECORD_INVALID',
      message: /ListValue values are invalid/u,
    });
    type.decode = () => ({ counts: [] });
    assert.throws(() => decodeConfluentProtobuf(Uint8Array.of(), variants, false), {
      code: 'KAFKA_RECORD_INVALID',
      message: /map field 'counts' is invalid/u,
    });
    type.decode = () => ({ counts: { invalid: 'x' } });
    assert.throws(() => decodeConfluentProtobuf(Uint8Array.of(), variants, false), {
      code: 'KAFKA_RECORD_INVALID',
      message: /map key 'invalid' is invalid/u,
    });
    type.decode = () => ({ tags: 'not-an-array' });
    assert.throws(() => decodeConfluentProtobuf(Uint8Array.of(), variants, false), {
      code: 'KAFKA_RECORD_INVALID',
      message: /repeated field 'tags' is invalid/u,
    });
    type.decode = () => [];
    assert.throws(() => decodeConfluentProtobuf(Uint8Array.of(), variants, false), {
      code: 'KAFKA_RECORD_INVALID',
      message: /did not decode to an object/u,
    });
    type.decode = () => ({ value: [] });
    assert.throws(() => decodeConfluentProtobuf(Uint8Array.of(), variants, false), {
      code: 'KAFKA_RECORD_INVALID',
      message: /JSON value value is invalid/u,
    });
  } finally {
    type.decode = originalDecode;
  }

  const required = compile('syntax = "proto2"; package required; message Value { required string id = 1; }');
  assert.throws(() => decodeConfluentProtobuf(Uint8Array.of(), required, false), {
    code: 'KAFKA_RECORD_INVALID',
  });

  const timestamps = compile(`syntax = "proto3"; package times;
    import "google/protobuf/timestamp.proto";
    import "google/protobuf/duration.proto";
    message Values { google.protobuf.Timestamp timestamp = 1; google.protobuf.Duration duration = 2; }
  `);
  const timestampType = timestamps.root.lookupType('times.Values');
  for (const value of [
    { timestamp: { seconds: '253402300800' } },
    { timestamp: { nanos: 1 } },
    { duration: { seconds: '1', nanos: -1_000 } },
    { duration: { seconds: '315576000000', nanos: 1_000 } },
  ]) {
    const bytes = timestampType.encode(timestampType.fromObject(value)).finish();
    assert.throws(() => decodeConfluentProtobuf(bytes, timestamps, false), {
      code: 'KAFKA_RECORD_INVALID',
    });
  }

  const wrappers = compile(`syntax = "proto3"; package wrapperdefaults;
    import "google/protobuf/wrappers.proto";
    message Values { google.protobuf.BytesValue bytes = 1; google.protobuf.Int32Value number = 2; }
  `);
  const wrapperType = wrappers.root.lookupType('wrapperdefaults.Values');
  const wrapperBytes = wrapperType.encode(wrapperType.fromObject({ bytes: {}, number: {} })).finish();
  const wrapperValue = decodeConfluentProtobuf(wrapperBytes, wrappers, false).value;
  assert.deepEqual([...wrapperValue.bytes], []);
  assert.equal(wrapperValue.number, 0);

  const googleSchema = compile(`syntax = "proto3"; package google.protobuf;
    message MissingValue { string other = 1; }
  `);
  const missingValueType = googleSchema.root.lookupType('google.protobuf.MissingValue');
  assert.equal(
    decodeConfluentProtobuf(missingValueType.encode({ other: 'value' }).finish(), googleSchema, false).value,
    null,
  );
  googleSchema.topLevelMessageCount = 3;
  assert.equal(protobufMessageIsRecord(Buffer.from([0, 0, 0, 0, 1, 2, 4]), googleSchema, true), false);
});

test('reports unsupported scalar mappings on mutated reflected types', () => {
  const compiled = compile('syntax = "proto3"; package p; message Value { string id = 1; }');
  const type = compiled.root.lookupType('p.Value');
  type.fields['id'].type = 'unsupported-scalar';
  assert.throws(() => protobufFieldDefinitions(type), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /cannot be mapped/u,
  });
});

test('rejects scalar well-known messages as root evolution schemas', () => {
  const compiled = compile(`syntax = "proto3"; package google.protobuf;
    message Int32Value { int32 value = 1; }
  `);
  const wrapper = compiled.root.lookupType('google.protobuf.Int32Value');
  assert.throws(() => protobufEvolutionSchema(wrapper), {
    code: 'SCHEMA_UNSUPPORTED',
    message: /unsupported root type/u,
  });
});
