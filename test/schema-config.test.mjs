import assert from 'node:assert/strict';
import test from 'node:test';
import { avroFields, icebergSchemaForAvroRecords, icebergSchemaFromFields, normalizeAvroRecord } from '../dist/avro-schema.js';
import { TableflowError } from '../dist/errors.js';
import { validateConfig } from '../dist/config.js';
import { icebergSchemaForSources } from '../dist/schema-mapping.js';

const metadata = ['topic_meta', 'partition_meta', 'offset_meta', 'time_meta', 'epoch_meta'];

function config(overrides = {}) {
  return {
    kafka: { brokers: ['localhost:9092'], topic: 'orders', groupId: 'tableflow' },
    schemaRegistry: { baseUrl: 'http://localhost:8081' },
    catalog: { url: 'http://localhost:8181/v1' },
    table: { namespace: ['kafka'] },
    ...overrides,
  };
}

test('TableflowError keeps its typed code and cause', () => {
  const cause = new Error('source');
  const error = new TableflowError('INVALID_CONFIG', 'bad config', { cause });
  assert.equal(error.name, 'TableflowError');
  assert.equal(error.code, 'INVALID_CONFIG');
  assert.equal(error.cause, cause);
});

test('validates Iceberg and Delta materializer configurations', () => {
  const iceberg = config();
  assert.strictEqual(validateConfig(iceberg), iceberg);
  const configured = config({
    table: { namespace: ['kafka'], name: 'orders', writeMode: 'UPSERT', format: 'ICEBERG' },
    wireFormat: { key: 'RAW', value: 'AUTO' },
    schemaSubjects: { key: 'orders-key', value: 'orders-value' },
    consumer: { maxPollRecords: 10 },
  });
  assert.strictEqual(validateConfig(configured), configured);
  const delta = config({
    table: { namespace: ['kafka'], format: 'DELTA' },
    delta: { location: 'file:///tmp/orders', allowLocalFileIO: true },
  });
  assert.strictEqual(validateConfig(delta), delta);
  const withAdapter = config({
    table: { namespace: ['kafka'], format: 'DELTA' },
    delta: { location: 's3://warehouse/orders', fileIO: {} },
  });
  assert.strictEqual(validateConfig(withAdapter), withAdapter);
});

test('rejects every invalid top-level materializer configuration', () => {
  const invalid = [
    [null, /Configuration must be an object/u],
    [config({ kafka: { brokers: [] , topic: 'orders', groupId: 'g' } }), /Kafka broker/u],
    [config({ kafka: { brokers: ['b'], topic: ' ', groupId: 'g' } }), /Kafka topic/u],
    [config({ kafka: { brokers: ['b'], topic: 't', groupId: '' } }), /consumer group/u],
    [config({ schemaRegistry: { baseUrl: ' ' } }), /Schema Registry URL/u],
    [config({ wireFormat: { key: 'NOPE' } }), /wire format/u],
    [config({ schemaSubjects: { value: '  ' } }), /subject must be non-empty/u],
    [config({ table: { namespace: [] } }), /namespace/u],
    [config({ table: { namespace: ['kafka', ' '] } }), /namespace/u],
    [config({ table: { namespace: ['kafka'], name: ' ' } }), /Table name/u],
    [config({ table: { namespace: ['kafka'], writeMode: 'MERGE' } }), /write mode/u],
    [config({ table: { namespace: ['kafka'], format: 'PARQUET' } }), /Table format/u],
    [config({ catalog: undefined }), /Iceberg REST catalog/u],
    [config({ table: { namespace: ['kafka'], format: 'DELTA' }, delta: { location: '' } }), /Delta table location/u],
    [config({ table: { namespace: ['kafka'], format: 'DELTA' }, delta: { location: 's3://t' } }), /WritableFileIO/u],
  ];
  for (const [value, message] of invalid) {
    assert.throws(() => validateConfig(value), { code: 'INVALID_CONFIG', message });
  }
});

test('maps Avro primitives, logical types, unions, nested records, arrays, and maps', () => {
  const fields = avroFields([
    { name: 'flag', type: 'boolean', doc: 'flag description' },
    { name: 'count', type: ['null', 'long'] },
    { name: 'price', type: { type: 'bytes', logicalType: 'decimal', precision: 12, scale: 2 } },
    { name: 'date', type: { type: 'int', logicalType: 'date' } },
    { name: 'at', type: { type: 'long', logicalType: 'timestamp-micros' } },
    { name: 'uuid', type: { type: 'string', logicalType: 'uuid' } },
    { name: 'labels', type: { type: 'array', items: ['null', 'string'] } },
    { name: 'lookup', type: { type: 'map', values: 'int' } },
    { name: 'nested', type: { type: 'record', name: 'Nested', fields: [{ name: 'ok', type: 'boolean' }] } },
    { name: 'status', type: { type: 'enum', name: 'Status', symbols: ['NEW'] } },
    { name: 'fixed', type: { type: 'fixed', name: 'Raw', size: 8 } },
    { name: 'nothing', type: 'null' },
  ]);
  assert.equal(fields.length, 12);
  assert.deepEqual(fields[0], { name: 'flag', type: 'boolean', required: true, doc: 'flag description' });
  assert.equal(fields[1].required, false);
  assert.equal(fields[2].type, 'decimal(12,2)');
  assert.equal(fields[3].type, 'date');
  assert.equal(fields[4].type, 'timestamptz');
  assert.equal(fields[5].type, 'string');
  assert.deepEqual(fields[6].type, { type: 'list', element: 'string', elementRequired: false });
  assert.deepEqual(fields[7].type, { type: 'map', key: 'string', value: 'int', valueRequired: true });
  assert.equal(fields[8].type.type, 'struct');
  assert.equal(fields[9].type, 'string');
  assert.equal(fields[10].type, 'binary');
  assert.equal(fields[11].type, 'unknown');
  assert.deepEqual(avroFields([{ name: 't', type: { type: 'int', logicalType: 'time-millis' } }])[0].type, 'time');
  assert.equal(avroFields([{ name: 't', type: { type: 'long', logicalType: 'local-timestamp-micros' } }])[0].type, 'timestamp');
  assert.equal(avroFields([{ name: 'x', type: 'bytes' }])[0].type, 'binary');
  assert.equal(avroFields([{ name: 'x', type: ['null', ['null', 'int']] }])[0].required, false);
});

test('rejects unsupported Avro shapes and duplicate field names', () => {
  const invalidFields = [
    null,
    [null],
    [{ name: '', type: 'int' }],
    [{ name: 'x', type: 'int' }, { name: 'x', type: 'long' }],
    [{ name: 'x', type: ['int', 'string'] }],
    [{ name: 'x', type: 'Named' }],
    [{ name: 'x', type: { type: 'bytes', logicalType: 'decimal' } }],
    [{ name: 'x', type: { type: 'fixed', name: 'F', size: 0 } }],
  ];
  for (const fields of invalidFields) {
    assert.throws(() => avroFields(fields), { code: 'SCHEMA_UNSUPPORTED' });
  }
  assert.throws(() => icebergSchemaForAvroRecords(undefined, { type: 'string' }, metadata), { code: 'SCHEMA_UNSUPPORTED' });
});

test('combines Avro and source fields while guarding reserved and metadata columns', () => {
  const schema = icebergSchemaForAvroRecords(
    { type: 'record', fields: [{ name: 'key_id', type: 'long' }] },
    { type: 'record', fields: [{ name: 'value', type: 'string' }] },
    metadata,
    true,
  );
  assert.deepEqual(schema.fields.map((field) => field.name), [
    'key_id', 'value', 'cflt_key', ...metadata,
  ]);
  assert.throws(() => icebergSchemaForAvroRecords(
    undefined,
    { type: 'record', fields: [{ name: 'cflt_key', type: 'string' }] },
    metadata,
    true,
  ), { code: 'SCHEMA_UNSUPPORTED' });
  assert.throws(() => icebergSchemaFromFields([], [{ name: metadata[0], type: 'string', required: true }], metadata), { code: 'SCHEMA_UNSUPPORTED' });
  assert.throws(() => icebergSchemaForSources(undefined, { format: 'PROTOBUF', schema: {}, fields: undefined }, metadata), { code: 'SCHEMA_UNSUPPORTED' });
  assert.throws(() => icebergSchemaForSources(undefined, { format: 'AVRO', schema: { type: 'string' } }, metadata), { code: 'SCHEMA_UNSUPPORTED' });
  assert.throws(() => icebergSchemaForSources(undefined, { format: 'JSON', schema: { type: 'string' } }, metadata), { code: 'SCHEMA_UNSUPPORTED' });
  const json = icebergSchemaForSources(undefined, {
    format: 'JSON', schema: { type: 'object', properties: { id: { type: 'integer' } } },
  }, metadata);
  assert.ok(json.fields.some((field) => field.name === 'id'));
});

test('normalizes Avro records, signed decimals, time units, arrays and maps', () => {
  const schema = {
    type: 'record',
    fields: [
      { name: 'amount', type: { type: 'bytes', logicalType: 'decimal', precision: 8, scale: 2 } },
      { name: 'negative', type: { type: 'bytes', logicalType: 'decimal', precision: 8, scale: 2 } },
      { name: 'whole', type: { type: 'bytes', logicalType: 'decimal', precision: 8, scale: 0 } },
      { name: 'time', type: { type: 'int', logicalType: 'time-millis' } },
      { name: 'micro', type: { type: 'long', logicalType: 'timestamp-micros' } },
      { name: 'items', type: { type: 'array', items: 'long' } },
      { name: 'lookup', type: { type: 'map', values: 'int' } },
      { name: 'nested', type: { type: 'record', fields: [{ name: 's', type: 'string' }] } },
      { name: 'maybe', type: ['null', 'string'] },
    ],
  };
  const result = normalizeAvroRecord({
    amount: Uint8Array.of(0x04, 0xd2),
    negative: Uint8Array.of(0xfb, 0x2e),
    whole: Uint8Array.of(0x2a),
    time: 12,
    micro: 123n,
    items: [1, 2],
    lookup: { x: 3 },
    nested: { s: 'v' },
  }, schema);
  assert.equal(result.amount, '12.34');
  assert.equal(result.negative, '-12.34');
  assert.equal(result.whole, '42');
  assert.equal(result.time, 12_000n);
  assert.equal(result.micro, 123n);
  assert.deepEqual(result.items, [1, 2]);
  assert.deepEqual(result.lookup, { x: 3 });
  assert.deepEqual(result.nested, { s: 'v' });
  assert.equal(result.maybe, null);
  assert.throws(() => normalizeAvroRecord('not a record', schema), { code: 'KAFKA_RECORD_INVALID' });
});
