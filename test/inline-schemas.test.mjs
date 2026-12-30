import assert from 'node:assert/strict';
import test from 'node:test';
import { validateConfig } from '../dist/config.js';
import { inferJsonSchema, TableflowMaterializer } from '../dist/index.js';
import { SourceSchemas, normalizeSourceRecord } from '../dist/schema/source-schemas.js';

const base = {
  kafka: { brokers: ['localhost:9092'], topic: 'orders', groupId: 'orders' },
  catalog: { url: 'http://localhost:8181', allowLocalFileIO: true },
  table: { namespace: ['analytics'] },
};

test('decodes raw JSON using inline schemas without a registry', async () => {
  const schema = {
    type: 'object',
    properties: { id: { type: 'integer' }, name: { type: 'string' } },
    required: ['id'],
    additionalProperties: false,
  };
  const config = validateConfig({
    ...base,
    sourceSchemas: { value: { type: 'JSON', schema }, key: { type: 'JSON_SAMPLE', samples: [{ id: 1 }] } },
  });
  const sources = new SourceSchemas(config, undefined);
  const value = await sources.decode(
    Buffer.from('{"id":9007199254740993,"name":"first"}'),
    'value',
    new Map(),
  );
  const key = await sources.tryDecode(Buffer.from('{"id":1}'), 'key', new Map());
  assert.equal(normalizeSourceRecord(value).id, 9007199254740993n);
  assert.equal(normalizeSourceRecord(key).id, 1);
  await assert.rejects(sources.decode(Buffer.from('{"id":"bad"}'), 'value', new Map()), {
    code: 'KAFKA_RECORD_INVALID',
  });
  await assert.rejects(sources.decode(Buffer.from('{"id":1,"extra":true}'), 'value', new Map()), {
    code: 'KAFKA_RECORD_INVALID',
  });
});

test('infers stable nested schemas from samples and rejects ambiguous data', () => {
  const schema = inferJsonSchema([
    { id: 1, amount: 1, tags: ['a'], detail: { label: 'a' } },
    { id: 2, amount: 2.5, tags: [], detail: { label: 'b', rank: null } },
    { id: 3, amount: 3, tags: ['b'], detail: { label: 'c', rank: 2 } },
  ]);
  assert.equal(schema.properties.amount.type, 'number');
  assert.deepEqual(schema.properties.detail.properties.rank.type, ['integer', 'null']);
  assert.deepEqual(schema.properties.detail.required, ['label']);
  assert.deepEqual(inferJsonSchema([{ b: 1, a: 'x' }]), inferJsonSchema([{ a: 'x', b: 1 }]));
  for (const samples of [[{}], [{ x: null }], [{ x: [] }], [{ x: 1 }, { x: 'a' }]]) {
    assert.throws(() => inferJsonSchema(samples), { code: 'INVALID_CONFIG' });
  }
});

test('resolves local references in inline schemas', async () => {
  const schema = {
    $ref: '#/$defs/order',
    $defs: { order: { type: 'object', properties: { id: { type: 'integer' } }, required: ['id'] } },
  };
  const sources = new SourceSchemas(
    validateConfig({ ...base, sourceSchemas: { value: { type: 'JSON', schema } } }),
    undefined,
  );
  const value = await sources.decode(Buffer.from('{"id":1}'), 'value', new Map());
  assert.equal(normalizeSourceRecord(value).id, 1);
  await assert.rejects(sources.decode(Buffer.from('{"id":"bad"}'), 'value', new Map()), {
    code: 'KAFKA_RECORD_INVALID',
  });
});

test('validates the original nullable schema and requires a record for a table row', async () => {
  const schema = {
    $schema: 'https://json-schema.org/draft/2020-12/schema',
    $defs: { label: { type: 'string', minLength: 2 } },
    anyOf: [
      { type: 'null' },
      {
        type: 'object',
        properties: { label: { oneOf: [{ $ref: '#/$defs/label' }, { type: 'null' }], description: 'Label' } },
        required: ['label'],
      },
    ],
  };
  const sources = new SourceSchemas(
    validateConfig({ ...base, sourceSchemas: { value: { type: 'JSON', schema } } }),
    undefined,
  );
  const decode = (text) => sources.decode(Buffer.from(text), 'value', new Map());
  assert.deepEqual(normalizeSourceRecord(await decode('{"label":"OK"}')), { label: 'OK' });
  assert.deepEqual(normalizeSourceRecord(await decode('{"label":null}')), { label: null });
  for (const text of ['null', '{}', '{"label":"x"}', '{"label":5}']) {
    await assert.rejects(decode(text), { code: 'KAFKA_RECORD_INVALID' });
  }
});

test('validates schema sources and wire formats', () => {
  const value = { type: 'JSON_SAMPLE', samples: [{ id: 1 }] };
  assert.throws(() => validateConfig(base), /Schema Registry URL/u);
  assert.throws(
    () => validateConfig({ ...base, sourceSchemas: { value }, wireFormat: { value: 'CONFLUENT' } }),
    /raw JSON/u,
  );
  assert.throws(
    () => validateConfig({ ...base, sourceSchemas: { value }, wireFormat: { key: 'RAW' } }),
    /key schema/u,
  );
  assert.throws(
    () => validateConfig({ ...base, sourceSchemas: { value }, consumer: { enableAutoCommit: true } }),
    /controls Kafka commits/u,
  );
  assert.throws(
    () =>
      new TableflowMaterializer({ ...base, sourceSchemas: { value: { ...value, samples: [{ x: null }] } } }),
    /infer/u,
  );
});

test('serializes status counters and offsets without losing precision', () => {
  const materializer = new TableflowMaterializer({
    ...base,
    sourceSchemas: { value: { type: 'JSON_SAMPLE', samples: [{ id: 1 }] } },
  });
  const status = materializer.status;
  status.recordsRead = 9007199254740993n;
  status.lastSkippedRecord = { topic: 'orders', partition: 2, offset: 9007199254740995n, error: 'invalid' };
  const cause = new Error('failed');
  cause.cause = cause;
  status.lastErrorCause = cause;
  const json = JSON.parse(JSON.stringify(status));
  assert.equal(json.recordsRead, '9007199254740993');
  assert.equal(json.lastSkippedRecord.offset, '9007199254740995');
  assert.equal(json.lastErrorCause, 'Error: failed');
  assert.equal(status.recordsRead, 9007199254740993n);
  assert.deepEqual(status.toJSON().lastSkippedRecord, json.lastSkippedRecord);
});

test('validates Debezium operations and after images before applying row changes', async () => {
  const value = { type: 'JSON_SAMPLE', samples: [{ id: 1 }] };
  const table = { ...base.table, valueEnvelope: 'DEBEZIUM', writeMode: 'UPSERT' };
  const config = { ...base, sourceSchemas: { value }, table };
  assert.throws(() => validateConfig({ ...config, table: { ...table, writeMode: 'APPEND' } }), /UPSERT/u);
  assert.throws(
    () => validateConfig({ ...config, table: { ...table, valueEnvelope: 'OTHER' } }),
    /DEBEZIUM/u,
  );
  assert.doesNotThrow(() =>
    validateConfig({ ...base, table, schemaRegistry: { baseUrl: 'http://registry.test' } }),
  );
  const sources = new SourceSchemas(validateConfig(config), undefined);
  for (const input of [
    '{}',
    'null',
    '{"op":"t"}',
    '{"op":"u","after":null}',
    '{"op":"c","after":{"id":"bad"}}',
    '{"op":"d","after":{"id":1}}',
    '{"payload":null}',
    '{"op":"u","after":1.2}',
  ]) {
    await assert.rejects(sources.decode(Buffer.from(input), 'value', new Map()), {
      code: 'KAFKA_RECORD_INVALID',
    });
  }
});

test('loads the PostgreSQL example and rejects malformed registered change events', async () => {
  const { readFile } = await import('node:fs/promises');
  const { SchemaRegistryClient } = await import('../dist/confluent/schema-registry-client.js');
  const { registry, change } = await import('./support/debezium-avro.mjs');
  const config = validateConfig(
    JSON.parse(await readFile(new URL('../examples/postgres-iceberg.json', import.meta.url), 'utf8')),
  );
  config.kafka.topic = 'orders';
  const sources = new SourceSchemas(config, new SchemaRegistryClient(registry()));
  for (const [op, id] of [
    ['t', null],
    ['u', null],
    ['d', 1],
  ]) {
    await assert.rejects(sources.decode(change('a', op, id)().value, 'value', new Map()), {
      code: 'KAFKA_RECORD_INVALID',
    });
  }
});
