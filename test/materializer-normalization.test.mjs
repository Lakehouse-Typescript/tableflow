import { mockCatalogConnect } from './support/transactional-catalog.mjs';
import assert from 'node:assert/strict';
import { registerHooks } from 'node:module';
import test from 'node:test';
import { RestCatalog } from 'iceberg-typescript';
import { KafkaClient } from 'kafka-platform/client';
import { SchemaRegistryClient } from '../dist/confluent/schema-registry-client.js';

// Exercise the materializer's physical type checks when normalization returns
// an unexpected value. The decoder and schema mapping still run normally.
const jsonUrl = new URL('../dist/schema/json-schema.js', import.meta.url).href;
const avroUrl = new URL('../dist/schema/avro-schema.js', import.meta.url).href;
const schemasUrl = new URL('../dist/schema/source-schemas.js', import.meta.url).href;
const materializerUrl = new URL('../dist/materializer.js', import.meta.url).href;
const mappingUrl = new URL('../dist/schema/schema-mapping.js', import.meta.url).href;
const faultModules = new Map([
  ['tableflow-fault:json', { original: jsonUrl, normalize: 'normalizeJsonRecord' }],
  ['tableflow-fault:avro', { original: avroUrl, normalize: 'normalizeAvroRecord' }],
]);
const hooks = registerHooks({
  resolve(specifier, context, nextResolve) {
    const resolved = nextResolve(specifier, context);
    const fromSchemas = context.parentURL === schemasUrl;
    if ((fromSchemas || context.parentURL === materializerUrl) && resolved.url === mappingUrl) {
      return { url: 'tableflow-fault:mapping', shortCircuit: true };
    }
    if (fromSchemas && (resolved.url === jsonUrl || resolved.url === avroUrl)) {
      return {
        url: resolved.url === jsonUrl ? 'tableflow-fault:json' : 'tableflow-fault:avro',
        shortCircuit: true,
      };
    }
    return resolved;
  },
  load(url, context, nextLoad) {
    if (url === 'tableflow-fault:mapping') {
      return {
        format: 'module',
        shortCircuit: true,
        source: `export * from ${JSON.stringify(mappingUrl)};
          import { icebergSchemaForSources as map } from ${JSON.stringify(mappingUrl)};
          export function icebergSchemaForSources(...args) {
            const schema = map(...args);
            if (!globalThis.tableflowPhysicalType) return schema;
            return { ...schema, fields: schema.fields.map(field => field.name === 'field'
              ? { ...field, type: globalThis.tableflowPhysicalType } : field) };
          }`,
      };
    }
    const fault = faultModules.get(url);
    if (fault) {
      return {
        format: 'module',
        shortCircuit: true,
        source: `export * from ${JSON.stringify(fault.original)};
          export function ${fault.normalize}() { return globalThis.tableflowNormalizedRecord; }`,
      };
    }
    return nextLoad(url, context);
  },
});
const { TableflowMaterializer } = await import('../dist/materializer.js');
hooks.deregister();

test('checks physical types after normalization', async (t) => {
  const decimal = {
    type: 'string',
    title: 'example.Decimal',
    'connect.parameters': { precision: 4, scale: 2 },
  };
  const cases = [
    { schema: { type: 'boolean' }, input: true, output: 'bad', error: /not a boolean/u },
    { schema: { type: 'string' }, input: 'ok', output: 42, error: /not a string/u },
    { schema: decimal, input: '1.00', output: true, error: /not an exact decimal/u },
    { schema: decimal, input: '1.00', output: 12n, expected: '12.00' },
    { schema: decimal, input: '1.00', output: 12, expected: '12.00' },
    {
      schema: { type: 'object', properties: { code: { type: 'string' } }, required: ['code'] },
      input: { code: 'ok' },
      output: 'bad',
      error: /struct value/u,
    },
    {
      schema: { type: 'object', properties: { code: { type: 'string' } }, required: ['code'] },
      input: { code: 'ok' },
      output: { code: null },
      error: /Required field 'code'/u,
    },
    {
      schema: { type: 'array', items: { type: 'string' } },
      input: ['ok'],
      output: [null],
      error: /Required Iceberg list element/u,
    },
    {
      schema: { type: 'object', additionalProperties: { type: 'string' } },
      input: { key: 'ok' },
      output: new Map([[null, 'ok']]),
      error: /map keys cannot be null/u,
    },
    {
      schema: { type: 'object', additionalProperties: { type: 'string' } },
      input: { key: 'ok' },
      output: new Map([['key', null]]),
      error: /Required Iceberg map value/u,
    },
    {
      format: 'AVRO',
      schema: { type: 'fixed', name: 'Code', size: 2 },
      input: [1, 2],
      output: 'bad',
      error: /not binary/u,
    },
    {
      format: 'AVRO',
      schema: { type: 'fixed', name: 'Code', size: 2 },
      input: [1, 2],
      output: Uint8Array.of(1, 2),
      expected: Uint8Array.of(1, 2),
    },
    {
      format: 'AVRO',
      schema: 'null',
      input: [],
      output: 'bad',
      error: /not null for Iceberg type 'unknown'/u,
    },
    ...[
      ['int', 1.5, /not an exact integer/u],
      ['int', 2147483648n, /outside the Iceberg 'int' range/u],
      ['long', 9223372036854775808n, /outside the Iceberg 'long' range/u],
      ['time', 86400000000n, /outside the Iceberg time-of-day range/u],
      ['float', 'bad', /not numeric/u],
      ['float', 1e100, /finite Iceberg 'float' range/u],
      ['fixed[2]', Uint8Array.of(1), /does not match Iceberg type/u],
      ['decimal(bad)', '1', /Invalid Iceberg decimal type/u, 'SCHEMA_UNSUPPORTED'],
      ['decimal(0,2)', '1', /Invalid Iceberg decimal type/u, 'SCHEMA_UNSUPPORTED'],
      ['decimal(4,2)', '1.234', /exceeds the scale/u],
      ['decimal(4,2)', '123.45', /exceeds the precision/u],
    ].map(([physicalType, output, error, code]) => ({
      schema: { type: 'string' },
      input: 'ok',
      physicalType,
      output,
      error,
      code,
    })),
  ];
  for (const [index, item] of cases.entries()) {
    await t.test(`normalization case ${index + 1}`, async (t) => {
      const controller = new AbortController();
      let rows;
      const properties = {};
      const table = {
        metadata: { snapshots: [] },
        properties: () => properties,
        async updateProperties(values) {
          Object.assign(properties, values);
          return table;
        },
        async append(values) {
          rows = values;
          return table;
        },
      };
      const catalog = {
        async namespaceExists() {
          return true;
        },
        async tableExists() {
          return false;
        },
        async createTable(_identifier, schema) {
          table.schema = schema;
          return table;
        },
      };
      const consumer = {
        subscribe() {},
        async poll() {
          return [
            {
              topic: 'orders',
              partition: 0,
              offset: 0n,
              timestamp: 0n,
              headers: [],
              key: null,
              value:
                item.format === 'AVRO'
                  ? Buffer.from(item.input)
                  : Buffer.from(JSON.stringify({ id: 1, field: item.input })),
            },
          ];
        },
        async commit() {
          controller.abort();
        },
        async close() {},
      };
      mockCatalogConnect(t, RestCatalog, async () => catalog);
      t.mock.method(KafkaClient.prototype, 'describeCluster', async () => ({ clusterId: 'cluster' }));
      t.mock.method(KafkaClient.prototype, 'consumer', () => consumer);
      t.mock.method(KafkaClient.prototype, 'disconnect', () => {});
      t.mock.method(SchemaRegistryClient.prototype, 'getLatestSchemaBySubject', async () => ({
        schemaType: item.format ?? 'JSON',
        id: 1,
        subject: 'orders-value',
        version: 1,
        schema: JSON.stringify(
          item.format === 'AVRO'
            ? { type: 'record', name: 'Order', fields: [{ name: 'field', type: item.schema }] }
            : {
                type: 'object',
                properties: { id: { type: 'integer' }, field: item.schema },
                required: ['id', 'field'],
              },
        ),
      }));
      globalThis.tableflowNormalizedRecord = { id: 1, field: item.output };
      globalThis.tableflowPhysicalType = item.physicalType;
      const materializer = new TableflowMaterializer({
        kafka: { brokers: ['localhost:9092'], topic: 'orders', groupId: 'test' },
        schemaRegistry: { baseUrl: 'http://registry.test' },
        wireFormat: { value: 'RAW' },
        catalog: { url: 'http://catalog.test/v1', token: 'token' },
        table: { namespace: ['kafka'], format: 'ICEBERG' },
      });
      try {
        if (item.error) {
          await assert.rejects(materializer.run({ signal: controller.signal }), {
            code: item.code ?? 'KAFKA_RECORD_INVALID',
            message: item.error,
          });
        } else {
          await materializer.run({ signal: controller.signal });
          assert.deepEqual(rows[0].field, item.expected);
        }
      } finally {
        delete globalThis.tableflowNormalizedRecord;
        delete globalThis.tableflowPhysicalType;
      }
    });
  }
});
