import assert from 'node:assert/strict';
import test from 'node:test';
import { SchemaRegistryClient } from '../dist/schema-registry-client.js';

function response(value, status = 200) {
  return new Response(typeof value === 'string' ? value : JSON.stringify(value), {
    status,
    headers: { 'content-type': typeof value === 'string' ? 'text/plain' : 'application/json' },
  });
}

function clientFor(values, options = {}) {
  const requests = [];
  let index = 0;
  const client = new SchemaRegistryClient({
    baseUrl: 'http://registry.test',
    fetch: async (url, init) => {
      requests.push({ url: new URL(url), init });
      const next = values[index++];
      if (next instanceof Response) return next;
      const wrapped = typeof next === 'object' && next !== null && 'value' in next;
      const value = wrapped ? next.value : next;
      const status = typeof next === 'object' && next !== null && 'status' in next ? next.status : 200;
      return response(value, status);
    },
    ...options,
  });
  return { client, requests };
}

test('validates client credentials and returns Schema Registry schemas', async () => {
  assert.throws(() => new SchemaRegistryClient({ baseUrl: ' ' }), { code: 'INVALID_CONFIG' });
  assert.throws(() => new SchemaRegistryClient({
    baseUrl: 'http://registry', basicAuth: { username: 'u', password: 'p' }, bearerToken: 'token',
  }), { code: 'INVALID_CONFIG' });
  const { client, requests } = clientFor([
    { schema: '{"type":"record"}', schemaType: 'AVRO', references: [{ name: 'shared.proto', subject: 'common', version: 1 }] },
    [{ subject: 'orders-value', version: 3 }, { subject: 'other', version: 4 }],
    { schema: '{"type":"object"}', schemaType: 'JSON', id: 17, subject: 'orders-value', version: 5 },
    { schema: 'syntax = "proto3";', schemaType: 'PROTOBUF', id: 17, subject: 'orders/value', version: 6, references: [] },
  ], {
    baseUrl: 'http://registry.test/',
    basicAuth: { username: 'key', password: 'secret' },
    headers: { 'X-tenant': 'warehouse' },
  });
  assert.deepEqual(await client.getSchemaById(17), {
    schema: '{"type":"record"}', schemaType: 'AVRO',
    references: [{ name: 'shared.proto', subject: 'common', version: 1 }],
  });
  assert.deepEqual(await client.getVersionsById(17), [{ subject: 'orders-value', version: 3 }, { subject: 'other', version: 4 }]);
  assert.deepEqual(await client.getLatestSchemaBySubject('orders-value'), {
    schema: '{"type":"object"}', schemaType: 'JSON', id: 17, subject: 'orders-value', version: 5,
  });
  assert.deepEqual(await client.getSchemaBySubjectVersion('orders/value', 6), {
    schema: 'syntax = "proto3";', schemaType: 'PROTOBUF', references: [],
    id: 17, subject: 'orders/value', version: 6,
  });
  assert.equal(requests[0].url.href, 'http://registry.test/schemas/ids/17');
  assert.equal(requests[0].init.headers.Authorization, `Basic ${Buffer.from('key:secret').toString('base64')}`);
  assert.equal(requests[0].init.headers['X-tenant'], 'warehouse');
  assert.equal(requests[3].url.pathname, '/subjects/orders%2Fvalue/versions/6');
});

test('supports bearer auth and validates request IDs, versions, and response collection shapes', async () => {
  const { client, requests } = clientFor([
    [{ subject: 'ok', version: 1 }],
    { schema: 'x', id: 1.5, subject: 'ok', version: 1 },
  ], { bearerToken: 'token' });
  assert.equal((await client.getVersionsById(0)).length, 1);
  assert.equal(requests[0].init.headers.Authorization, 'Bearer token');
  await assert.rejects(client.getVersionsById(-1), { code: 'KAFKA_RECORD_INVALID' });
  await assert.rejects(client.getSchemaBySubjectVersion('ok', 0), { code: 'INVALID_CONFIG' });
  await assert.rejects(client.getLatestSchemaBySubject('ok'), { code: 'KAFKA_RECORD_INVALID' });

  const invalidVersions = clientFor([{}]);
  await assert.rejects(invalidVersions.client.getVersionsById(1), { code: 'KAFKA_RECORD_INVALID' });
  const malformedVersion = clientFor([[null]]);
  await assert.rejects(malformedVersion.client.getVersionsById(1), { code: 'KAFKA_RECORD_INVALID' });
});

test('validates schema subject responses and referenced schema metadata', async () => {
  const invalid = [
    { schema: 1 },
    { schema: 'x', schemaType: 'XML' },
    { schema: 'x', references: {} },
    { schema: 'x', references: [null] },
    { schema: 'x', references: [{ name: '', subject: 's', version: 1 }] },
    { schema: 'x', references: [{ name: 'n', subject: 's', version: 0 }] },
  ];
  for (const value of invalid) {
    const responseClient = clientFor([value]);
    await assert.rejects(responseClient.client.getSchemaById(1), { code: 'KAFKA_RECORD_INVALID' });
  }
  for (const value of [
    null,
    { subject: 's', id: 1.5, version: 1, schema: 'x' },
  ]) {
    const responseClient = clientFor([value]);
    await assert.rejects(responseClient.client.getLatestSchemaBySubject('s'), { code: 'KAFKA_RECORD_INVALID' });
  }
  for (const value of [
    { subject: 'other', id: 1, version: 1, schema: 'x' },
    { subject: 's', id: Number.MAX_SAFE_INTEGER + 1, version: 1, schema: 'x' },
    { subject: 's', id: 1, version: 2, schema: 'x' },
  ]) {
    const responseClient = clientFor([value]);
    await assert.rejects(responseClient.client.getSchemaBySubjectVersion('s', 1), { code: 'KAFKA_RECORD_INVALID' });
  }
});

test('converts Registry HTTP failures to materialization errors', async () => {
  const failing = clientFor([new Response(JSON.stringify({ message: 'registry down' }), { status: 503 })]);
  await assert.rejects(failing.client.getSchemaById(1), { code: 'MATERIALIZATION_FAILED', message: 'registry down' });
  const textFailure = clientFor([new Response('not json', { status: 500 })]);
  await assert.rejects(textFailure.client.getSchemaById(1), { code: 'MATERIALIZATION_FAILED' });
});
