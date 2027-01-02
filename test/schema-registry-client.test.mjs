import assert from 'node:assert/strict';
import test from 'node:test';
import {
  SchemaRegistryClient,
  SchemaRegistrySchemaNotFoundError,
} from '../dist/confluent/schema-registry-client.js';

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

test('distinguishes a missing schema ID from other 404 responses', async () => {
  const { client } = clientFor(
    [
      response({ error_code: 40403, message: 'Schema not found' }, 404),
      response({ error_code: 40401, message: 'Subject not found' }, 404),
      response('Proxy not found', 404),
    ],
    { maxRetries: 0 },
  );
  await assert.rejects(
    client.getVersionsById(99),
    (error) => error instanceof SchemaRegistrySchemaNotFoundError && error.status === 404,
  );
  for (let index = 0; index < 2; index += 1) {
    await assert.rejects(
      client.getSchemaById(99),
      (error) =>
        error.code === 'SCHEMA_REGISTRY_NOT_FOUND' && !(error instanceof SchemaRegistrySchemaNotFoundError),
    );
  }
});

test('checks a candidate against a subject version', async () => {
  const { client, requests } = clientFor([{ is_compatible: false }, { is_compatible: 'yes' }]);
  const schema = { schema: '{"type":"string"}', schemaType: 'JSON', id: 9, version: 2, subject: 'orders' };
  assert.equal(await client.checkCompatibility('orders/value', 1, schema), false);
  assert.equal(requests[0].url.pathname, '/compatibility/subjects/orders%2Fvalue/versions/1');
  assert.equal(requests[0].init.method, 'POST');
  assert.deepEqual(JSON.parse(requests[0].init.body), { schema: schema.schema, schemaType: 'JSON' });
  await assert.rejects(client.checkCompatibility('orders', 1, schema), { code: 'SCHEMA_REGISTRY_INVALID' });
  await assert.rejects(client.checkCompatibility('orders', 0, schema), { code: 'INVALID_CONFIG' });
});

test('validates client credentials and returns Schema Registry schemas', async () => {
  assert.throws(() => new SchemaRegistryClient({ baseUrl: ' ' }), { code: 'INVALID_CONFIG' });
  assert.throws(
    () =>
      new SchemaRegistryClient({
        baseUrl: 'http://registry',
        basicAuth: { username: 'u', password: 'p' },
        bearerToken: 'token',
      }),
    { code: 'INVALID_CONFIG' },
  );
  const { client, requests } = clientFor(
    [
      {
        schema: '{"type":"record"}',
        schemaType: 'AVRO',
        references: [{ name: 'shared.proto', subject: 'common', version: 1 }],
      },
      [
        { subject: 'orders-value', version: 3 },
        { subject: 'other', version: 4 },
      ],
      { schema: '{"type":"object"}', schemaType: 'JSON', id: 17, subject: 'orders-value', version: 5 },
      {
        schema: 'syntax = "proto3";',
        schemaType: 'PROTOBUF',
        id: 17,
        subject: 'orders/value',
        version: 6,
        references: [],
      },
    ],
    {
      baseUrl: 'http://registry.test/',
      basicAuth: { username: 'key', password: 'secret' },
      headers: { 'X-tenant': 'warehouse' },
    },
  );
  assert.deepEqual(await client.getSchemaById(17), {
    schema: '{"type":"record"}',
    schemaType: 'AVRO',
    references: [{ name: 'shared.proto', subject: 'common', version: 1 }],
  });
  assert.deepEqual(await client.getVersionsById(17), [
    { subject: 'orders-value', version: 3 },
    { subject: 'other', version: 4 },
  ]);
  assert.deepEqual(await client.getLatestSchemaBySubject('orders-value'), {
    schema: '{"type":"object"}',
    schemaType: 'JSON',
    id: 17,
    subject: 'orders-value',
    version: 5,
  });
  assert.deepEqual(await client.getSchemaBySubjectVersion('orders/value', 6), {
    schema: 'syntax = "proto3";',
    schemaType: 'PROTOBUF',
    references: [],
    id: 17,
    subject: 'orders/value',
    version: 6,
  });
  assert.equal(requests[0].url.href, 'http://registry.test/schemas/ids/17');
  assert.equal(
    requests[0].init.headers.Authorization,
    `Basic ${Buffer.from('key:secret').toString('base64')}`,
  );
  assert.equal(requests[0].init.headers['X-tenant'], 'warehouse');
  assert.equal(requests[3].url.pathname, '/subjects/orders%2Fvalue/versions/6');
});

test('supports bearer auth and validates request IDs, versions, and response collection shapes', async () => {
  const { client, requests } = clientFor(
    [[{ subject: 'ok', version: 1 }], { schema: 'x', id: 1.5, subject: 'ok', version: 1 }],
    { bearerToken: 'token' },
  );
  assert.equal((await client.getVersionsById(0)).length, 1);
  assert.equal(requests[0].init.headers.Authorization, 'Bearer token');
  await assert.rejects(client.getVersionsById(-1), { code: 'KAFKA_RECORD_INVALID' });
  await assert.rejects(client.getSchemaBySubjectVersion('ok', 0), { code: 'INVALID_CONFIG' });
  await assert.rejects(client.getLatestSchemaBySubject('ok'), { code: 'SCHEMA_REGISTRY_INVALID' });

  const invalidVersions = clientFor([{}]);
  await assert.rejects(invalidVersions.client.getVersionsById(1), { code: 'SCHEMA_REGISTRY_INVALID' });
  const malformedVersion = clientFor([[null]]);
  await assert.rejects(malformedVersion.client.getVersionsById(1), { code: 'SCHEMA_REGISTRY_INVALID' });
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
    await assert.rejects(responseClient.client.getSchemaById(1), { code: 'SCHEMA_REGISTRY_INVALID' });
  }
  for (const value of [null, { subject: 's', id: 1.5, version: 1, schema: 'x' }]) {
    const responseClient = clientFor([value]);
    await assert.rejects(responseClient.client.getLatestSchemaBySubject('s'), {
      code: 'SCHEMA_REGISTRY_INVALID',
    });
  }
  for (const value of [
    { subject: 'other', id: 1, version: 1, schema: 'x' },
    { subject: 's', id: Number.MAX_SAFE_INTEGER + 1, version: 1, schema: 'x' },
    { subject: 's', id: 1, version: 2, schema: 'x' },
  ]) {
    const responseClient = clientFor([value]);
    await assert.rejects(responseClient.client.getSchemaBySubjectVersion('s', 1), {
      code: 'SCHEMA_REGISTRY_INVALID',
    });
  }
});

test('converts Registry HTTP failures to materialization errors', async () => {
  const failing = clientFor([new Response(JSON.stringify({ message: 'registry down' }), { status: 503 })], {
    maxRetries: 0,
  });
  await assert.rejects(failing.client.getSchemaById(1), {
    code: 'MATERIALIZATION_FAILED',
    message: 'registry down',
  });
  const textFailure = clientFor([new Response('not json', { status: 500 })], { maxRetries: 0 });
  await assert.rejects(textFailure.client.getSchemaById(1), { code: 'MATERIALIZATION_FAILED' });
});

test('validates URL, authentication, timeout, retry, and cache options', () => {
  for (const options of [
    { baseUrl: 'not a url' },
    { baseUrl: 'ftp://registry.test' },
    { baseUrl: 'http://user:pass@registry.test' },
    { baseUrl: 'http://registry.test?tenant=one' },
    { baseUrl: 'http://registry.test#fragment' },
    { baseUrl: 'http://registry.test', basicAuth: { username: '', password: 'p' } },
    { baseUrl: 'http://registry.test', basicAuth: { username: 'u', password: 1 } },
    { baseUrl: 'http://registry.test', bearerToken: ' ' },
    { baseUrl: 'http://registry.test', timeoutMs: 0 },
    { baseUrl: 'http://registry.test', timeoutMs: 1.5 },
    { baseUrl: 'http://registry.test', maxRetries: -1 },
    { baseUrl: 'http://registry.test', maxRetries: 11 },
    { baseUrl: 'http://registry.test', latestSchemaCacheMs: -1 },
  ]) {
    assert.throws(() => new SchemaRegistryClient(options), { code: 'INVALID_CONFIG' });
  }
});

test('sorts versions by subject and validates every returned version', async () => {
  const { client, requests } = clientFor([
    [3, 1, 2],
    [1, 0],
  ]);
  assert.deepEqual(await client.getVersionsBySubject('sales/orders'), [1, 2, 3]);
  assert.equal(requests[0].url.pathname, '/subjects/sales%2Forders/versions');
  await assert.rejects(client.getVersionsBySubject('sales'), { code: 'SCHEMA_REGISTRY_INVALID' });

  for (const value of [null, {}, [1, -1], [1, 1.5], ['1']]) {
    const invalid = clientFor([value]);
    await assert.rejects(invalid.client.getVersionsBySubject('sales'), { code: 'SCHEMA_REGISTRY_INVALID' });
  }
  for (const value of [
    [{ subject: '', version: 1 }],
    [{ subject: 'orders', version: 0 }],
    [{ subject: 'orders', version: Number.MAX_SAFE_INTEGER + 1 }],
    [false],
  ]) {
    const invalid = clientFor([value]);
    await assert.rejects(invalid.client.getVersionsById(5), { code: 'SCHEMA_REGISTRY_INVALID' });
  }
  await assert.rejects(client.getSchemaById(Number.MAX_SAFE_INTEGER + 1), { code: 'KAFKA_RECORD_INVALID' });
});

test('validates all latest and subject-version response fields', async () => {
  for (const value of [
    null,
    [],
    { subject: 's', id: -1, version: 1, schema: 'x' },
    { subject: 'other', id: 1, version: 1, schema: 'x' },
    { subject: 's', id: 1, version: 0, schema: 'x' },
    { subject: 's', id: 1, version: 1, schema: 5 },
  ]) {
    const invalid = clientFor([value]);
    await assert.rejects(invalid.client.getLatestSchemaBySubject('s'), { code: 'SCHEMA_REGISTRY_INVALID' });
  }
  for (const value of [
    null,
    [],
    { subject: 's', id: -1, version: 1, schema: 'x' },
    { subject: 's', id: 1, version: 2, schema: 'x' },
    { subject: 's', id: 1, version: 1, schemaType: 'JSON' },
  ]) {
    const invalid = clientFor([value]);
    await assert.rejects(invalid.client.getSchemaBySubjectVersion('s', 1), {
      code: 'SCHEMA_REGISTRY_INVALID',
    });
  }
  for (const value of [null, [], 5]) {
    const invalid = clientFor([value]);
    await assert.rejects(invalid.client.getSchemaById(1), { code: 'SCHEMA_REGISTRY_INVALID' });
  }
});

test('caches latest subject schemas until expiry and still honors abort signals', async () => {
  const { client, requests } = clientFor(
    [
      { schema: 'first', id: 1, subject: 's', version: 1 },
      { schema: 'second', id: 2, subject: 's', version: 2 },
    ],
    { latestSchemaCacheMs: 20 },
  );
  const first = await client.getLatestSchemaBySubject('s');
  assert.strictEqual(await client.getLatestSchemaBySubject('s'), first);
  assert.equal(requests.length, 1);
  await new Promise((resolve) => setTimeout(resolve, 25));
  assert.equal((await client.getLatestSchemaBySubject('s')).schema, 'second');
  assert.equal(requests.length, 2);

  const controller = new AbortController();
  controller.abort(new Error('cancelled'));
  await assert.rejects(client.getLatestSchemaBySubject('s', controller.signal), /cancelled/u);
  assert.equal(requests.length, 2);
});

test('retries fetch and HTTP failures with supported Retry-After formats', async () => {
  let networkCalls = 0;
  const networkRetry = new SchemaRegistryClient({
    baseUrl: 'http://registry.test',
    maxRetries: 1,
    fetch: async () => {
      networkCalls += 1;
      if (networkCalls === 1) throw new Error('transient connection');
      return response({ schema: 'recovered' });
    },
  });
  assert.deepEqual(await networkRetry.getSchemaById(1), { schema: 'recovered' });
  assert.equal(networkCalls, 2);

  for (const retryAfter of ['0', new Date(Date.now() - 1_000).toUTCString(), 'invalid']) {
    let httpCalls = 0;
    const httpRetry = new SchemaRegistryClient({
      baseUrl: 'http://registry.test',
      maxRetries: 1,
      fetch: async () => {
        httpCalls += 1;
        if (httpCalls === 1) {
          return new Response(JSON.stringify({ message: 'retry' }), {
            status: 429,
            headers: { 'content-type': 'application/json', 'retry-after': retryAfter },
          });
        }
        return response({ schema: 'recovered' });
      },
    });
    assert.deepEqual(await httpRetry.getSchemaById(1), { schema: 'recovered' });
    assert.equal(httpCalls, 2);
  }

  const missing = clientFor([new Response('missing', { status: 404 })], { maxRetries: 0 });
  await assert.rejects(missing.client.getSchemaById(1), (error) => {
    assert.equal(error.code, 'SCHEMA_REGISTRY_NOT_FOUND');
    assert.equal(error.status, 404);
    assert.equal(error.url, 'http://registry.test/schemas/ids/1');
    assert.equal(error.retryable, false);
    assert.match(error.message, /HTTP 404/u);
    return true;
  });
  const noMessage = clientFor([new Response('{}', { status: 400 })], { maxRetries: 0 });
  await assert.rejects(noMessage.client.getSchemaById(1), {
    code: 'MATERIALIZATION_FAILED',
    message: /HTTP 400/u,
  });
  const unavailable = clientFor([new Response('down', { status: 503 })], { maxRetries: 0 });
  await assert.rejects(unavailable.client.getSchemaById(1), (error) => {
    assert.equal(error.status, 503);
    assert.equal(error.retryable, true);
    assert.equal(error.url, 'http://registry.test/schemas/ids/1');
    return true;
  });
});

test('reports exhausted fetch and response reads while preserving abort reasons', async () => {
  const networkError = new Error('offline');
  const offline = new SchemaRegistryClient({
    baseUrl: 'http://registry.test',
    maxRetries: 0,
    fetch: async () => {
      throw networkError;
    },
  });
  await assert.rejects(
    offline.getSchemaById(1),
    (error) =>
      error.code === 'MATERIALIZATION_FAILED' &&
      error.cause === networkError &&
      error.retryable === true &&
      error.url === 'http://registry.test/schemas/ids/1' &&
      /after 1 attempts/u.test(error.message),
  );

  const readFailureResponse = new Response('ignored');
  Object.defineProperty(readFailureResponse, 'text', {
    value: async () => {
      throw new Error('stream failed');
    },
  });
  const readFailure = new SchemaRegistryClient({
    baseUrl: 'http://registry.test',
    maxRetries: 0,
    fetch: async () => readFailureResponse,
  });
  await assert.rejects(readFailure.getSchemaById(1), {
    code: 'MATERIALIZATION_FAILED',
    message: /response failed/u,
  });

  let readAttempts = 0;
  const readRetry = new SchemaRegistryClient({
    baseUrl: 'http://registry.test',
    maxRetries: 1,
    fetch: async () => {
      readAttempts += 1;
      if (readAttempts === 1) {
        const result = new Response('ignored');
        Object.defineProperty(result, 'text', {
          value: async () => {
            throw new Error('transient read');
          },
        });
        return result;
      }
      return response({ schema: 'recovered' });
    },
  });
  assert.deepEqual(await readRetry.getSchemaById(1), { schema: 'recovered' });
  assert.equal(readAttempts, 2);

  const controller = new AbortController();
  const reason = new Error('caller cancelled');
  const aborted = new SchemaRegistryClient({
    baseUrl: 'http://registry.test',
    maxRetries: 2,
    fetch: async () => {
      controller.abort(reason);
      throw new Error('fetch aborted');
    },
  });
  await assert.rejects(aborted.getSchemaById(1, controller.signal), (error) => error === reason);

  const readController = new AbortController();
  const abortedRead = new SchemaRegistryClient({
    baseUrl: 'http://registry.test',
    maxRetries: 2,
    fetch: async () => {
      const result = new Response('ignored');
      Object.defineProperty(result, 'text', {
        value: async () => {
          readController.abort(reason);
          throw new Error('read aborted');
        },
      });
      return result;
    },
  });
  await assert.rejects(abortedRead.getSchemaById(1, readController.signal), (error) => error === reason);
});

test('registry cancellation preserves an explicit null reason across transport failure', async () => {
  const controller = new AbortController();
  const client = new SchemaRegistryClient({
    baseUrl: 'http://registry.test',
    fetch: async () => {
      controller.abort(null);
      throw new Error('transport stopped');
    },
  });
  await assert.rejects(client.getSchemaById(1, controller.signal), error => error === null);
});
