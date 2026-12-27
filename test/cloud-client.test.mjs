import assert from 'node:assert/strict';
import test from 'node:test';
import { TableflowApiError, TableflowCloudClient } from '../dist/cloud-client.js';

const topic = {
  api_version: 'tableflow/v1',
  kind: 'TableflowTopic',
  spec: {
    display_name: 'orders',
    storage: { kind: 'Managed' },
    environment: { id: 'env-1' },
    kafka_cluster: { id: 'lkc-1' },
  },
};
const integration = {
  api_version: 'tableflow/v1',
  kind: 'CatalogIntegration',
  id: 'tci-1',
  spec: {
    display_name: 'glue',
    config: { kind: 'AwsGlue', provider_integration_id: 'cspi-1' },
    environment: { id: 'env-1' },
    kafka_cluster: { id: 'lkc-1' },
  },
};

function jsonResponse(value, status = 200, headers = {}) {
  return new Response(value === undefined ? null : JSON.stringify(value), {
    status,
    headers: { 'content-type': 'application/json', ...headers },
  });
}

function createClient(handler, options = {}) {
  const requests = [];
  const client = new TableflowCloudClient({
    apiKey: 'key',
    apiSecret: 'secret',
    fetch: async (input, init) => {
      requests.push({ url: new URL(input), init });
      return handler(new URL(input), init, requests.length);
    },
    ...options,
  });
  return { client, requests };
}

test('validates credentials and API base URLs', () => {
  assert.throws(() => new TableflowCloudClient({ apiKey: '', apiSecret: 'secret' }), /API key and secret/u);
  assert.throws(() => new TableflowCloudClient({ apiKey: 'key', apiSecret: ' ' }), /API key and secret/u);
  assert.throws(
    () => new TableflowCloudClient({ apiKey: 'key', apiSecret: 'secret', baseUrl: 'ftp://host' }),
    /HTTP or HTTPS/u,
  );
  assert.throws(
    () => new TableflowCloudClient({ apiKey: 'key', apiSecret: 'secret', baseUrl: 'https://user:pass@host' }),
    /must not include credentials/u,
  );
  assert.throws(
    () =>
      new TableflowCloudClient({ apiKey: 'key', apiSecret: 'secret', baseUrl: 'https://host?token=secret' }),
    /must not include credentials/u,
  );
  assert.throws(
    () => new TableflowCloudClient({ apiKey: 'key', apiSecret: 'secret', timeoutMs: 0 }),
    /timeoutMs must be a positive integer/u,
  );
  assert.throws(
    () => new TableflowCloudClient({ apiKey: 'key', apiSecret: 'secret', maxPages: 0 }),
    /maxPages must be a positive integer/u,
  );
  assert.doesNotThrow(() => new TableflowCloudClient({ apiKey: 'key', apiSecret: 'secret' }));
});

test('an unserializable request never starts a timeout or reaches the transport', async (t) => {
  const { client, requests } = createClient(() => jsonResponse(topic));
  const timer = t.mock.method(globalThis, 'setTimeout');
  const cyclic = { ...topic };
  cyclic.self = cyclic;
  await assert.rejects(client.createTopic(cyclic), TypeError);
  assert.equal(timer.mock.callCount(), 0);
  assert.equal(requests.length, 0);
});

test('lists regions with filters and follows pagination links', async () => {
  const { client, requests } = createClient(
    (url, _init, count) => {
      if (count === 1 || count === 2) {
        return jsonResponse({
          api_version: 'tableflow/v1',
          kind: 'RegionList',
          metadata: { next: 'https://api.example.test/tableflow/v1/regions?cloud=AWS&page_token=next-1' },
          data: [{ id: 'r1' }],
        });
      }
      return jsonResponse({
        api_version: 'tableflow/v1',
        kind: 'RegionList',
        metadata: {},
        data: [{ id: 'r2' }],
      });
    },
    { baseUrl: 'https://api.example.test/' },
  );

  const first = await client.listRegions({ cloud: 'AWS', pageSize: 50, pageToken: 'start' });
  assert.equal(first.data[0].id, 'r1');
  assert.equal(requests[0].url.searchParams.get('cloud'), 'AWS');
  assert.equal(requests[0].url.searchParams.get('page_size'), '50');
  assert.equal(requests[0].url.searchParams.get('page_token'), 'start');
  assert.equal(
    requests[0].init.headers.get('authorization'),
    `Basic ${Buffer.from('key:secret').toString('base64')}`,
  );
  assert.equal(requests[0].init.headers.get('accept'), 'application/json');
  assert.deepEqual(await client.listAllRegions({ cloud: 'AWS', pageSize: 10 }), [{ id: 'r1' }, { id: 'r2' }]);
  assert.equal(requests[1].url.searchParams.get('page_token'), null);
  assert.equal(requests[1].url.searchParams.get('page_size'), '10');
  assert.equal(requests[2].url.searchParams.get('page_token'), 'next-1');
  assert.equal(requests[2].url.searchParams.get('page_size'), null);
  assert.equal(requests[2].url.searchParams.get('cloud'), 'AWS');
});

test('lists and manages Tableflow topics with their scoped API parameters', async () => {
  const { client, requests } = createClient((_url, _init, count) => {
    if (count === 5) return new Response(null, { status: 204 });
    if (count === 1)
      return jsonResponse({
        api_version: 'tableflow/v1',
        kind: 'TableflowTopicList',
        metadata: {},
        data: [topic],
      });
    return jsonResponse(topic);
  });
  await client.listTopics({
    environment: 'env-1',
    kafkaCluster: 'lkc-1',
    tableFormats: ['ICEBERG', 'DELTA'],
    pageSize: 3,
  });
  assert.equal(requests[0].url.searchParams.get('environment'), 'env-1');
  assert.equal(requests[0].url.searchParams.get('spec.kafka_cluster'), 'lkc-1');
  assert.deepEqual(requests[0].url.searchParams.getAll('spec.table_formats'), ['ICEBERG', 'DELTA']);
  assert.equal(requests[0].url.searchParams.get('page_size'), '3');

  await client.getTopic({ displayName: 'orders / west', environment: 'env-1', kafkaCluster: 'lkc-1' });
  assert.match(requests[1].url.pathname, /orders%20%2F%20west/u);
  await client.createTopic({ spec: topic.spec });
  assert.equal(requests[2].init.method, 'POST');
  assert.deepEqual(JSON.parse(requests[2].init.body), { spec: topic.spec });
  await client.updateTopic(
    { displayName: 'orders', environment: 'env-1', kafkaCluster: 'lkc-1' },
    { spec: { suspended: false } },
  );
  assert.equal(requests[3].init.method, 'PATCH');
  await client.deleteTopic({ displayName: 'orders', environment: 'env-1', kafkaCluster: 'lkc-1' });
  assert.equal(requests[4].init.method, 'DELETE');
});

test('keeps resource methods and bodies fixed when caller options contain overrides', async () => {
  const { client, requests } = createClient(() => jsonResponse(topic));
  await client.createTopic({ spec: topic.spec }, { method: 'DELETE', body: { unexpected: true } });
  assert.equal(requests[0].init.method, 'POST');
  assert.deepEqual(JSON.parse(requests[0].init.body), { spec: topic.spec });
});

test('collects all topic pages while preserving filters', async () => {
  const { client, requests } = createClient((_url, _init, count) =>
    jsonResponse({
      api_version: 'tableflow/v1',
      kind: 'TableflowTopicList',
      metadata:
        count === 1
          ? {
              next: '/tableflow/v1/tableflow-topics?environment=env-2&spec.kafka_cluster=lkc-2&spec.table_formats=DELTA&page_token=second&sort=updated_at',
            }
          : {},
      data: [{ id: count }],
    }),
  );
  const result = await client.listAllTopics({
    environment: 'env-2',
    kafkaCluster: 'lkc-2',
    tableFormats: ['DELTA'],
    pageSize: 10,
  });
  assert.deepEqual(
    result.map((item) => item.id),
    [1, 2],
  );
  assert.equal(requests[0].url.searchParams.get('page_size'), '10');
  assert.equal(requests[1].url.searchParams.get('environment'), 'env-2');
  assert.equal(requests[1].url.searchParams.get('spec.kafka_cluster'), 'lkc-2');
  assert.equal(requests[1].url.searchParams.get('spec.table_formats'), 'DELTA');
  assert.equal(requests[1].url.searchParams.get('page_token'), 'second');
  assert.equal(requests[1].url.searchParams.get('sort'), 'updated_at');
  assert.equal(requests[1].url.searchParams.get('page_size'), null);
});

test('resolves query-only pagination links against the list endpoint', async () => {
  const { client, requests } = createClient((_url, _init, count) =>
    jsonResponse({
      data: [{ id: count }],
      metadata: count === 1 ? { next: '?page_token=next' } : {},
    }),
  );
  assert.deepEqual(await client.listAllRegions(), [{ id: 1 }, { id: 2 }]);
  assert.equal(requests[1].url.pathname, '/tableflow/v1/regions');
  assert.equal(requests[1].url.searchParams.get('page_token'), 'next');
});

test('preserves caller filters when pagination links contain only a token', async () => {
  const { client, requests } = createClient((_url, _init, count) =>
    jsonResponse({
      data: [{ id: count }],
      metadata: count % 2 === 1 ? { next: '?page_token=next&sort=name' } : {},
    }),
  );
  await client.listAllRegions({ cloud: 'AWS', pageSize: 20 });
  await client.listAllTopics({
    environment: 'env-1',
    kafkaCluster: 'lkc-1',
    tableFormats: ['ICEBERG', 'DELTA'],
  });
  await client.listAllCatalogIntegrations({ environment: 'env-1', kafkaCluster: 'lkc-1' });

  const [, region, , topic, , catalog] = requests.map(({ url }) => url.searchParams);
  assert.equal(region.get('cloud'), 'AWS');
  assert.equal(region.get('page_size'), null);
  assert.equal(topic.get('environment'), 'env-1');
  assert.equal(topic.get('spec.kafka_cluster'), 'lkc-1');
  assert.deepEqual(topic.getAll('spec.table_formats'), ['ICEBERG', 'DELTA']);
  assert.equal(catalog.get('environment'), 'env-1');
  assert.equal(catalog.get('spec.kafka_cluster'), 'lkc-1');
  for (const query of [region, topic, catalog]) {
    assert.equal(query.get('page_token'), 'next');
    assert.equal(query.get('sort'), 'name');
  }
});

test('rejects pagination links that change caller filters', async () => {
  for (const [next, key] of [
    ['?page_token=next&environment=other', 'environment'],
    ['?page_token=next&spec.kafka_cluster=other', 'spec.kafka_cluster'],
    ['?page_token=next&spec.table_formats=DELTA', 'spec.table_formats'],
  ]) {
    const { client, requests } = createClient(() => jsonResponse({ data: [], metadata: { next } }));
    await assert.rejects(
      client.listAllTopics({ environment: 'env-1', kafkaCluster: 'lkc-1', tableFormats: ['ICEBERG'] }),
      new RegExp(`changed the '${key}' filter`, 'u'),
    );
    assert.equal(requests.length, 1);
  }

  const { client } = createClient(() =>
    jsonResponse({ data: [], metadata: { next: '?cloud=GCP&page_token=next' } }),
  );
  await assert.rejects(client.listAllRegions({ cloud: 'AWS' }), /changed the 'cloud' filter/u);
});

test('accepts pagination filters in a different order', async () => {
  const { client, requests } = createClient((_url, _init, count) =>
    jsonResponse({
      data: [],
      metadata:
        count === 1
          ? { next: '?page_token=next&spec.table_formats=DELTA&spec.table_formats=ICEBERG&environment=env-1' }
          : {},
    }),
  );
  await client.listAllTopics({
    environment: 'env-1',
    kafkaCluster: 'lkc-1',
    tableFormats: ['ICEBERG', 'DELTA'],
  });
  assert.deepEqual(requests[1].url.searchParams.getAll('spec.table_formats'), ['DELTA', 'ICEBERG']);
  assert.equal(requests[1].url.searchParams.get('spec.kafka_cluster'), 'lkc-1');
});

test('rejects pagination links that point outside the configured API origin', async () => {
  const { client } = createClient(() =>
    jsonResponse({
      api_version: 'tableflow/v1',
      kind: 'RegionList',
      metadata: { next: 'https://other.example/tableflow/v1/regions?page_token=next' },
      data: [{ id: 'r1' }],
    }),
  );
  await assert.rejects(client.listAllRegions(), /next link must use the configured API origin/u);

  const wrongEndpoint = createClient(() =>
    jsonResponse({
      api_version: 'tableflow/v1',
      kind: 'RegionList',
      metadata: { next: 'https://api.confluent.cloud/tableflow/v1/catalog-integrations?page_token=next' },
      data: [{ id: 'r1' }],
    }),
  );
  await assert.rejects(
    wrongEndpoint.client.listAllRegions(),
    /next link must use the current list endpoint/u,
  );
});

test('lists and manages catalog integrations', async () => {
  const { client, requests } = createClient((_url, init, count) => {
    if (init.method === 'DELETE') return new Response(null, { status: 204 });
    if (count === 1)
      return jsonResponse({
        api_version: 'tableflow/v1',
        kind: 'CatalogIntegrationList',
        metadata: {},
        data: [integration],
      });
    return jsonResponse(integration, count === 3 ? 202 : 200);
  });
  await client.listCatalogIntegrations({
    environment: 'env-1',
    kafkaCluster: 'lkc-1',
    pageSize: 20,
    pageToken: 'p1',
  });
  assert.equal(requests[0].url.searchParams.get('spec.kafka_cluster'), 'lkc-1');
  assert.equal(requests[0].url.searchParams.get('page_token'), 'p1');
  await client.getCatalogIntegration({ id: 'tci 1', environment: 'env-1', kafkaCluster: 'lkc-1' });
  assert.match(requests[1].url.pathname, /tci%201/u);
  await client.createCatalogIntegration({ spec: integration.spec });
  assert.equal(requests[2].init.method, 'POST');
  assert.equal(requests[2].init.headers.get('content-type'), 'application/json');
  await client.updateCatalogIntegration(
    { id: 'tci-1', environment: 'env-1', kafkaCluster: 'lkc-1' },
    { spec: { display_name: 'new' } },
  );
  assert.equal(requests[3].init.method, 'PATCH');
  await client.deleteCatalogIntegration({ id: 'tci-1', environment: 'env-1', kafkaCluster: 'lkc-1' });
  assert.equal(requests[4].init.method, 'DELETE');
});

test('collects catalog integration pages and rejects a repeated pagination link', async () => {
  const { client, requests } = createClient((_url, _init, count) =>
    jsonResponse({
      api_version: 'tableflow/v1',
      kind: 'CatalogIntegrationList',
      metadata:
        count === 1
          ? {
              next: 'https://api.confluent.cloud/tableflow/v1/catalog-integrations?environment=e&spec.kafka_cluster=c&page_token=again',
            }
          : {
              next: 'https://api.confluent.cloud/tableflow/v1/catalog-integrations?environment=e&spec.kafka_cluster=c&page_token=again',
            },
      data: [integration],
    }),
  );
  await assert.rejects(
    client.listAllCatalogIntegrations({ environment: 'e', kafkaCluster: 'c', pageSize: 10 }),
    /repeated pagination link/u,
  );
  assert.equal(requests[0].url.searchParams.get('page_size'), '10');
  assert.equal(requests[1].url.searchParams.get('page_size'), null);
});

test('enforces the configured pagination page limit', async () => {
  const { client, requests } = createClient(
    () =>
      jsonResponse({
        api_version: 'tableflow/v1',
        kind: 'RegionList',
        metadata: { next: 'https://api.confluent.cloud/tableflow/v1/regions?page_token=next' },
        data: [{ id: 'r1' }],
      }),
    { maxPages: 1 },
  );
  await assert.rejects(client.listAllRegions(), /pagination exceeded the 1-page limit/u);
  assert.equal(requests.length, 1);
});

test('times out stalled requests and clears the request timer', async () => {
  const { client, requests } = createClient(
    (_url, init) =>
      new Promise((_resolve, reject) => {
        init.signal.addEventListener('abort', () => reject(init.signal.reason), { once: true });
      }),
    { timeoutMs: 5 },
  );
  await assert.rejects(client.listRegions(), (error) => {
    assert.match(error.message, /request timed out after 5 ms/u);
    assert.equal(error.cause?.name, 'TimeoutError');
    return true;
  });
  assert.equal(requests.length, 1);
});

test('validates pagination and required environment/cluster filters', async () => {
  const { client } = createClient(() => jsonResponse({ data: [] }));
  await assert.rejects(client.listRegions({ pageSize: 101 }), /between 1 and 100/u);
  await assert.rejects(
    client.listTopics({ environment: '', kafkaCluster: 'lkc' }),
    /environment and kafkaCluster/u,
  );
  await assert.rejects(
    client.listCatalogIntegrations({ environment: 'env', kafkaCluster: ' ' }),
    /environment and kafkaCluster/u,
  );
});

test('surfaces Confluent API errors and request/rate-limit headers', async () => {
  const { client } = createClient(() =>
    jsonResponse(
      {
        errors: [
          {
            id: 'e1',
            status: '429',
            code: 'rate_limited',
            title: 'Slow down',
            detail: 'Wait a moment',
            source: { parameter: 'page_size' },
          },
        ],
      },
      429,
      {
        'x-request-id': 'request-1',
        'retry-after': '7',
        'x-ratelimit-limit': '100',
        'x-ratelimit-remaining': '0',
        'x-ratelimit-reset': '11',
      },
    ),
  );
  await assert.rejects(client.listRegions(), (error) => {
    assert.ok(error instanceof TableflowApiError);
    assert.equal(error.status, 429);
    assert.equal(error.message, 'Wait a moment');
    assert.equal(error.errors[0].source.parameter, 'page_size');
    assert.equal(error.requestId, 'request-1');
    assert.equal(error.retryAfter, 7);
    assert.deepEqual(error.rateLimit, { limit: 100, remaining: 0, resetSeconds: 11 });
    return true;
  });
  const noBody = createClient(() => new Response('plain failure', { status: 503 }));
  await assert.rejects(
    noBody.client.listRegions(),
    (error) => error instanceof TableflowApiError && error.message === 'plain failure',
  );

  const fallbackMessages = createClient(() =>
    jsonResponse(
      { errors: [{ title: 'title fallback' }, { message: 'message fallback' }, { code: 'code fallback' }] },
      429,
      {
        'retry-after': 'Definitely Not a Date',
        'x-ratelimit-limit': 'Infinity',
        'x-ratelimit-remaining': '12',
        'x-ratelimit-reset': 'NaN',
      },
    ),
  );
  await assert.rejects(fallbackMessages.client.listRegions(), (error) => {
    assert.equal(error.message, 'title fallback; message fallback; code fallback');
    assert.equal(error.retryAfter, undefined);
    assert.deepEqual(error.rateLimit, { limit: undefined, remaining: 12, resetSeconds: undefined });
    return true;
  });

  const dateRetry = createClient(() =>
    jsonResponse({ errors: [] }, 429, {
      'retry-after': 'Wed, 21 Oct 2015 07:28:00 GMT',
    }),
  );
  await assert.rejects(dateRetry.client.listRegions(), (error) => {
    assert.equal(error.retryAfter, 0);
    return true;
  });

  const emptyBody = createClient(() => new Response(null, { status: 500 }));
  await assert.rejects(
    emptyBody.client.listRegions(),
    (error) =>
      error instanceof TableflowApiError && error.message === 'Confluent Tableflow API returned HTTP 500',
  );

  const invalidIssues = createClient(() => jsonResponse({ errors: 'not-an-array' }, 400));
  await assert.rejects(
    invalidIssues.client.listRegions(),
    (error) => error instanceof TableflowApiError && error.errors.length === 0,
  );
});

test('passes request cancellation and user headers to fetch', async () => {
  const controller = new AbortController();
  const { client, requests } = createClient(() => jsonResponse({ data: [], metadata: {} }), {
    headers: { 'x-tenant': 'analytics' },
  });
  await client.listRegions({}, { signal: controller.signal });
  assert.notStrictEqual(requests[0].init.signal, controller.signal);
  controller.abort(new Error('caller cancelled'));
  assert.equal(requests[0].init.signal.aborted, true);
  assert.equal(requests[0].init.signal.reason.message, 'caller cancelled');
  assert.equal(requests[0].init.headers.get('x-tenant'), 'analytics');
});

test('rejects malformed successful responses and invalid list pages', async () => {
  for (const response of [
    () => new Response('not JSON'),
    () => jsonResponse(null),
    () => jsonResponse([]),
    () => new Response(null, { status: 204 }),
  ]) {
    const { client } = createClient(response);
    await assert.rejects(client.getTopic({ displayName: 'orders', environment: 'e', kafkaCluster: 'c' }), {
      message: /invalid JSON response/u,
    });
  }
  for (const page of [{}, { data: [], metadata: null }, { data: [], metadata: { next: 42 } }]) {
    const { client } = createClient(() => jsonResponse(page));
    await assert.rejects(client.listRegions(), /invalid list response/u);
    await assert.rejects(client.listAllRegions(), /invalid list response/u);
  }
  const { client } = createClient((_url, _init, count) =>
    jsonResponse(count === 1 ? { data: [], metadata: { next: '/tableflow/v1/regions?page=2' } } : {}),
  );
  await assert.rejects(client.listAllRegions(), /invalid list response/u);
});

test('preserves fetch failures when the caller did not cancel the request', async () => {
  const failure = new Error('connection reset');
  const { client } = createClient(() => {
    throw failure;
  });
  await assert.rejects(client.listRegions(), (error) => error === failure);
});

test('all cloud listings validate page size before sending', async () => {
  const { client, requests } = createClient(() => jsonResponse({ data: [], metadata: {} }));
  for (const method of ['listRegions', 'listTopics', 'listCatalogIntegrations']) {
    for (const pageSize of [0, 1.5, 101, NaN, Infinity]) {
      await assert.rejects(client[method]({ environment: 'e', kafkaCluster: 'c', pageSize }), RangeError);
    }
  }
  assert.equal(requests.length, 0);
  for (const method of ['listRegions', 'listTopics', 'listCatalogIntegrations']) {
    for (const pageSize of [1, 100]) {
      await client[method]({ environment: 'e', kafkaCluster: 'c', pageSize });
    }
  }
  assert.equal(requests.length, 6);
});

test('page iterators fetch on demand, preserve scope and stop after a break', async () => {
  const scope = { environment: 'env-1', kafkaCluster: 'lkc-1' };
  for (const kind of ['regionPages', 'topicPages', 'catalogIntegrationPages']) {
    const { client, requests } = createClient((_url, _init, count) =>
      jsonResponse({ metadata: { next: '?page_token=' + count }, data: [{ id: count }] }),
    );
    const pages = client[kind](kind === 'regionPages' ? { cloud: 'AWS' } : scope);
    assert.equal(requests.length, 0);
    for await (const page of pages) {
      assert.deepEqual(page.data, [{ id: requests.length }]);
      if (requests.length === 2) break;
    }
    assert.equal(requests.length, 2);
    const query = requests[1].url.searchParams;
    assert.equal(query.get('page_token'), '1');
    if (kind === 'regionPages') assert.equal(query.get('cloud'), 'AWS');
    else {
      assert.equal(query.get('environment'), scope.environment);
      assert.equal(query.get('spec.kafka_cluster'), scope.kafkaCluster);
    }
    assert.equal((await pages.next()).done, true);
  }
});

test('aborting between pages prevents another request even when the transport ignores the signal', async () => {
  const { client, requests } = createClient(() =>
    jsonResponse({ metadata: { next: '?page_token=n' }, data: [] }),
  );
  const controller = new AbortController();
  const pages = client.regionPages({}, { signal: controller.signal });
  assert.equal((await pages.next()).done, false);
  const reason = new Error('enough pages');
  controller.abort(reason);
  await assert.rejects(pages.next(), (error) => error === reason);
  await assert.rejects(client.listAllRegions({}, { signal: controller.signal }), (error) => error === reason);
  assert.equal(requests.length, 1);
});

test('a late transport response is discarded after cancellation', async () => {
  const controller = new AbortController();
  const reason = new Error('stopped');
  const pending = Promise.withResolvers();
  const discarded = Promise.withResolvers();
  const { client } = createClient(() => pending.promise);
  const request = client.listRegions({}, { signal: controller.signal });
  controller.abort(reason);
  await assert.rejects(request, (error) => error === reason);
  pending.resolve(new Response(new ReadableStream({ cancel: () => discarded.resolve() })));
  await discarded.promise;
});

test('a stalled response releases its reader even when transport cancellation hangs', async () => {
  const controller = new AbortController();
  const reason = new Error('enough');
  const reading = Promise.withResolvers();
  let cancelled;
  const body = new ReadableStream(
    {
      pull() {
        reading.resolve();
      },
      cancel(error) {
        cancelled = error;
        return new Promise(() => {});
      },
    },
    { highWaterMark: 0 },
  );
  const { client } = createClient(() => new Response(body));
  const pending = client.listRegions({}, { signal: controller.signal });
  await reading.promise;
  controller.abort(reason);
  await assert.rejects(pending, (error) => error === reason);
  assert.equal(cancelled, reason);
  assert.equal(body.locked, false);
});

test('split UTF-8 remains intact in a streamed page', async () => {
  const page = { metadata: {}, data: [{ id: 'Zürich 東京' }] };
  const body = new ReadableStream({
    start(controller) {
      for (const byte of new TextEncoder().encode(JSON.stringify(page)))
        controller.enqueue(Uint8Array.of(byte));
      controller.close();
    },
  });
  const { client } = createClient(() => new Response(body));
  assert.deepEqual(await client.listRegions(), page);
  assert.equal(body.locked, false);
});

test('pagination snapshots its scope, signal and continuation before yielding control', async () => {
  const scope = { environment: 'e', kafkaCluster: 'k', tableFormats: ['DELTA'], pageSize: 5 };
  const options = { signal: new AbortController().signal };
  const { client, requests } = createClient((_url, _init, count) =>
    jsonResponse({ data: [], metadata: count === 1 ? { next: '?page_token=two' } : {} }),
  );
  const pages = client.topicPages(scope, options);
  scope.environment = 'changed';
  scope.pageSize = 9;
  scope.tableFormats.push('ICEBERG');
  options.signal = AbortSignal.abort();
  const { value } = await pages.next();
  delete value.metadata.next;
  assert.equal((await pages.next()).done, false);
  assert.equal((await pages.next()).done, true);
  assert.equal(requests[0].url.searchParams.get('page_size'), '5');
  for (const { url } of requests) {
    assert.equal(url.searchParams.get('environment'), 'e');
    assert.deepEqual(url.searchParams.getAll('spec.table_formats'), ['DELTA']);
  }
});

test('pagination detects a reordered link back to the first page before refetching', async () => {
  const { client, requests } = createClient(() =>
    jsonResponse({ data: [], metadata: { next: '?page_size=5&cloud=AWS#alias' } }),
  );
  await assert.rejects(client.listAllRegions({ cloud: 'AWS', pageSize: 5 }), /repeated pagination link/u);
  assert.equal(requests.length, 1);
});

test('the caller’s reason takes priority when cancellation coincides with a page limit', async () => {
  const { client } = createClient(() => jsonResponse({ data: [], metadata: { next: '?page_token=2' } }), {
    maxPages: 1,
  });
  const controller = new AbortController();
  const pages = client.regionPages({}, { signal: controller.signal });
  await pages.next();
  const reason = new Error('stopped at one');
  controller.abort(reason);
  await assert.rejects(pages.next(), (error) => error === reason);
});
