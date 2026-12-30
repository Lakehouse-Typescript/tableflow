import assert from 'node:assert/strict';
import test from 'node:test';
import { SourceSchemas } from '../dist/schema/source-schemas.js';

const schema = JSON.stringify({
  type: 'record',
  name: 'Order',
  fields: [{ name: 'id', type: 'long' }],
});

function frame(id, datum = 2) {
  const bytes = Buffer.alloc(6);
  bytes.writeUInt32BE(id, 1);
  bytes[5] = datum;
  return bytes;
}

test('decodes cached framed schemas synchronously and reloads on a miss', async () => {
  const requests = [];
  const registry = {
    async getVersionsById(id) {
      requests.push(['version', id]);
      return [{ subject: 'orders-value', version: id }];
    },
    async getSchemaById(id) {
      requests.push(['schema', id]);
      return { schema, schemaType: 'AVRO' };
    },
  };
  const sources = new SourceSchemas({ kafka: { topic: 'orders' } }, registry);
  const latest = new Map();
  const first = sources.decodeAvailable(frame(1), 'value', latest);
  assert(first instanceof Promise);
  assert.equal((await first).value.id, 1n);
  const cached = sources.decodeAvailable(frame(1, 4), 'value', latest);
  assert(!(cached instanceof Promise));
  assert.equal(cached.value.id, 2n);
  assert.deepEqual(requests, [
    ['version', 1],
    ['schema', 1],
  ]);
  assert.equal((await sources.decodeAvailable(frame(2), 'value', latest)).version, 2);
  assert.deepEqual(requests.slice(2), [
    ['version', 2],
    ['schema', 2],
  ]);
});

test('uses cached raw and inline schemas without changing validation', async () => {
  const raw = new SourceSchemas(
    {
      kafka: { topic: 'orders' },
      wireFormat: { value: 'RAW' },
    },
    {},
  );
  const latest = new Map([['orders-value', { id: 7, version: 3, schema, schemaType: 'AVRO' }]]);
  assert.equal((await raw.decodeAvailable(Buffer.from([2]), 'value', latest)).value.id, 1n);
  const cached = raw.decodeAvailable(Buffer.from([4]), 'value', latest);
  assert(!(cached instanceof Promise));
  assert.equal(cached.value.id, 2n);
  assert.equal(raw.tryDecodeAvailable(Buffer.from('plain'), 'key', latest), undefined);

  const inline = new SourceSchemas(
    {
      kafka: { topic: 'orders' },
      sourceSchemas: {
        value: {
          type: 'JSON',
          schema: {
            type: 'object',
            properties: { id: { type: 'integer' } },
            required: ['id'],
          },
        },
      },
    },
    undefined,
  );
  assert.equal(inline.decodeAvailable(Buffer.from('{"id":1}'), 'value', latest).value.id, 1);
  assert.throws(() => inline.decodeAvailable(Buffer.from('{"id":"bad"}'), 'value', latest), {
    code: 'KAFKA_RECORD_INVALID',
  });
  await assert.rejects(inline.decode(Buffer.from('{"id":"bad"}'), 'value', latest), {
    code: 'KAFKA_RECORD_INVALID',
  });
});
