import assert from 'node:assert/strict';
import test from 'node:test';
import { BoundedMap } from '../dist/bounded-map.js';
import { SourceSchemas } from '../dist/schema/source-schemas.js';

test('evicts the least recently used entry and refreshes existing entries', () => {
  assert.throws(() => new BoundedMap(0), RangeError);
  const cache = new BoundedMap(2);
  cache.set('first', 1).set('second', 2);
  assert.equal(cache.get('first'), 1);
  cache.set('third', 3);
  assert.equal(cache.has('second'), false);
  cache.set('first', 4);
  assert.deepEqual(
    [...cache],
    [
      ['third', 3],
      ['first', 4],
    ],
  );
  assert.equal(cache.get('missing'), undefined);
});

test('reloads schemas after the cache evicts them', async () => {
  const loads = [];
  const schema = JSON.stringify({ type: 'record', name: 'Order', fields: [{ name: 'id', type: 'long' }] });
  const registry = {
    async getVersionsById(id) {
      return [{ subject: 'orders-value', version: id }];
    },
    async getSchemaById(id) {
      loads.push(id);
      return { schema, schemaType: 'AVRO' };
    },
  };
  const sources = new SourceSchemas({ kafka: { topic: 'orders' } }, registry);
  const frame = (id) => {
    const bytes = Buffer.alloc(6);
    bytes.writeUInt32BE(id, 1);
    bytes[5] = 2;
    return bytes;
  };
  for (let id = 1; id <= 257; id += 1) {
    assert.equal((await sources.decode(frame(id), 'value', new Map())).value.id, 1n);
  }
  assert.equal((await sources.decode(frame(1), 'value', new Map())).value.id, 1n);
  assert.equal(loads.filter((id) => id === 1).length, 2);
});
