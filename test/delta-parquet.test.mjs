import assert from 'node:assert/strict';
import test from 'node:test';
import { defineSchema } from 'iceberg-typescript';
import { encodeParquet } from 'iceberg-typescript/parquet';
import { deltaParquetByName } from '../dist/delta/delta-parquet.js';

function ranges(bytes) {
  return {
    size: bytes.length,
    async read(offset, length) {
      return bytes.subarray(offset, offset + length);
    },
  };
}

test('the Delta read view matches a name-only Parquet file byte for byte', async () => {
  // Cross the compact list and integer boundaries, and the initial footer window.
  for (const count of [1, 13, 14, 80, 150]) {
    const columns = Array.from({ length: count }, (_, i) => ({
      name: 'line.' + i + '.数量',
      type: 'string',
      required: false,
    }));
    const schema = defineSchema(columns);
    const rows = [Object.fromEntries(columns.map(({ name }, i) => [name, 'value' + i]))];
    const bytes = Buffer.from(encodeParquet(schema, rows));
    const original = Buffer.from(bytes);
    const expected = Buffer.from(encodeParquet({ ...schema, fields: columns }, rows));
    const file = await deltaParquetByName(ranges(bytes));
    assert.equal(file.size, expected.length);
    assert.deepEqual(Buffer.from(await file.read(0, file.size)), expected);
    for (let offset = 0; offset < file.size; offset += 375) {
      const length = Math.min(375, file.size - offset);
      assert.deepEqual(
        Buffer.from(await file.read(offset, length)),
        expected.subarray(offset, offset + length),
      );
    }
    assert.deepEqual(bytes, original);
    const unchanged = await deltaParquetByName(ranges(expected));
    assert.deepEqual(Buffer.from(await unchanged.read(0, unchanged.size)), expected);
  }
});

test('invalid schema metadata and short range reads fail before decoding rows', async () => {
  const schema = defineSchema([{ name: 'label', type: 'string', required: true }]);
  const bytes = Buffer.from(encodeParquet(schema, [{ label: 'example' }]));
  const start = bytes.length - 8 - bytes.readUInt32LE(bytes.length - 8);
  const invalidName = Buffer.from(bytes);
  const at = invalidName.indexOf('label', start);
  assert.ok(at >= start);
  invalidName[at] = 255;
  await assert.rejects(deltaParquetByName(ranges(invalidName)), TypeError);
  const invalidLength = Buffer.from(bytes);
  invalidLength.writeUInt32LE(0xffffffff, invalidLength.length - 8);
  await assert.rejects(deltaParquetByName(ranges(invalidLength)), /invalid footer/u);
  await assert.rejects(deltaParquetByName(ranges(bytes.subarray(0, 10))), /missing footer/u);
  await assert.rejects(
    deltaParquetByName({ size: bytes.length, read: async () => bytes.subarray(1) }),
    /truncated range/u,
  );
  const malformed = Buffer.from(bytes);
  malformed.fill(255, start, start + 7);
  await assert.rejects(deltaParquetByName(ranges(malformed)), /Invalid Delta Parquet schema/u);
});

test('a cached Delta footer still honors cancellation', async () => {
  const schema = defineSchema([{ name: 'n', type: 'int', required: true }]);
  const bytes = encodeParquet(schema, [{ n: 1 }]);
  const controller = new AbortController();
  const view = await deltaParquetByName(ranges(bytes), controller.signal);
  controller.abort();
  await assert.rejects(view.read(0, 4), { name: 'AbortError' });
  await assert.rejects(deltaParquetByName(ranges(bytes), controller.signal), { name: 'AbortError' });
});
