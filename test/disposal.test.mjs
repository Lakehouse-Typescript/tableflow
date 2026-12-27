import assert from 'node:assert/strict';
import { test } from 'node:test';
import { TableflowMaterializer } from 'tableflow';

test('TableflowMaterializer forwards close failures on disposal', async () => {
  const resource = Object.create(TableflowMaterializer.prototype);
  const failure = new Error('Cleanup failed');
  let calls = 0;
  resource.close = async () => {
    calls++;
    throw failure;
  };
  await assert.rejects(resource[Symbol.asyncDispose](), (error) => error === failure);
  assert.equal(calls, 1);
});
