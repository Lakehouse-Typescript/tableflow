import assert from 'node:assert/strict';
import { test } from 'node:test';
import { TableflowError, isTableflowError } from 'tableflow/errors';
import { isTableflowError as fromRoot } from 'tableflow';

test('isTableflowError matches the public class and code', () => {
  assert.equal(fromRoot, isTableflowError);
  const error = new TableflowError('SCHEMA_UNSUPPORTED', 'Unknown type');
  assert.ok(isTableflowError(error));
  assert.ok(isTableflowError(error, 'SCHEMA_UNSUPPORTED'));
  assert.ok(isTableflowError(error, 'different', 'SCHEMA_UNSUPPORTED'));
  assert.equal(isTableflowError(error, 'different'), false);
  assert.equal(isTableflowError({ code: 'SCHEMA_UNSUPPORTED' }), false);
  assert.equal(isTableflowError(null), false);
});
