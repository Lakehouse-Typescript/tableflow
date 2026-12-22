import assert from 'node:assert/strict';
import test from 'node:test';
import { getTableflowErrorCode, TableflowError } from '../dist/index.js';
import { getTableflowErrorCode as fromErrors } from '../dist/error-catalog.js';

test('reads recognized Tableflow codes from errors and other bundles', () => {
  const error = new TableflowError('INVALID_CONFIG', 'Invalid configuration');
  assert.equal(getTableflowErrorCode(error), 'INVALID_CONFIG');
  assert.equal(getTableflowErrorCode({ code: 'SCHEMA_UNSUPPORTED' }), 'SCHEMA_UNSUPPORTED');
  assert.equal(fromErrors, getTableflowErrorCode);
  assert.equal(getTableflowErrorCode({ code: 'ECONNRESET' }), undefined);
  assert.equal(getTableflowErrorCode(null), undefined);
  assert.equal(
    getTableflowErrorCode(
      new Proxy(
        {},
        {
          getOwnPropertyDescriptor() {
            throw new Error();
          },
        },
      ),
    ),
    undefined,
  );
});
