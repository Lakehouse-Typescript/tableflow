import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import test from 'node:test';

test('CommonJS and ESM consumers share Tableflow classes', async () => {
  const require = createRequire(import.meta.url);
  const common = require('tableflow');
  const esm = await import('tableflow');
  assert.equal(typeof common.TableflowMaterializer, 'function');
  assert.equal(common.TableflowMaterializer, esm.TableflowMaterializer);
  assert.equal(common.TableflowError, esm.TableflowError);
});
