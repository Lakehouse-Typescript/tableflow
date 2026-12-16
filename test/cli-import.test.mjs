import assert from 'node:assert/strict';
import { join } from 'node:path';
import test from 'node:test';

test('imports the CLI when the process entrypoint does not exist', async () => {
  const argv = process.argv;
  try {
    process.argv = [process.execPath, join(process.cwd(), 'missing-tableflow-entrypoint')];
    const { configPath } = await import('../dist/cli.js');
    assert.throws(() => configPath([]), /Usage: tableflow --config/u);
  } finally {
    process.argv = argv;
  }
});
