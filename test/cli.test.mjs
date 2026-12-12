import assert from 'node:assert/strict';
import test from 'node:test';
import { configPath, main } from '../dist/cli.js';
import { TableflowMaterializer } from '../dist/materializer.js';

test('parses the config argument as an absolute path', () => {
  assert.equal(configPath(['--config', 'tableflow.json']), `${process.cwd()}/tableflow.json`);
  assert.throws(() => configPath([]), /Usage: tableflow/u);
  assert.throws(() => configPath(['--config']), /Usage: tableflow/u);
});

test('loads the requested config, runs the worker, and aborts on process signals', async () => {
  const listeners = {
    int: process.listenerCount('SIGINT'),
    term: process.listenerCount('SIGTERM'),
  };
  let receivedConfig;
  let receivedSignal;
  await main(['--config', './worker.json'], {
    readConfigFile: async (path) => {
      assert.equal(path, `${process.cwd()}/worker.json`);
      return JSON.stringify({ kafka: { topic: 'orders' } });
    },
    createMaterializer: (config) => {
      receivedConfig = config;
      return {
        run: async ({ signal }) => {
          receivedSignal = signal;
          process.emit('SIGTERM');
          assert.equal(signal.aborted, true);
        },
      };
    },
  });
  assert.deepEqual(receivedConfig, { kafka: { topic: 'orders' } });
  assert.ok(receivedSignal.aborted);
  assert.equal(process.listenerCount('SIGINT'), listeners.int);
  assert.equal(process.listenerCount('SIGTERM'), listeners.term);
});

test('constructs the default materializer when no factory is injected', async (t) => {
  let receivedSignal;
  t.mock.method(TableflowMaterializer.prototype, 'run', async function ({ signal }) {
    receivedSignal = signal;
  });
  await main(['--config', 'worker.json'], {
    readConfigFile: async () => JSON.stringify({
      kafka: { brokers: ['localhost:9092'], topic: 'orders', groupId: 'cli-test' },
      schemaRegistry: { baseUrl: 'http://registry.test' },
      table: { namespace: ['kafka'], format: 'DELTA' },
      delta: { location: '/warehouse/orders', allowLocalFileIO: true },
    }),
  });
  assert.ok(receivedSignal instanceof AbortSignal);
});

test('propagates file, JSON, and worker failures while removing signal handlers', async () => {
  await assert.rejects(main(['--config', 'missing.json'], {
    readConfigFile: async () => { throw new Error('read failed'); },
  }), /read failed/u);
  await assert.rejects(main(['--config', 'bad.json'], {
    readConfigFile: async () => '{',
  }), SyntaxError);
  const initial = process.listenerCount('SIGINT');
  await assert.rejects(main(['--config', 'worker.json'], {
    readConfigFile: async () => '{}',
    createMaterializer: () => ({ run: async () => { throw 'worker failed'; } }),
  }), (error) => error === 'worker failed');
  assert.equal(process.listenerCount('SIGINT'), initial);
});
