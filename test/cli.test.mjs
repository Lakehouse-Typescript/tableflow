import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtemp, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import test from 'node:test';
import { TableflowMaterializer } from '../dist/materializer.js';

test('runs CLI configuration and reports entrypoint errors', async (t) => {
  const cliPath = resolve('dist/cli.js');
  const originalArgv = process.argv;
  const originalExitCode = process.exitCode;
  const originalWrite = process.stderr.write;
  const originalStdoutWrite = process.stdout.write;
  let stderr = '';
  let stdout = '';
  let cli;
  const directory = await mkdtemp(join(tmpdir(), 'tableflow-cli-'));
  const path = join(directory, 'config.json');
  await writeFile(
    path,
    JSON.stringify({
      kafka: { brokers: ['localhost:9092'], topic: 'orders', groupId: 'cli-test' },
      schemaRegistry: { baseUrl: 'http://registry.test' },
      wireFormat: { value: 'RAW' },
      delta: { location: '/tmp/tableflow-cli-delta', allowLocalFileIO: true },
      table: { namespace: ['kafka'], format: 'DELTA' },
    }),
  );
  const failure = new Error('materializer startup failed', { cause: 'registry detail' });
  t.mock.method(TableflowMaterializer.prototype, 'run', async () => {
    throw failure;
  });
  let finish;
  const emitted = new Promise((resolveOutput) => {
    finish = resolveOutput;
  });
  const config = {
    kafka: { brokers: ['localhost:9092'], topic: 'orders', groupId: 'cli-test' },
    schemaRegistry: { baseUrl: 'http://registry.test' },
    wireFormat: { value: 'RAW' },
    delta: { location: '/tmp/tableflow-cli-delta', allowLocalFileIO: true },
    table: { namespace: ['kafka'], format: 'DELTA' },
  };
  process.argv = [process.execPath, cliPath, '--config', path];
  process.stderr.write = (chunk) => {
    stderr += String(chunk);
    finish();
    return true;
  };
  try {
    process.argv = [process.execPath, join(directory, 'missing-cli-entrypoint')];
    await import(`../dist/cli.js?missing-entrypoint=${Date.now()}`);

    process.argv = [process.execPath, cliPath, '--config', path];
    cli = await import('../dist/cli.js');
    await emitted;
    await new Promise((resolveNext) => setImmediate(resolveNext));
  } finally {
    process.argv = originalArgv;
    process.stderr.write = originalWrite;
    process.stdout.write = originalStdoutWrite;
  }
  assert.match(stderr, /materializer startup failed\nCaused by: registry detail/u);
  assert.equal(process.exitCode, 1);
  process.exitCode = originalExitCode;

  assert.throws(() => cli.configPath([]), /Usage: tableflow --config/u);
  assert.throws(() => cli.configPath(['--config', '']), /Usage: tableflow --config/u);
  assert.equal(cli.configPath(['--config', 'relative.json']), resolve('relative.json'));

  try {
    const signalCounts = [process.listenerCount('SIGINT'), process.listenerCount('SIGTERM')];
    let receivedConfig;
    let receivedSignal;
    await cli.main(['--config', path], {
      createMaterializer(config) {
        receivedConfig = config;
        return {
          run: async ({ signal }) => {
            receivedSignal = signal;
          },
        };
      },
    });
    assert.deepEqual(receivedConfig, config);
    assert.equal(receivedSignal instanceof AbortSignal, true);
    assert.deepEqual([process.listenerCount('SIGINT'), process.listenerCount('SIGTERM')], signalCounts);

    process.stdout.write = (chunk) => {
      stdout += String(chunk);
      return true;
    };
    process.stderr.write = (chunk) => {
      stderr += String(chunk);
      return true;
    };
    try {
      await cli.main(['--config', path], {
        createMaterializer(_parsed, observer) {
          return {
            async run() {
              observer.onEvent({ type: 'started', topic: 'orders', table: 'warehouse/orders' });
              observer.onEvent({
                type: 'skipped',
                topic: 'orders',
                partition: 2,
                offset: 4n,
                error: 'invalid row',
              });
              observer.onEvent({
                type: 'retry',
                topic: 'orders',
                delayMs: 250,
                error: new Error('temporary failure', { cause: 'socket closed' }),
              });
              observer.onEvent({ type: 'stopped', topic: 'orders' });
            },
          };
        },
      });
      assert.match(stdout, /Started Tableflow.*orders.*warehouse\/orders/u);
      assert.match(stdout, /Skipped orders partition 2 offset 4: invalid row/u);
      assert.match(stdout, /Stopped Tableflow for 'orders'/u);
      assert.match(stderr, /Retrying Tableflow[\s\S]*250 ms[\s\S]*temporary failure[\s\S]*socket closed/u);
    } finally {
      process.stdout.write = originalStdoutWrite;
      process.stderr.write = originalWrite;
    }

    const failure = new Error('materializer stopped unexpectedly');
    await assert.rejects(
      cli.main(['--config', path], {
        readConfigFile: async (configPath) => {
          assert.equal(configPath, path);
          return '{"kafka":{}}';
        },
        createMaterializer: () => ({
          run: async () => {
            throw failure;
          },
        }),
      }),
      (error) => error === failure,
    );
    assert.deepEqual([process.listenerCount('SIGINT'), process.listenerCount('SIGTERM')], signalCounts);
    await assert.rejects(
      cli.main(['--config', path], {
        readConfigFile: async () => '{',
        createMaterializer: () => ({ run: async () => {} }),
      }),
      SyntaxError,
    );
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('runs the installed command through its npm symlink', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'tableflow-cli-'));
  try {
    const command = join(directory, 'tableflow');
    await symlink(resolve('dist/cli.js'), command);
    const result = spawnSync(process.execPath, [command], { encoding: 'utf8' });
    assert.equal(result.status, 1);
    assert.match(result.stderr, /Usage: tableflow --config/u);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
