import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtemp, rm, symlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import test from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';

test('runs the executable entrypoint and reports startup failures', async () => {
  const entry = fileURLToPath(new URL('../dist/cli.js', import.meta.url));
  const entryUrl = pathToFileURL(entry);
  const previousArgv = process.argv;
  const previousExitCode = process.exitCode;
  const previousWrite = process.stderr.write;
  let output = '';
  let finish;
  const emitted = new Promise((resolveOutput) => { finish = resolveOutput; });
  process.argv = [process.execPath, entry, '--config', '/path/that/does/not/exist.json'];
  process.stderr.write = (chunk, ...args) => {
    output += String(chunk);
    finish();
    return previousWrite.call(process.stderr, '', ...args);
  };
  try {
    assert.equal(pathToFileURL(resolve(process.argv[1])).href, entryUrl.href);
    await import(entryUrl.href);
    await emitted;
    await new Promise((resolveOutput) => setImmediate(resolveOutput));
    assert.match(output, /ENOENT/u);
    assert.equal(process.exitCode, 1);
  } finally {
    process.argv = previousArgv;
    process.exitCode = previousExitCode;
    process.stderr.write = previousWrite;
  }
});

test('runs the installed command through its npm symlink', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'tableflow-cli-'));
  try {
    const entry = fileURLToPath(new URL('../dist/cli.js', import.meta.url));
    const command = join(directory, 'tableflow');
    await symlink(entry, command);
    const result = spawnSync(process.execPath, [command], { encoding: 'utf8' });
    assert.equal(result.status, 1);
    assert.match(result.stderr, /Usage: tableflow --config/u);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('allows importing the CLI when argv does not name an existing file', async () => {
  const previousArgv = process.argv;
  process.argv = [process.execPath, join(tmpdir(), 'missing-tableflow-command')];
  try {
    const entry = new URL('../dist/cli.js?unrelated-argv', import.meta.url);
    await import(entry.href);
  } finally {
    process.argv = previousArgv;
  }
});
