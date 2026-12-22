import { spawnSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = resolve(fileURLToPath(new URL('..', import.meta.url)));
const manifest = JSON.parse(readFileSync(resolve(root, 'package.json'), 'utf8'));
const cliPath = manifest.bin?.tableflow;

if (cliPath !== 'dist/cli.js') {
  throw new Error(`Expected the tableflow executable to map to dist/cli.js, received ${String(cliPath)}`);
}

const npmCli = process.env.npm_execpath;
if (!npmCli) {
  throw new Error('Run this check through npm so npm_execpath is available.');
}

const result = spawnSync(process.execPath, [npmCli, 'pack', '--dry-run', '--json'], {
  cwd: root,
  encoding: 'utf8',
});

if (result.error) throw result.error;

const output = `${result.stdout ?? ''}\n${result.stderr ?? ''}`;
if (result.status !== 0) {
  throw new Error(`npm pack failed with exit code ${String(result.status)}\n${output}`);
}
if (/bin\[tableflow\].*invalid and removed/u.test(output)) {
  throw new Error(`npm removed the tableflow executable from the package manifest\n${output}`);
}

const reports = JSON.parse(result.stdout);
const files = new Set(reports[0]?.files.map((file) => file.path));
for (const path of [
  cliPath,
  'examples/iceberg-pipeline.mjs',
  'examples/support/local-stack.mjs',
  'examples/read-iceberg.py',
]) {
  if (!files.has(path)) throw new Error(`The packed npm archive does not include ${path}`);
}

console.log('Package archive includes the executable and Iceberg example.');
