import { spawnSync } from 'node:child_process';
import { existsSync } from 'node:fs';
import { cp, mkdir, mkdtemp, readFile, rm } from 'node:fs/promises';
import { homedir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../', import.meta.url));
const npm = process.env.npm_execpath;
if (!npm) throw new Error('Run this check with npm run test:dependencies');

const manifest = JSON.parse(await readFile(join(root, 'package.json'), 'utf8'));
const dependencies = ['avro-type', 'iceberg-typescript', 'kafka-platform'];
const minimum = dependencies.map((name) => {
  const match = /^>=(\d+\.\d+\.\d+)$/u.exec(manifest.dependencies[name]);
  if (!match) throw new Error(`Expected a lower bound for ${name}`);
  return `${name}@${match[1]}`;
});
const cases = {
  locked: ['ci'],
  minimum: ['install', '--no-save', '--package-lock=false', ...minimum],
  latest: ['install', '--no-save', '--package-lock=false'],
};
const requested = process.argv[2];
if (requested && !Object.hasOwn(cases, requested)) throw new Error('Choose locked, minimum or latest');

const workspaceRegistry = join(root, 'node_modules', '.bin', 'schema-registry');

function run(directory, args) {
  const temporary = join(directory, '.tmp');
  const result = spawnSync(process.execPath, [npm, ...args], {
    cwd: directory,
    stdio: 'inherit',
    env: {
      ...process.env,
      ...(args[0] === 'test' && !process.env.SCHEMA_REGISTRY_CLI && existsSync(workspaceRegistry)
        ? { SCHEMA_REGISTRY_CLI: workspaceRegistry }
        : {}),
      TMPDIR: temporary,
      TMP: temporary,
      TEMP: temporary,
    },
  });
  if (result.error) throw result.error;
  if (result.status !== 0) throw new Error(`npm ${args[0]} exited with ${result.status ?? result.signal}`);
}

const temporaryRoot = resolve(process.env.TABLEFLOW_TEST_TMPDIR ?? homedir());
const temporary = await mkdtemp(join(temporaryRoot, '.tableflow-dependencies-'));
try {
  for (const [name, install] of Object.entries(cases)) {
    if (requested && requested !== name) continue;
    const directory = join(temporary, name);
    await mkdir(directory);
    await mkdir(join(directory, '.tmp'));
    try {
      for (const file of [
        'package.json',
        'package-lock.json',
        'tsconfig.json',
        'tsconfig.test.json',
        'src',
        'test',
        'examples',
      ]) {
        await cp(join(root, file), join(directory, file), { recursive: true });
      }
      console.log(`Checking ${name} dependencies`);
      run(directory, [
        ...install,
        '--ignore-scripts',
        '--no-audit',
        '--no-fund',
        '--registry=https://registry.npmjs.org',
        '--cache',
        join(directory, '.npm-cache'),
      ]);
      for (const dependency of dependencies) {
        const installed = JSON.parse(
          await readFile(join(directory, 'node_modules', dependency, 'package.json'), 'utf8'),
        );
        console.log(`${dependency} ${installed.version}`);
      }
      run(directory, ['test']);
    } catch (error) {
      console.error(`${name} dependency check failed`, error);
      process.exitCode = 1;
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  }
} finally {
  await rm(temporary, { recursive: true, force: true });
}
