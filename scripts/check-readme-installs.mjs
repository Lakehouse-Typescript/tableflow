import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../', import.meta.url));
const npm = process.env.npm_execpath;
assert.ok(npm, 'Run this check with npm run test:readme-installs');

const manifest = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'));
const readme = readFileSync(join(root, 'README.md'), 'utf8');
const siblings = new Set([
  'delta-typescript',
  'iceberg-catalog',
  'iceberg-sql',
  'iceberg-typescript',
  'kafka-platform',
  'lakehouse-kafka',
  'lakehouse-mcp',
  'schema-registry-kafka',
  'tableflow',
]);
const required = Object.keys({
  ...manifest.dependencies,
  ...manifest.peerDependencies,
}).filter((name) => siblings.has(name) && !manifest.peerDependenciesMeta?.[name]?.optional);
const commands = [...readme.matchAll(/(?:^[\t ]*|`)(npm (?:install|i|add)[\t ]+[^`\r\n]+)(?=`|$)/gmu)].map(
  (match) => match[1].trim(),
);
assert.ok(commands.length, 'No package install examples found in README.md');

function runNpm(args, options = {}) {
  return execFileSync(process.execPath, [npm, ...args], options);
}

function parseInstallExample(command) {
  const tokens = [...command.matchAll(/'([^']*)'|"([^"]*)"|([^\s'"]+)/gu)].map(
    (match) => match[1] ?? match[2] ?? match[3],
  );
  const specifiers = [];
  let noSave = false;
  let usePrefix = false;
  for (let index = 2; index < tokens.length; index++) {
    const token = tokens[index];
    if (token === '--prefix') {
      assert.ok(tokens[++index] && !tokens[index].startsWith('-'), `Missing prefix: ${command}`);
      usePrefix = true;
    } else if (token === '--no-save') {
      noSave = true;
    } else {
      const match = /^((?:@[a-z0-9._-]+\/)?[a-z0-9._-]+)(?:@([^/\s]+))?$/u.exec(token);
      assert.ok(match, `Unsupported install example: ${command}`);
      specifiers.push({ name: match[1], specifier: token });
    }
  }
  assert.ok(specifiers.length, `No packages in install example: ${command}`);
  return { specifiers, noSave, usePrefix };
}

function installConsumer(directory, packages, candidateVersion, { noSave, usePrefix }, names) {
  mkdirSync(directory);
  writeFileSync(join(directory, 'package.json'), '{"private":true}\n');
  runNpm(
    [
      'install',
      '--strict-peer-deps',
      '--legacy-peer-deps=false',
      '--force=false',
      '--prefer-online',
      '--package-lock=false',
      '--no-audit',
      '--no-fund',
      ...(usePrefix ? ['--prefix', directory] : []),
      ...(noSave ? ['--no-save'] : []),
      ...packages,
    ],
    { cwd: directory, stdio: 'inherit' },
  );
  runNpm(['ls', '--all', '--json'], {
    cwd: directory,
    stdio: ['ignore', 'pipe', 'inherit'],
    maxBuffer: 32 * 1024 * 1024,
  });
  for (const name of names) {
    const installed = JSON.parse(readFileSync(join(directory, 'node_modules', name, 'package.json'), 'utf8'));
    if (name === manifest.name) assert.equal(installed.version, candidateVersion, 'Unexpected candidate');
  }
}

const temporary = mkdtempSync(join(tmpdir(), 'readme-installs-'));
try {
  // Install the packed candidate alongside the latest published siblings.
  let report;
  try {
    report = runNpm(['pack', '--json', '--pack-destination', temporary], {
      cwd: root,
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'pipe'],
      maxBuffer: 32 * 1024 * 1024,
    });
  } catch (error) {
    process.stderr.write(String(error.stdout ?? '').slice(-12000));
    process.stderr.write(String(error.stderr ?? '').slice(-12000));
    throw new Error('Could not pack the candidate', { cause: error });
  }
  const [{ filename }] = JSON.parse(report);
  const archive = join(temporary, filename);
  const failures = [];

  for (const [index, command] of commands.entries()) {
    const names = new Set();
    const example = parseInstallExample(command);
    const { specifiers } = example;
    for (const { name } of specifiers) names.add(name);
    const documented = specifiers.map(({ name, specifier }) =>
      name === manifest.name ? archive : specifier,
    );
    const latest = specifiers.map(({ name, specifier }) => {
      if (name === manifest.name) {
        return archive;
      }
      return siblings.has(name) ? `${name}@latest` : specifier;
    });
    if (names.has(manifest.name)) {
      for (const name of required) {
        if (!names.has(name)) {
          latest.push(`${name}@latest`);
        }
      }
    }

    const cases = [['documented', documented]];
    if (JSON.stringify(documented) !== JSON.stringify(latest)) {
      cases.push(['latest siblings', latest]);
    }
    for (const [mode, packages] of cases) {
      console.log(`Checking ${command} (${mode})`);
      try {
        installConsumer(
          join(temporary, `${index}-${mode.replace(' ', '-')}`),
          packages,
          manifest.version,
          example,
          names,
        );
      } catch (error) {
        failures.push(`${command} (${mode})`);
        console.error(`Install check failed: ${command} (${mode})`, error.message);
        if (error.stdout) {
          try {
            const { problems = [] } = JSON.parse(String(error.stdout));
            console.error(problems.join('\n'));
          } catch {
            console.error(String(error.stdout).slice(-2000));
          }
        }
      }
    }
  }
  if (failures.length) {
    console.error('Failed README installs:\n' + failures.join('\n'));
    process.exitCode = 1;
  }
} finally {
  rmSync(temporary, { recursive: true, force: true });
}
