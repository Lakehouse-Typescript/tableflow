#!/usr/bin/env node
import { realpathSync } from 'node:fs';
import { readFile } from 'node:fs/promises';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import type { TableflowMaterializerConfig } from './config.js';
import { TableflowMaterializer } from './materializer.js';
import type { TableflowMaterializerObserver } from './materializer.js';

export interface TableflowCliDependencies {
  readConfigFile?: (path: string) => Promise<string>;
  createMaterializer?: (
    config: TableflowMaterializerConfig,
    observer?: TableflowMaterializerObserver,
  ) => Pick<TableflowMaterializer, 'run'>;
}

function errorMessage(error: unknown): string {
  const messages: string[] = [];
  const seen = new Set<unknown>();
  let current: unknown = error;
  while (current instanceof Error && !seen.has(current)) {
    seen.add(current);
    messages.push(current.message);
    current = current.cause;
  }
  if (current !== undefined && !seen.has(current)) {
    messages.push(current instanceof Error ? current.message : String(current));
  }
  return messages.join('\nCaused by: ');
}

export function configPath(argv: readonly string[]): string {
  const index = argv.indexOf('--config');
  if (index < 0 || !argv[index + 1]) {
    throw new Error('Usage: tableflow --config <path-to-json>');
  }
  return resolve(argv[index + 1]!);
}

export async function main(
  argv: readonly string[] = process.argv.slice(2),
  dependencies: TableflowCliDependencies = {},
): Promise<void> {
  if (argv.includes('--help') || argv.includes('-h')) {
    process.stdout.write('Usage: tableflow --config <path-to-json>\n');
    return;
  }
  const path = configPath(argv);
  const readConfigFile = dependencies.readConfigFile ?? (async (filePath) => readFile(filePath, 'utf8'));
  const configText = await readConfigFile(path);
  let parsed: TableflowMaterializerConfig;
  try {
    parsed = JSON.parse(configText) as TableflowMaterializerConfig;
  } catch (cause) {
    throw new SyntaxError('Configuration file must contain valid JSON', { cause });
  }
  const controller = new AbortController();
  const stop = () => controller.abort();
  process.once('SIGINT', stop);
  process.once('SIGTERM', stop);
  try {
    const observer: TableflowMaterializerObserver = {
      onEvent(event) {
        if (event.type === 'started') {
          process.stdout.write(`Started Tableflow for '${event.topic}' into '${event.table}'.\n`);
        } else if (event.type === 'skipped') {
          process.stdout.write(
            `Skipped ${event.topic} partition ${event.partition} offset ${event.offset}: ${event.error}\n`,
          );
        } else if (event.type === 'stopped') {
          process.stdout.write(`Stopped Tableflow for '${event.topic}'.\n`);
        } else if (event.type === 'retry') {
          process.stderr.write(
            `Retrying Tableflow for '${event.topic}' in ${event.delayMs} ms after ${errorMessage(event.error)}\n`,
          );
        } else if (event.type === 'checkpoint_failed') {
          process.stderr.write(`Checkpoint failed for '${event.topic}': ${errorMessage(event.error)}\n`);
        }
      },
    };
    const materializer = dependencies.createMaterializer
      ? dependencies.createMaterializer(parsed, observer)
      : new TableflowMaterializer(parsed, observer);
    await materializer.run({ signal: controller.signal });
  } finally {
    process.off('SIGINT', stop);
    process.off('SIGTERM', stop);
  }
}

function isInvokedAsMain(): boolean {
  if (!process.argv[1]) return false;
  try {
    return pathToFileURL(realpathSync(resolve(process.argv[1]))).href === import.meta.url;
  } catch {
    return false;
  }
}

if (isInvokedAsMain()) {
  void main().catch((error: unknown) => {
    process.stderr.write(`${errorMessage(error)}\n`);
    process.exitCode = 1;
  });
}
