import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { performance } from 'node:perf_hooks';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { materializeUntil, startLocalStack, verifyOrders } from './support/local-stack.mjs';

const execute = promisify(execFile);
const args = process.argv.slice(2);
const recordsIndex = args.indexOf('--records');
const count = recordsIndex < 0 ? 1_500 : Number(args[recordsIndex + 1]);
if (!Number.isSafeInteger(count) || count < 3) throw new Error('--records must be an integer of at least 3');
const python = process.env.PYICEBERG_PYTHON || 'python3';
const independent =
  !args.includes('--typescript-reader-only') &&
  (args.includes('--pyiceberg') || !!process.env.PYICEBERG_PYTHON);
if (independent) {
  try {
    await execute(python, ['-c', 'import pyarrow; from pyiceberg.catalog import load_catalog'], {
      timeout: 30_000,
    });
  } catch (cause) {
    throw new Error('Install pyiceberg[pyarrow]>=0.10.0 and set PYICEBERG_PYTHON to its Python executable.', {
      cause,
    });
  }
}
const controller = new AbortController();
const stop = () => controller.abort(new Error('Example stopped'));
process.once('SIGINT', stop);
process.once('SIGTERM', stop);

async function readIndependently(stack) {
  const reader = fileURLToPath(new URL('./read-iceberg.py', import.meta.url));
  const { stdout } = await execute(python, [reader, String(count)], {
    env: {
      ...process.env,
      TABLEFLOW_DEMO_CATALOG_URL: stack.catalogUrl,
      TABLEFLOW_DEMO_CATALOG_TOKEN: stack.token,
    },
    timeout: 240_000,
    maxBuffer: 8 * 1024 * 1024,
  });
  return JSON.parse(stdout);
}

let stack;
try {
  stack = await startLocalStack();
  const first = Math.floor((count * 2) / 3);
  const batchSize = Number(process.env.TABLEFLOW_BATCH_SIZE ?? 2_000);
  assert.ok(Number.isSafeInteger(batchSize) && batchSize > 0, 'TABLEFLOW_BATCH_SIZE must be positive');
  stack.config.table.batch.maxRecords = batchSize;
  if (args.includes('--upsert')) stack.config.table.writeMode = 'UPSERT';
  const started = performance.now();
  console.error('Producing the first batch of orders');
  await stack.sendOrders(0, first);
  const produced = performance.now();
  console.error('Materializing the first batch');
  const initial = await materializeUntil(stack.config, first, { signal: controller.signal });
  const initialDone = performance.now();
  await verifyOrders(stack, first);
  const nextStarted = performance.now();
  await stack.sendOrders(first, count - first);
  const nextProduced = performance.now();
  console.error('Resuming from the Iceberg checkpoint');
  const resumed = await materializeUntil(stack.config, count - first, { signal: controller.signal });
  const finished = performance.now();
  const verified = await verifyOrders(stack, count);
  const external = independent ? await readIndependently(stack) : undefined;
  if (external) {
    assert.equal(external.rows, verified.rows);
    assert.equal(external.uniqueOffsets, verified.uniqueOffsets);
    assert.equal(external.amountSum, verified.amountSum);
  }
  const table = await stack.readTable();
  console.log(
    JSON.stringify(
      {
        writeMode: stack.config.table.writeMode,
        batchSize,
        initial: initial.toJSON(),
        resumed: resumed.toJSON(),
        verified,
        independent: external,
        elapsedMs: {
          firstProduce: Math.round(produced - started),
          firstMaterialize: Math.round(initialDone - produced),
          nextProduce: Math.round(nextProduced - nextStarted),
          restartAndResume: Math.round(finished - nextProduced),
        },
        snapshots: verified.snapshots,
        dataFiles: table.currentSnapshot()?.summary?.['total-data-files'],
        processPeakRssKiB: process.resourceUsage().maxRSS,
      },
      null,
      2,
    ),
  );
} finally {
  await stack?.close();
  process.off('SIGINT', stop);
  process.off('SIGTERM', stop);
}
