import assert from 'node:assert/strict';
import { mkdtemp, readFile, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { decodeParquet } from 'iceberg-typescript/parquet';
import { TableflowMaterializer } from '../dist/index.js';
import { normalizeJsonValue } from '../dist/schema/json-schema.js';
import { icebergSchemaForSources } from '../dist/schema/schema-mapping.js';
import { metadataNames } from '../dist/schema/table-schema.js';
import { installPartitionedKafka } from './support/partitioned-kafka.mjs';

const decimal = {
  type: 'string',
  title: 'org.apache.kafka.connect.data.Decimal',
  'connect.parameters': { precision: '8', scale: '2' },
};
const encoded = { ...decimal, 'connect.type': 'bytes' };

test('explicit Connect bytes take precedence over a numeric-looking decimal string', () => {
  assert.equal(normalizeJsonValue('1234', encoded), '-26588.24');
  assert.equal(normalizeJsonValue('1234', decimal), '1234');
  assert.equal(normalizeJsonValue('12.34', decimal), '12.34');
  assert.equal(normalizeJsonValue('BNI=', encoded), '12.34');
  assert.equal(normalizeJsonValue('BNI', encoded), '12.34');
  assert.throws(() => normalizeJsonValue('12.34', encoded), { code: 'KAFKA_RECORD_INVALID' });
});

test('retries an invalid byte decimal at the same Kafka offset and writes its signed value to Delta', async (t) => {
  const location = await mkdtemp(join(tmpdir(), 'tableflow-decimal-'));
  t.after(() => rm(location, { recursive: true, force: true }));
  const schema = { type: 'object', properties: { amount: encoded }, required: ['amount'] };
  const config = {
    kafka: { brokers: ['localhost:9092'], topic: 'orders', groupId: 'payments' },
    sourceSchemas: { value: { type: 'JSON', schema } },
    delta: { location, allowLocalFileIO: true },
    table: { namespace: ['payments'], format: 'DELTA' },
  };
  const logs = new Map([[0, [{ amount: '12.34' }]]]);
  const committed = new Map();
  const run = () => {
    const controller = new AbortController();
    installPartitionedKafka(t, { logs, assignment: [0], committed, controller });
    return new TableflowMaterializer(config).run({ signal: controller.signal });
  };
  await assert.rejects(run(), { code: 'KAFKA_RECORD_INVALID' });
  assert.equal(committed.size, 0);
  t.mock.restoreAll();
  logs.set(0, [{ amount: '1234' }]);
  await run();
  assert.equal(committed.get(0), 1n);
  const files = (await readdir(location)).filter((name) => name.endsWith('.parquet'));
  assert.equal(files.length, 1);
  const rowSchema = icebergSchemaForSources(
    undefined,
    { format: 'JSON', schema },
    metadataNames('PORTABLE'),
    true,
  );
  const rows = await decodeParquet(await readFile(join(location, files[0])), rowSchema);
  assert.deepEqual(
    rows.map((row) => row.amount),
    ['-26588.24'],
  );
});
