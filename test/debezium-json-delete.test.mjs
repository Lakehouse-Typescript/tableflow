import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { TableflowMaterializer } from 'tableflow';
import { installPartitionedKafka } from './support/partitioned-kafka.mjs';

test('a sparse delete uses the JSON key schema for a timestamp omitted from the row schema', async (t) => {
  const location = await mkdtemp(join(tmpdir(), 'tableflow-json-delete-'));
  t.after(() => rm(location, { recursive: true, force: true }));
  const settings = {
    kafka: { brokers: ['localhost:9092'], topic: 'orders', groupId: 'orders' },
    delta: { location, allowLocalFileIO: true },
    sourceSchemas: {
      key: {
        type: 'JSON',
        schema: {
          type: 'object',
          properties: { tenant: { type: 'string' }, at: { type: 'string', format: 'date-time' } },
          required: ['tenant', 'at'],
        },
      },
      value: { type: 'JSON_SAMPLE', samples: [{ id: 9 }] },
    },
    table: {
      namespace: ['orders'],
      format: 'DELTA',
      writeMode: 'UPSERT',
      valueEnvelope: 'DEBEZIUM',
      batch: { maxWaitMs: 0 },
    },
  };
  const event = (body) => () => ({
    key: Buffer.from('{"tenant":"west","at":"2025-01-01T00:00:00.123456Z"}'),
    value: Buffer.from(JSON.stringify(body)),
  });
  const records = [event({ op: 'c', after: { id: 9 } })];
  const committed = new Map();
  async function run() {
    t.mock.restoreAll();
    const controller = new AbortController();
    const kafka = installPartitionedKafka(t, {
      logs: new Map([[0, records]]),
      assignment: [0],
      controller,
      committed,
    });
    const worker = new TableflowMaterializer(settings);
    await worker.run({ signal: controller.signal });
    return { kafka, status: worker.status };
  }

  assert.equal((await run()).status.recordsWritten, 1n);
  records.push(event({ op: 'd', before: { at: '2025-01-01T05:00:00.123457+05:00' } }));
  await assert.rejects(run(), { code: 'KAFKA_RECORD_INVALID', message: /key field 'at'.*before/u });
  assert.equal(committed.get(0), 1n);

  records[1] = event({ op: 'd', before: { at: '2025-01-01T05:00:00.123456+05:00' } });
  const resumed = await run();
  assert.ok(resumed.kafka.seeks.length > 0);
  for (const seek of resumed.kafka.seeks) assert.deepEqual(seek, { partition: 0, offset: 1n });
  assert.equal(resumed.status.tombstonesDeleted, 1n);
  assert.equal(committed.get(0), 2n);
});
