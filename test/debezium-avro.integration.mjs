import assert from 'node:assert/strict';
import test from 'node:test';
import {
  InMemoryRegistryStore,
  SchemaRegistryClient,
  SchemaRegistryHttpServer,
  SchemaRegistryService,
} from 'kafka-platform/schema-registry';
import { materializeUntil, startLocalStack } from '../examples/support/local-stack.mjs';
import { change, envelope, keySchema } from './support/debezium-avro.mjs';

test(
  'registered Debezium Avro evolves through Kafka and the Iceberg REST catalog',
  { timeout: 120_000 },
  async (t) => {
    const stack = await startLocalStack();
    t.after(stack.close);
    const registry = new SchemaRegistryHttpServer({
      service: new SchemaRegistryService({ store: new InMemoryRegistryStore() }),
    });
    await registry.listen(0, '127.0.0.1');
    t.after(() => registry.close());
    const baseUrl = 'http://127.0.0.1:' + registry.server.address().port;
    const schemas = new SchemaRegistryClient({ baseUrl });
    const register = async ({ subject, schemaType, schema }) =>
      (await schemas.registerSchema(subject, { schemaType, schema })).id;
    const keyId = await register(keySchema());
    const ids = new Map([[1, await register(envelope(1))]]);
    const config = {
      kafka: stack.config.kafka,
      consumer: stack.config.consumer,
      catalog: stack.config.catalog,
      schemaRegistry: { baseUrl },
      wireFormat: { key: 'CONFLUENT', value: 'CONFLUENT' },
      table: { ...stack.config.table, writeMode: 'UPSERT', valueEnvelope: 'DEBEZIUM' },
    };
    const frame = (key, op, id, version = 1, note = null) => {
      const message = change(key, op, id, version, note)();
      message.key.writeUInt32BE(keyId, 1);
      message.value?.writeUInt32BE(ids.get(version), 1);
      return { ...message, partition: 0 };
    };
    async function publish(...messages) {
      await stack.client.send({ topic: config.kafka.topic, messages });
      const status = await materializeUntil(config, messages.length, { signal: AbortSignal.timeout(30_000) });
      assert.equal(status.recordsSkipped, 0n);
      const table = await stack.readTable();
      return Array.fromAsync(table.scan());
    }
    const initial = await publish(frame('a', 'r', 1), frame('b', 'c', 2));
    assert.deepEqual(initial.map((row) => row.order_key).sort(), ['a', 'b']);
    assert.ok(initial.every((row) => !Object.hasOwn(row, 'note')));

    ids.set(2, await register(envelope(2)));
    const evolved = await publish(frame('a', 'u', 1, 2, 'paid'), frame('c', 'c', 3));
    assert.equal(evolved.length, 3);
    assert.equal(evolved.find((row) => row.order_key === 'a').note, 'paid');
    assert.equal(evolved.find((row) => row.order_key === 'c').note, null);

    const final = await publish(frame('b', 'd', null, 2), frame('b', null, null), frame('c', 'd', null, 2));
    assert.deepEqual(
      final.map((row) => [row.order_key, row.id, row.note]),
      [['a', 1n, 'paid']],
    );
    const table = await stack.readTable();
    assert.match(table.currentSnapshot().summary['tableflow.kafka.offsets'], /"nextOffset":"7"/u);
  },
);
