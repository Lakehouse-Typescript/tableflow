import { KafkaClient } from 'kafka-platform/client';
import { TableflowMaterializer } from '../../dist/index.js';

const controller = new AbortController();
let started = false;

process.on('message', async (message) => {
  if (message.type === 'stop') {
    controller.abort();
    return;
  }
  if (message.type !== 'start' || started) return;
  started = true;
  try {
    if (message.blockBeforeKafkaCommit) {
      const createConsumer = KafkaClient.prototype.consumer;
      KafkaClient.prototype.consumer = function (...args) {
        const consumer = createConsumer.apply(this, args);
        consumer.commit = async () => {
          process.send({ type: 'before-kafka-commit' });
          await new Promise(() => {});
        };
        return consumer;
      };
    }
    const config = {
      ...message.config,
      consumer: {
        ...message.config.consumer,
        rebalanceListener: {
          onPartitionsAssigned: (partitions) => process.send({ type: 'assigned', partitions }),
          onPartitionsRevoked: (partitions) => process.send({ type: 'revoked', partitions }),
        },
      },
    };
    const worker = new TableflowMaterializer(config, {
      onEvent(event) {
        if (event.type === 'committed') process.send(event);
      },
    });
    await worker.run({ signal: controller.signal });
    process.send({ type: 'stopped', status: worker.status.toJSON() }, () => process.disconnect());
  } catch (error) {
    process.send({ type: 'error', message: error.stack ?? String(error) }, () => process.disconnect());
    process.exitCode = 1;
  }
});
