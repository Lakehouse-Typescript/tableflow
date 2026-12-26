import { Buffer } from 'node:buffer';
import { KafkaBrokerError, type KafkaClient, type KafkaConsumerRecord } from 'kafka-platform/client';
import { TableflowError } from './errors.js';

export interface RejectedRecord {
  record: KafkaConsumerRecord;
  error: string;
}

/** UTF-8 JSON stored in the dead-letter topic. Binary fields use standard base64. */
export interface TableflowDeadLetter {
  readonly version: 1;
  readonly clusterId: string;
  readonly groupId: string;
  readonly topic: string;
  readonly partition: number;
  readonly offset: string;
  readonly timestamp: string;
  readonly leaderEpoch: number;
  readonly keyBase64: string | null;
  readonly valueBase64: string | null;
  readonly headers: readonly { key: string; valueBase64: string | null }[];
  readonly error: { code: 'KAFKA_RECORD_INVALID'; message: string };
}

// Older kafka-platform releases accept only the first two metadata arguments.
interface DeadLetterClient {
  fetchMetadata(
    topics: string[],
    timeoutMs: undefined,
    allowAutoTopicCreation: false,
  ): ReturnType<KafkaClient['fetchMetadata']>;
  send: KafkaClient['send'];
}

function base64(bytes: Uint8Array | null): string | null {
  return bytes === null ? null : Buffer.from(bytes).toString('base64');
}

function messageFor(
  { record, error }: RejectedRecord,
  clusterId: string,
  groupId: string,
  partitionCount: number,
) {
  const { topic, partition, leaderEpoch } = record;
  const offset = record.offset.toString();
  const envelope: TableflowDeadLetter = {
    version: 1,
    clusterId,
    groupId,
    topic,
    partition,
    offset,
    timestamp: record.timestamp.toString(),
    leaderEpoch,
    keyBase64: base64(record.key),
    valueBase64: base64(record.value),
    headers: record.headers.map(({ key, value }) => ({ key, valueBase64: base64(value) })),
    error: { code: 'KAFKA_RECORD_INVALID', message: error },
  };
  return {
    partition: partition % partitionCount,
    key: JSON.stringify([clusterId, groupId, topic, partition, offset]),
    value: JSON.stringify(envelope),
  };
}

async function sendBatch(client: DeadLetterClient, topic: string, messages: ReturnType<typeof messageFor>[]) {
  const pending = new Set(messages.map((message) => message.partition));
  const receipts = await client.send({ topic, messages, acks: -1 });
  // Kafka returns one receipt per destination partition, even for many records.
  for (const receipt of receipts) {
    if (
      receipt.topic !== topic ||
      typeof receipt.baseOffset !== 'bigint' ||
      receipt.baseOffset < 0n ||
      !pending.delete(receipt.partition)
    ) {
      throw new TableflowError(
        'MATERIALIZATION_FAILED',
        `Invalid dead-letter receipt for '${topic}' partition ${receipt.partition}`,
      );
    }
  }
  if (pending.size) {
    throw new TableflowError(
      'MATERIALIZATION_FAILED',
      `Missing dead-letter receipt for '${topic}' partitions ${[...pending].join(', ')}`,
    );
  }
}

export async function publishDeadLetters(
  client: DeadLetterClient,
  topic: string,
  clusterId: string,
  groupId: string,
  rejected: readonly RejectedRecord[],
  signal?: AbortSignal,
): Promise<void> {
  const metadata = await client.fetchMetadata([topic], undefined, false);
  signal?.throwIfAborted();
  const target = metadata.topics.find((item) => item.name === topic);
  if (target?.errorCode) {
    throw new KafkaBrokerError(target.errorCode, `Cannot read dead-letter topic '${topic}'`, { topic });
  }
  if (!target?.partitions.length || target.isInternal) {
    throw new TableflowError('MATERIALIZATION_FAILED', `Dead-letter topic '${topic}' is unavailable`);
  }

  // Bound the additional memory and leave room for Kafka framing. A single
  // large envelope travels alone and must still pass the broker's size limit.
  let messages: ReturnType<typeof messageFor>[] = [];
  let bytes = 0;
  for (const item of rejected) {
    const message = messageFor(item, clusterId, groupId, target.partitions.length);
    const size = Buffer.byteLength(message.key) + Buffer.byteLength(message.value) + 32;
    if (messages.length && bytes + size > 512 * 1024) {
      await sendBatch(client, topic, messages);
      signal?.throwIfAborted();
      messages = [];
      bytes = 0;
    }
    messages.push(message);
    bytes += size;
  }
  if (messages.length) await sendBatch(client, topic, messages);
}
