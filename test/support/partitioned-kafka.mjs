import { KafkaClient } from 'kafka-platform/client';

const topic = 'orders';

/**
 * Install a consumer backed by per-partition logs. Unlike a scripted list of
 * batches, positions follow seeks, commits and resets the way a broker's do.
 */
export function installPartitionedKafka(
  t,
  {
    logs,
    assignment,
    committed = new Map(),
    maxPollRecords = 500,
    controller,
    beforePoll,
    beforeCommit,
    beforeSeek,
    beforePosition,
    idlePolls = 1,
  },
) {
  const positions = new Map();
  const seeks = [];
  const commits = [];
  let options;
  let assigned = [];
  let pendingAssignment = assignment;
  let polls = 0;
  let idle = 0;

  const endOffset = (partition) => BigInt(logs.get(partition)?.length ?? 0);
  const startingOffset = (partition) =>
    committed.get(partition) ?? (options.autoOffsetReset === 'latest' ? endOffset(partition) : 0n);
  const asPartitions = (partitions) => partitions.map((partition) => ({ topic, partition }));

  async function rebalance() {
    if (!pendingAssignment) return;
    const next = pendingAssignment;
    pendingAssignment = undefined;
    const revoked = assigned.filter((partition) => !next.includes(partition));
    const added = next.filter((partition) => !assigned.includes(partition));
    if (revoked.length > 0) await options.rebalanceListener.onPartitionsRevoked(asPartitions(revoked));
    for (const partition of revoked) positions.delete(partition);
    assigned = [...next];
    await options.rebalanceListener.onPartitionsAssigned(asPartitions(added));
    for (const partition of assigned) {
      if (!positions.has(partition)) positions.set(partition, startingOffset(partition));
    }
  }

  const consumer = {
    async subscribe() {},
    get assignment() {
      return asPartitions(assigned);
    },
    async poll({ signal } = {}) {
      signal?.throwIfAborted();
      polls += 1;
      await beforePoll?.(polls);
      await rebalance();
      const records = [];
      for (const partition of assigned) {
        const log = logs.get(partition) ?? [];
        const position = positions.get(partition);
        const available = log.slice(Number(position), Number(position) + maxPollRecords - records.length);
        available.forEach((value, index) => {
          records.push({
            topic,
            partition,
            offset: position + BigInt(index),
            leaderEpoch: 0,
            timestamp: 1_700_000_000_000n,
            key: null,
            headers: [],
            // An entry is a JSON value, or a function returning the record's own key and value.
            ...(typeof value === 'function' ? value() : { value: Buffer.from(JSON.stringify(value)) }),
          });
        });
        positions.set(partition, position + BigInt(available.length));
      }
      if (records.length > 0) idle = 0;
      else if (++idle >= idlePolls) controller.abort();
      return records;
    },
    async position({ partition }) {
      await beforePosition?.(partition);
      if (!positions.has(partition)) throw new Error(`Partition ${partition} is not assigned`);
      return positions.get(partition);
    },
    async seek({ partition }, offset) {
      await beforeSeek?.(partition, offset);
      seeks.push({ partition, offset });
      positions.set(partition, offset);
    },
    async commit(offsets) {
      await beforeCommit?.(offsets);
      commits.push(offsets);
      for (const { partition, offset } of offsets) committed.set(partition, offset);
    },
    async close() {},
  };

  t.mock.method(KafkaClient.prototype, 'describeCluster', async () => ({ clusterId: 'cluster' }));
  t.mock.method(KafkaClient.prototype, 'consumer', (consumerOptions) => {
    options = consumerOptions;
    return consumer;
  });
  t.mock.method(KafkaClient.prototype, 'disconnect', () => {});

  return {
    seeks,
    commits,
    committed,
    /** Apply a new assignment on the next poll, or at once as a background rebalance does. */
    async reassign(partitions, { immediately = false } = {}) {
      pendingAssignment = partitions;
      if (immediately) await rebalance();
    },
  };
}
