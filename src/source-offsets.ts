import type { RestTable } from 'iceberg-typescript';
import type { KafkaConsumerOffsetCommit, KafkaConsumerRecord } from 'kafka-platform/client';

export interface SourceOffset {
  topic: string;
  partition: number;
  nextOffset: bigint;
}

export const SOURCE_OFFSET_SUMMARY = 'tableflow.kafka.offsets';

export function offsetKey(topic: string, partition: number): string {
  return `${topic}\u0000${partition}`;
}

export function firstSourceOffsets(...batches: (readonly KafkaConsumerRecord[])[]): Map<string, bigint> {
  const first = new Map<string, bigint>();
  for (const records of batches) {
    for (const record of records) {
      const key = offsetKey(record.topic, record.partition);
      const previous = first.get(key);
      if (previous === undefined || record.offset < previous) first.set(key, record.offset);
    }
  }
  return first;
}

export function nextSourceOffsets(
  current: ReadonlyMap<string, SourceOffset>,
  records: readonly KafkaConsumerRecord[],
): Map<string, SourceOffset> {
  const next = new Map(current);
  for (const record of records) {
    const key = offsetKey(record.topic, record.partition);
    const nextOffset = record.offset + 1n;
    const previous = next.get(key);
    if (!previous || nextOffset > previous.nextOffset) {
      next.set(key, { topic: record.topic, partition: record.partition, nextOffset });
    }
  }
  return next;
}

export function snapshotOffsetSummary(offsets: ReadonlyMap<string, SourceOffset>): Record<string, string> {
  const values = [...offsets.values()]
    .sort((left, right) => left.topic.localeCompare(right.topic) || left.partition - right.partition)
    .map(({ topic, partition, nextOffset }) => ({
      topic,
      partition,
      nextOffset: nextOffset.toString(),
    }));
  return { [SOURCE_OFFSET_SUMMARY]: JSON.stringify(values) };
}

type IcebergSnapshot = NonNullable<RestTable['metadata']['snapshots']>[number];

export function icebergOffsetSummary(
  snapshot: IcebergSnapshot | undefined,
  snapshots: readonly IcebergSnapshot[],
): string | undefined {
  // Iceberg replace snapshots preserve rows. Only their own ancestors can supply the offsets.
  let byId: Map<IcebergSnapshot['snapshot-id'], IcebergSnapshot> | undefined;
  while (
    snapshot?.summary?.['operation'] === 'replace' &&
    snapshot.summary[SOURCE_OFFSET_SUMMARY] === undefined
  ) {
    const parentId = snapshot['parent-snapshot-id'];
    if (parentId === undefined) break;
    byId ??= new Map(snapshots.map((entry) => [entry['snapshot-id'], entry]));
    byId.delete(snapshot['snapshot-id']); // Bound the walk even if parent links form a cycle.
    snapshot = byId.get(parentId);
  }
  return snapshot?.summary?.[SOURCE_OFFSET_SUMMARY];
}

export function offsetCommits(
  records: readonly KafkaConsumerRecord[],
  checkpoints: ReadonlyMap<string, SourceOffset>,
): KafkaConsumerOffsetCommit[] {
  const latest = new Map<string, KafkaConsumerOffsetCommit>();
  for (const record of records) {
    const key = offsetKey(record.topic, record.partition);
    const recordOffset = record.offset + 1n;
    const checkpoint = checkpoints.get(key)?.nextOffset;
    const next = checkpoint !== undefined && checkpoint > recordOffset ? checkpoint : recordOffset;
    const previous = latest.get(key);
    if (!previous || next > previous.offset) {
      latest.set(key, {
        topic: record.topic,
        partition: record.partition,
        offset: next,
        leaderEpoch: record.leaderEpoch,
      });
    }
  }
  return [...latest.values()];
}
