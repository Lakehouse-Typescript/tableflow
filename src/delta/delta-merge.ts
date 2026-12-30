import { hash } from 'node:crypto';
import { parseLosslessJson } from '../confluent/confluent-json.js';
import { TableflowError } from '../errors.js';

export const MERGE_BUCKETS = 32;
export const MERGE_FILE_ROWS = 10_000;
export const MERGE_BUCKET_TAG = 'tableflow.merge.bucket.v1';

function object(value: unknown): Record<string, unknown> | undefined {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return undefined;
  return value as Record<string, unknown>;
}

interface DeltaMergeTarget {
  partition: number;
  key: string;
}

export function mergeBucket(key: string | null): number {
  return key === null ? MERGE_BUCKETS : hash('sha256', key, 'buffer')[0]! % MERGE_BUCKETS;
}

export function fileMergeBucket(file: { tags?: Record<string, string> }): number | undefined {
  const tag = file.tags?.[MERGE_BUCKET_TAG];
  if (tag === undefined || !/^\d+$/u.test(tag)) return undefined;
  const bucket = Number(tag);
  return bucket <= MERGE_BUCKETS ? bucket : undefined;
}

export class DeltaMergeTargets {
  readonly #keyColumn: string;
  readonly #partitionColumn: string;
  readonly #byPartition = new Map<number, Map<string, number>>();
  readonly #byBucket = new Map<number, DeltaMergeTarget[]>();
  readonly #all: DeltaMergeTarget[] = [];

  constructor([key, partition]: readonly [string, string]) {
    this.#keyColumn = key;
    this.#partitionColumn = partition;
  }

  add(row: Record<string, unknown>): number {
    const key = row[this.#keyColumn];
    const partition = row[this.#partitionColumn];
    if (typeof key !== 'string' || typeof partition !== 'number' || !Number.isSafeInteger(partition)) {
      throw new TableflowError(
        'KAFKA_RECORD_INVALID',
        'Delta UPSERT row has no raw key and partition identity',
      );
    }
    let keys = this.#byPartition.get(partition);
    if (!keys) this.#byPartition.set(partition, (keys = new Map()));
    const previous = keys.get(key);
    if (previous !== undefined) return previous;

    const bucket = mergeBucket(key);
    keys.set(key, bucket);
    const target = { partition, key };
    this.#all.push(target);
    let group = this.#byBucket.get(bucket);
    if (!group) this.#byBucket.set(bucket, (group = []));
    group.push(target);
    return bucket;
  }

  // A matching row is replaced or deleted. All other rows keep their v1 bucket.
  retainedBucket(row: Record<string, unknown>, fileBucket: number | undefined): number | undefined {
    const key = row[this.#keyColumn];
    const partition = row[this.#partitionColumn];
    if (typeof partition !== 'number' || !Number.isSafeInteger(partition)) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta UPSERT row has no Kafka partition identity');
    }
    if (key === null || key === undefined) return MERGE_BUCKETS;
    if (typeof key !== 'string') {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta UPSERT row has an invalid Kafka key');
    }
    if (this.#byPartition.get(partition)?.has(key)) return undefined;
    return fileBucket ?? mergeBucket(key);
  }

  canSkip(bucket: number | undefined, stats: string | undefined): boolean {
    // Untagged files can contain keys from any bucket, including legacy APPEND rows.
    const targets = bucket === undefined ? this.#all : this.#byBucket.get(bucket);
    if (!targets?.length) return true;
    if (!stats) return false;
    const range = mergeRange(stats, this.#partitionColumn, this.#keyColumn);
    if (!range) return false;
    const { minimumPartition, maximumPartition, minKey, maxKey } = range;
    const hasBounds = typeof minKey === 'string' && typeof maxKey === 'string' && minKey <= maxKey;
    // A file containing a single partition can use the same index as the
    // row merge. An exact key range needs just one lookup, even for a delete.
    if (minimumPartition === maximumPartition) {
      const keys = this.#byPartition.get(minimumPartition);
      if (!keys) return true;
      if (hasBounds && minKey === maxKey) {
        const candidate = keys.get(minKey);
        return candidate === undefined || (bucket !== undefined && bucket !== candidate);
      }
      if (keys.size < targets.length) {
        for (const key of keys.keys()) {
          if (hasBounds && (key < minKey || key > maxKey)) continue;
          if (bucket === undefined || keys.get(key) === bucket) return false;
        }
        return true;
      }
    }
    return !targets.some(
      ({ partition, key }) =>
        partition >= minimumPartition &&
        partition <= maximumPartition &&
        (!hasBounds || (key >= minKey && key <= maxKey)),
    );
  }
}

function mergeRange(encoded: string, partitionColumn: string, keyColumn: string) {
  let stats: Record<string, unknown> | undefined;
  try {
    // Only exact, unambiguous ranges can rule out an existing row.
    stats = object(parseLosslessJson(encoded));
  } catch {
    return;
  }
  const minimum = object(stats?.['minValues']);
  const maximum = object(stats?.['maxValues']);
  const minimumPartition = minimum?.[partitionColumn];
  const maximumPartition = maximum?.[partitionColumn];
  if (
    typeof minimumPartition !== 'number' ||
    typeof maximumPartition !== 'number' ||
    !Number.isSafeInteger(minimumPartition) ||
    !Number.isSafeInteger(maximumPartition) ||
    minimumPartition > maximumPartition
  ) {
    return;
  }
  const minKey = minimum?.[keyColumn];
  const maxKey = maximum?.[keyColumn];
  return { minimumPartition, maximumPartition, minKey, maxKey };
}

export function mergeStats(
  rows: readonly Record<string, unknown>[],
  mergeColumns: readonly [string, string],
): string | undefined {
  let minKey: string | undefined;
  let maxKey: string | undefined;
  let minPartition = Infinity;
  let maxPartition = -Infinity;
  for (const row of rows) {
    const key = row[mergeColumns[0]];
    const partition = row[mergeColumns[1]];
    if (typeof key !== 'string' || typeof partition !== 'number' || !Number.isSafeInteger(partition)) {
      return undefined;
    }
    if (minKey === undefined || key < minKey) minKey = key;
    if (maxKey === undefined || key > maxKey) maxKey = key;
    minPartition = Math.min(minPartition, partition);
    maxPartition = Math.max(maxPartition, partition);
  }
  if (rows.length === 0) return undefined;
  return JSON.stringify({
    numRecords: rows.length,
    minValues: { [mergeColumns[0]]: minKey, [mergeColumns[1]]: minPartition },
    maxValues: { [mergeColumns[0]]: maxKey, [mergeColumns[1]]: maxPartition },
    nullCount: { [mergeColumns[0]]: 0, [mergeColumns[1]]: 0 },
  });
}
