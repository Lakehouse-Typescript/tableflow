import { createHash } from 'node:crypto';

export const MERGE_BUCKETS = 32;
export const MERGE_FILE_ROWS = 10_000;
export const MERGE_BUCKET_TAG = 'tableflow.merge.bucket.v1';

function object(value: unknown): Record<string, unknown> | undefined {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return undefined;
  return value as Record<string, unknown>;
}

export interface DeltaMergeTarget {
  partition: number;
  key: string;
  bucket: number;
}

export function mergeBucket(key: string | null): number {
  return key === null ? MERGE_BUCKETS : createHash('sha256').update(key).digest()[0]! % MERGE_BUCKETS;
}

export function statsProveNoMergeMatch(
  file: { stats?: string; tags?: Record<string, string> },
  targets: readonly DeltaMergeTarget[],
  partitionColumn: string,
  keyColumn: string,
): boolean {
  if (targets.length === 0) return true;
  const tag = file.tags?.[MERGE_BUCKET_TAG];
  if (
    tag !== undefined &&
    /^\d+$/u.test(tag) &&
    Number(tag) <= MERGE_BUCKETS &&
    !targets.some((target) => target.bucket === Number(tag))
  )
    return true;
  if (!file.stats) return false;
  let stats: Record<string, unknown> | undefined;
  try {
    stats = object(JSON.parse(file.stats) as unknown);
  } catch {
    return false;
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
    return false;
  }
  const minKey = minimum?.[keyColumn];
  const maxKey = maximum?.[keyColumn];
  return !targets.some(
    (target) =>
      target.partition >= minimumPartition &&
      target.partition <= maximumPartition &&
      !(
        typeof minKey === 'string' &&
        typeof maxKey === 'string' &&
        minKey <= maxKey &&
        (target.key < minKey || target.key > maxKey)
      ),
  );
}

export function mergeStats(
  rows: readonly Record<string, unknown>[],
  mergeColumns: readonly [string, string],
): string | undefined {
  const keys = rows.map((row) => row[mergeColumns[0]]);
  const partitions = rows.map((row) => row[mergeColumns[1]]);
  if (
    keys.some((key) => typeof key !== 'string') ||
    partitions.some((partition) => typeof partition !== 'number' || !Number.isSafeInteger(partition))
  ) {
    return undefined;
  }
  const keyValues = keys as string[];
  const partitionValues = partitions as number[];
  const minKey = keyValues.reduce((min, key) => (key < min ? key : min));
  const maxKey = keyValues.reduce((max, key) => (key > max ? key : max));
  const minPartition = partitionValues.reduce((min, partition) => Math.min(min, partition));
  const maxPartition = partitionValues.reduce((max, partition) => Math.max(max, partition));
  return JSON.stringify({
    numRecords: rows.length,
    minValues: { [mergeColumns[0]]: minKey, [mergeColumns[1]]: minPartition },
    maxValues: { [mergeColumns[0]]: maxKey, [mergeColumns[1]]: maxPartition },
    nullCount: { [mergeColumns[0]]: 0, [mergeColumns[1]]: 0 },
  });
}
