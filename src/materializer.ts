import { Buffer } from 'node:buffer';
import { randomUUID } from 'node:crypto';
import { link, mkdir, open, rename, rm } from 'node:fs/promises';
import { dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import { isDeepStrictEqual } from 'node:util';
import type { RestTable } from 'iceberg-typescript';
import type { RestTransaction } from 'iceberg-typescript/rest';
import { decimalParts, mutableSchema, type IcebergType, type Schema } from './schema/schema-types.js';
import { RestCatalog } from 'iceberg-typescript';
import { localFileIO } from 'iceberg-typescript/storage';
import type {
  KafkaConsumer,
  KafkaConsumerOptions,
  KafkaConsumerOffsetCommit,
  KafkaConsumerPartition,
  KafkaConsumerRecord,
} from 'kafka-platform/client';
import { KafkaClient } from 'kafka-platform/client';
import { SchemaRegistryClient } from './confluent/schema-registry-client.js';
import type { TableflowTableFormat } from './cloud-client.js';
import type { DeltaFileIO } from './delta/delta-table.js';
import { validateConfig } from './config.js';
import type { TableflowMaterializerConfig } from './config.js';
import { publishDeadLetters, type RejectedRecord } from './dead-letter.js';
import { TableflowError } from './errors.js';
import { parseLosslessJson } from './confluent/confluent-json.js';
import { isKafkaRebalanceError, isRetryableMaterializationError } from './retry-policy.js';
import { icebergSchemaForSources } from './schema/schema-mapping.js';
import { DeltaTableWriter } from './delta/delta-table.js';
import type { DeltaTableSnapshot } from './delta/delta-table.js';
import { getRecordValue, isStruct, setRecordValue } from './record.js';
import {
  SchemaBatch,
  SourceSchemas,
  normalizeDeleteKeys,
  normalizeSourceRecord,
  schemaIsRecord,
} from './schema/source-schemas.js';
import type { DecodedSchema, DecodedValue } from './schema/source-schemas.js';
import { metadataNames, sameSchema, schemaAllowsHistoricalProjection } from './schema/table-schema.js';

interface SourceOffset {
  topic: string;
  partition: number;
  nextOffset: bigint;
}

interface BatchCheckpoint {
  readonly offsets: ReadonlyMap<string, SourceOffset>;
  readonly reset: boolean;
  readonly hasTable: boolean;
}

const defaultBatchRecords = 10_000;
const defaultBatchBytes = 32 * 1024 * 1024;
const defaultUpsertBatchWaitMs = 25;
const defaultMaxBufferedBytes = 256 * 1024 * 1024;

function estimatedRecordBytes(record: KafkaConsumerRecord): number {
  let payload = (record.key?.byteLength ?? 0) + (record.value?.byteLength ?? 0);
  for (const header of record.headers) {
    payload += header.key.length * 2 + (header.value?.byteLength ?? 0);
  }
  return 1024 + payload * 4;
}

function batchPrefix(
  records: readonly KafkaConsumerRecord[],
  maxRecords: number,
  maxBytes: number,
): { count: number; bytes: number } {
  let bytes = 0;
  let count = 0;
  for (const record of records) {
    const next = estimatedRecordBytes(record);
    if (count > 0 && (count >= maxRecords || bytes + next > maxBytes)) break;
    bytes += next;
    count++;
  }
  return { count, bytes };
}

// kafka-platform gained position() in 0.3; earlier supported releases omit it.
interface PositionReader {
  position?: (partition: KafkaConsumerPartition, options?: { signal?: AbortSignal }) => Promise<bigint>;
}

interface MaterializedEvent {
  row: Record<string, unknown>;
  tombstone: boolean;
}

function encodedKey(key: Uint8Array): string {
  return Buffer.from(key.buffer, key.byteOffset, key.byteLength).toString('base64');
}

const SOURCE_OFFSET_SUMMARY = 'tableflow.kafka.offsets';
const SOURCE_TOPIC_PROPERTY = 'tableflow.kafka.topic';
const SOURCE_CLUSTER_ID_PROPERTY = 'tableflow.kafka.cluster.id';

function raceWithSignal<T>(promise: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) return promise;
  signal.throwIfAborted();
  let abortListener: (() => void) | undefined;
  const aborted = new Promise<never>((_resolve, reject) => {
    abortListener = () => reject(signal.reason ?? new Error('Operation aborted'));
    signal.addEventListener('abort', abortListener, { once: true });
    if (signal.aborted) abortListener();
  });
  return Promise.race([promise, aborted]).finally(() => {
    if (abortListener) signal.removeEventListener('abort', abortListener);
  });
}

function integerValue(value: unknown, type: string): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
  throw new TableflowError(
    'KAFKA_RECORD_INVALID',
    `Value is not an exact integer for Iceberg type '${type}'`,
  );
}

function signedInteger(value: bigint, bits: 32 | 64, type: string): bigint {
  const limit = 1n << BigInt(bits - 1);
  if (value < -limit || value >= limit) {
    throw new TableflowError('KAFKA_RECORD_INVALID', `Value is outside the Iceberg '${type}' range`);
  }
  return value;
}

function coerceDecimal(value: unknown, type: string): string {
  const parts = decimalParts(type);
  if (!parts || parts[1] < 0) {
    throw new TableflowError('SCHEMA_UNSUPPORTED', `Invalid Iceberg decimal type '${type}'`);
  }
  const [precision, scale] = parts;
  const input =
    typeof value === 'string'
      ? value
      : typeof value === 'bigint'
        ? value.toString()
        : typeof value === 'number' && Number.isSafeInteger(value)
          ? String(value)
          : undefined;
  const decimal = input && /^(-?)(\d+)(?:\.(\d+))?$/u.exec(input);
  if (!decimal) {
    throw new TableflowError(
      'KAFKA_RECORD_INVALID',
      `Value is not an exact decimal for Iceberg type '${type}'`,
    );
  }
  const negative = decimal[1] === '-';
  const whole = decimal[2]!.replace(/^0+(?=\d)/u, '');
  let fraction = decimal[3] ?? '';
  if (fraction.length > scale) {
    if (/[1-9]/u.test(fraction.slice(scale))) {
      throw new TableflowError('KAFKA_RECORD_INVALID', `Value exceeds the scale of Iceberg type '${type}'`);
    }
    fraction = fraction.slice(0, scale);
  }
  fraction = fraction.padEnd(scale, '0');
  const unscaled = `${whole}${fraction}`.replace(/^0+(?=\d)/u, '');
  if (unscaled.length > precision) {
    throw new TableflowError('KAFKA_RECORD_INVALID', `Value exceeds the precision of Iceberg type '${type}'`);
  }
  const zero = /^0+$/u.test(unscaled);
  const sign = negative && !zero ? '-' : '';
  return scale === 0 ? `${sign}${whole}` : `${sign}${whole}.${fraction}`;
}

// Avro, Protobuf and JSON can expose the same binary field through different
// Uint8Array subclasses. Use one view type, including for nested key fields.
function binaryValue(value: Uint8Array): Buffer {
  return Buffer.isBuffer(value) ? value : Buffer.from(value.buffer, value.byteOffset, value.byteLength);
}

function coerceValue(value: unknown, type: IcebergType, comparingKey = false): unknown {
  if (value === null || value === undefined) return value ?? null;
  if (typeof type === 'string') {
    if (type === 'int' || type === 'date') {
      return Number(signedInteger(integerValue(value, type), 32, type));
    }
    if (
      type === 'long' ||
      type === 'timestamp' ||
      type === 'timestamptz' ||
      type === 'timestamp_ns' ||
      type === 'timestamptz_ns'
    ) {
      return signedInteger(integerValue(value, type), 64, type);
    }
    if (type === 'time') {
      const time = integerValue(value, type);
      if (time < 0n || time >= 86_400_000_000n) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Value is outside the Iceberg time-of-day range');
      }
      return time;
    }
    if (type.startsWith('decimal(')) return coerceDecimal(value, type);
    if (type === 'boolean' && typeof value !== 'boolean') {
      throw new TableflowError('KAFKA_RECORD_INVALID', "Value is not a boolean for Iceberg type 'boolean'");
    }
    if ((type === 'float' || type === 'double') && typeof value !== 'number') {
      throw new TableflowError('KAFKA_RECORD_INVALID', `Value is not numeric for Iceberg type '${type}'`);
    }
    if (type === 'float' && Number.isFinite(value) && !Number.isFinite(Math.fround(value as number))) {
      throw new TableflowError('KAFKA_RECORD_INVALID', "Value exceeds the finite Iceberg 'float' range");
    }
    if ((type === 'string' || type === 'uuid') && typeof value !== 'string') {
      throw new TableflowError('KAFKA_RECORD_INVALID', `Value is not a string for Iceberg type '${type}'`);
    }
    if (
      (type === 'string' || type === 'uuid') &&
      typeof value === 'string' &&
      /[\uD800-\uDFFF]/u.test(value)
    ) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'String contains an unpaired Unicode surrogate');
    }
    if (type === 'binary') {
      if (!(value instanceof Uint8Array)) {
        throw new TableflowError('KAFKA_RECORD_INVALID', "Value is not binary for Iceberg type 'binary'");
      }
      return comparingKey ? binaryValue(value) : value;
    }
    const fixed = /^fixed\[(\d+)\]$/u.exec(type);
    if (fixed) {
      if (!(value instanceof Uint8Array) || value.byteLength !== Number(fixed[1])) {
        throw new TableflowError('KAFKA_RECORD_INVALID', `Value does not match Iceberg type '${type}'`);
      }
      return comparingKey ? binaryValue(value) : value;
    }
    if (type === 'unknown') {
      throw new TableflowError('KAFKA_RECORD_INVALID', "Value is not null for Iceberg type 'unknown'");
    }
    return value;
  }
  switch (type.type) {
    case 'struct': {
      if (!isStruct(value)) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Iceberg struct value did not decode to an object');
      }
      const output: Record<string, unknown> = {};
      for (const field of type.fields) {
        const item = getRecordValue(value, field.name);
        if (item === undefined || item === null) {
          if (field.required) {
            throw new TableflowError('KAFKA_RECORD_INVALID', `Required field '${field.name}' is null`);
          }
          setRecordValue(output, field.name, null);
        } else {
          setRecordValue(output, field.name, coerceValue(item, field.type, comparingKey));
        }
      }
      return output;
    }
    case 'list':
      if (!Array.isArray(value)) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Iceberg list value did not decode to an array');
      }
      return value.map((item) => {
        if ((item === null || item === undefined) && type['element-required']) {
          throw new TableflowError('KAFKA_RECORD_INVALID', 'Required Iceberg list element is null');
        }
        return coerceValue(item, type.element, comparingKey);
      });
    case 'map': {
      const entries =
        value instanceof Map ? [...value.entries()] : isStruct(value) ? Object.entries(value) : undefined;
      if (!entries) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Iceberg map value did not decode to a map');
      }
      return new Map(
        entries.map(([key, item]) => {
          if (key === null || key === undefined) {
            throw new TableflowError('KAFKA_RECORD_INVALID', 'Iceberg map keys cannot be null');
          }
          if ((item === null || item === undefined) && type['value-required']) {
            throw new TableflowError('KAFKA_RECORD_INVALID', 'Required Iceberg map value is null');
          }
          return [coerceValue(key, type.key, comparingKey), coerceValue(item, type.value, comparingKey)];
        }),
      );
    }
  }
}

// Work on supplied fields before rowForTable fills absent values with null.
// Only structs have independently supplied children. A map or list is one value.
function applyKeyFields(
  keys: Record<string, unknown>,
  fields: Record<string, unknown>,
  schema: Pick<Schema, 'fields'>,
  image?: 'before' | 'after',
  path = '',
) {
  for (const { name, type } of schema.fields) {
    if (!Object.hasOwn(keys, name)) continue;
    const key = keys[name];
    if (!Object.hasOwn(fields, name)) {
      if (image !== 'before') setRecordValue(fields, name, key);
      continue;
    }
    const value = fields[name];
    if (typeof type === 'object' && type.type === 'struct' && isStruct(key) && isStruct(value)) {
      applyKeyFields(key, value, type, image, path + name + '.');
    } else if (image && !isDeepStrictEqual(coerceValue(key, type, true), coerceValue(value, type, true))) {
      throw new TableflowError(
        'KAFKA_RECORD_INVALID',
        `Debezium key field '${path}${name}' differs from the ${image} image`,
      );
    }
  }
}

function sourceRow(key: DecodedValue | undefined, value: DecodedValue, schema: Schema, image?: 'after') {
  const fields = normalizeSourceRecord(value);
  if (key && schemaIsRecord(key.schemaType, key.schema)) {
    applyKeyFields(normalizeSourceRecord(key), fields, schema, image);
  }
  return fields;
}

function rowForTable(row: Record<string, unknown>, schema: Schema): Record<string, unknown> {
  const output: Record<string, unknown> = {};
  for (const field of schema.fields) {
    const value = getRecordValue(row, field.name);
    if (value === undefined || value === null) {
      if (field.required) {
        throw new TableflowError('KAFKA_RECORD_INVALID', `Required field '${field.name}' is null`);
      }
      setRecordValue(output, field.name, null);
    } else {
      setRecordValue(output, field.name, coerceValue(value, field.type));
    }
  }
  return output;
}

function offsetKey(topic: string, partition: number): string {
  return `${topic}\u0000${partition}`;
}

function firstSourceOffsets(...batches: (readonly KafkaConsumerRecord[])[]): Map<string, bigint> {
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

function nextSourceOffsets(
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

function checkpointAdvancedIntoBatch(
  before: ReadonlyMap<string, SourceOffset>,
  after: ReadonlyMap<string, SourceOffset>,
  records: readonly KafkaConsumerRecord[],
): boolean {
  return records.some((record) => {
    const key = offsetKey(record.topic, record.partition);
    const previous = before.get(key)?.nextOffset ?? 0n;
    const current = after.get(key)?.nextOffset;
    return current !== undefined && record.offset >= previous && record.offset < current;
  });
}

function snapshotOffsetSummary(offsets: ReadonlyMap<string, SourceOffset>): Record<string, string> {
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

function icebergOffsetSummary(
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

function offsetCommits(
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

interface SkippedRecord<Offset> {
  readonly topic: string;
  readonly partition: number;
  readonly offset: Offset;
  readonly error: string;
  readonly deadLetterTopic?: string;
}

/** Local observations captured when the progress timer expires. */
export interface TableflowStall {
  readonly operation: 'poll' | 'position' | 'materialize' | 'commit' | 'rewind';
  readonly retryAttempt: number;
  readonly assignmentRevision: number;
  readonly pendingRecords: number;
  readonly partitions: readonly {
    readonly partition: number;
    readonly nextOffset: string;
    readonly checkpoint?: string;
  }[];
}

export interface TableflowMaterializerStatus {
  readonly state: 'starting' | 'running' | 'stopped' | 'failed';
  readonly topic: string;
  readonly table: string;
  readonly recordsRead: bigint;
  readonly recordsWritten: bigint;
  readonly recordsSkipped: bigint;
  readonly lastSkippedRecord: SkippedRecord<bigint> | undefined;
  readonly tombstonesSkipped: bigint;
  readonly tombstonesDeleted: bigint;
  readonly lastCommittedAt: string | undefined;
  readonly stalledSince?: string;
  readonly stall?: TableflowStall;
  readonly lastError: string | undefined;
  readonly lastErrorCause: unknown;
  toJSON(): TableflowMaterializerStatusJson;
}

export interface TableflowMaterializerStatusJson {
  readonly state: TableflowMaterializerStatus['state'];
  readonly topic: string;
  readonly table: string;
  readonly recordsRead: string;
  readonly recordsWritten: string;
  readonly recordsSkipped: string;
  readonly lastSkippedRecord: SkippedRecord<string> | undefined;
  readonly tombstonesSkipped: string;
  readonly tombstonesDeleted: string;
  readonly lastCommittedAt: string | undefined;
  readonly stalledSince?: string;
  readonly stall?: TableflowStall;
  readonly lastError: string | undefined;
  readonly lastErrorCause: string | undefined;
}

function statusJson(status: Omit<TableflowMaterializerStatus, 'toJSON'>): TableflowMaterializerStatusJson {
  let lastErrorCause: string | undefined;
  if (status.lastErrorCause !== undefined) {
    try {
      lastErrorCause =
        status.lastErrorCause instanceof Error
          ? `${status.lastErrorCause.name}: ${status.lastErrorCause.message}`
          : String(status.lastErrorCause);
    } catch {
      lastErrorCause = 'Unprintable error';
    }
  }
  return {
    ...status,
    recordsRead: status.recordsRead.toString(),
    recordsWritten: status.recordsWritten.toString(),
    recordsSkipped: status.recordsSkipped.toString(),
    lastSkippedRecord: status.lastSkippedRecord
      ? { ...status.lastSkippedRecord, offset: status.lastSkippedRecord.offset.toString() }
      : undefined,
    tombstonesSkipped: status.tombstonesSkipped.toString(),
    tombstonesDeleted: status.tombstonesDeleted.toString(),
    lastErrorCause,
  };
}

export type TableflowMaterializerEvent =
  | { type: 'started'; topic: string; table: string }
  | { type: 'stopped'; topic: string; table: string }
  | { type: 'retry'; topic: string; attempt: number; delayMs: number; error: unknown }
  | { type: 'committed'; topic: string; records: number; written: number; at: string }
  | { type: 'stalled'; topic: string; since: string; stall: TableflowStall }
  | { type: 'resumed'; topic: string; since: string; at: string }
  | ({ type: 'skipped' } & SkippedRecord<bigint>)
  | { type: 'checkpoint_failed'; topic: string; error: unknown }
  | { type: 'failed'; topic: string; error: unknown };

export interface TableflowMaterializerMetric {
  name: 'records_read' | 'records_written' | 'records_skipped' | 'commits' | 'retries' | 'stalls';
  value: number;
  labels: Readonly<Record<string, string> & { topic: string; format: TableflowTableFormat }>;
}

export interface TableflowMaterializerObserver {
  onEvent?: (event: TableflowMaterializerEvent) => void;
  onMetric?: (metric: TableflowMaterializerMetric) => void;
}

function isAbortFailure(cause: unknown, signal?: AbortSignal): boolean {
  if (!signal?.aborted) return false;
  const seen = new Set<unknown>();
  let current = cause;
  while (current !== undefined && !seen.has(current)) {
    if (current === signal.reason) return true;
    seen.add(current);
    if (typeof current !== 'object' || current === null) return false;
    const error = current as Record<string, unknown>;
    if (error['name'] === 'AbortError' || error['code'] === 'ABORT_ERR') return true;
    current = error['cause'];
  }
  return false;
}

function retryDelayMs(attempt: number): number {
  return Math.min(30_000, 250 * 2 ** Math.min(attempt, 7));
}

export class TableflowMaterializer {
  readonly #config: TableflowMaterializerConfig;
  readonly #recordFailureStrategy: 'FAIL' | 'SKIP' | 'DEAD_LETTER';
  readonly #deadLetterTopic: string | undefined;
  readonly #kafka: KafkaClient;
  #consumer: KafkaConsumer | undefined;
  readonly #schemas: SourceSchemas;
  #catalogPromise: Promise<RestCatalog> | undefined;
  readonly #delta: DeltaTableWriter | undefined;
  #table: RestTable | undefined;
  #tableSchema: Schema | undefined;
  #icebergCheckpointSnapshotId: bigint | number | null = null;
  #state: TableflowMaterializerStatus['state'] = 'starting';
  #recordsRead = 0n;
  #recordsWritten = 0n;
  #recordsSkipped = 0n;
  #lastSkippedRecord: TableflowMaterializerStatus['lastSkippedRecord'];
  #tombstonesSkipped = 0n;
  #tombstonesDeleted = 0n;
  #sourceOffsets = new Map<string, SourceOffset>();
  #sourceClusterId: string | undefined;
  #sourceCheckpointLoaded = false;
  #hasSourceCheckpoint = false;
  #sourceOffsetsReset = false;
  #restoreAllOnRewind = false;
  readonly #startingOffsets = new Map<string, bigint>();
  readonly #staleRewinds = new Map<string, bigint>();
  #assignmentRevision = 0;
  #pendingAssignment: BatchCheckpoint | undefined;
  #polling = false;
  #lastCommittedAt: string | undefined;
  #stalledSince: string | undefined;
  #stall: TableflowStall | undefined;
  #lastError: string | undefined;
  #lastErrorCause: unknown;
  #runStarted = false;
  #closePromise: Promise<void> | undefined;
  readonly #observer: TableflowMaterializerObserver;

  constructor(config: TableflowMaterializerConfig, observer: TableflowMaterializerObserver = {}) {
    this.#config = validateConfig(config);
    this.#recordFailureStrategy = config.table.recordFailureStrategy ?? 'FAIL';
    this.#deadLetterTopic = config.table.deadLetterTopic;
    this.#observer = observer;
    this.#kafka = new KafkaClient(config.kafka);
    this.#schemas = new SourceSchemas(
      config,
      config.schemaRegistry ? new SchemaRegistryClient(config.schemaRegistry) : undefined,
    );
    if ((config.table.format ?? 'ICEBERG') === 'ICEBERG') {
      this.#delta = undefined;
    } else {
      const delta = config.delta!;
      const fileIO = delta.fileIO ?? (delta.allowLocalFileIO ? localDeltaFileIO() : undefined);
      if (!fileIO) {
        throw new TableflowError('INVALID_CONFIG', 'Delta storage needs a WritableFileIO adapter');
      }
      this.#delta = new DeltaTableWriter({
        location: delta.location,
        fileIO,
        appId: `tableflow:${config.kafka.topic}:${config.kafka.groupId}`,
        sourceTopic: config.kafka.topic,
        onCheckpointError: (error) =>
          this.#emitEvent({
            type: 'checkpoint_failed',
            topic: config.kafka.topic,
            error,
          }),
        ...(config.table.allowUncheckpointedExistingTable !== undefined && {
          allowUncheckpointedExistingTable: config.table.allowUncheckpointedExistingTable,
        }),
      });
    }
  }

  get status(): TableflowMaterializerStatus {
    const status = {
      state: this.#state,
      topic: this.#config.kafka.topic,
      table: this.#config.delta?.location ?? this.#config.table.name ?? this.#config.kafka.topic,
      recordsRead: this.#recordsRead,
      recordsWritten: this.#recordsWritten,
      recordsSkipped: this.#recordsSkipped,
      lastSkippedRecord: this.#lastSkippedRecord ? { ...this.#lastSkippedRecord } : undefined,
      tombstonesSkipped: this.#tombstonesSkipped,
      tombstonesDeleted: this.#tombstonesDeleted,
      lastCommittedAt: this.#lastCommittedAt,
      ...(this.#stalledSince === undefined ? {} : { stalledSince: this.#stalledSince, stall: this.#stall! }),
      lastError: this.#lastError,
      lastErrorCause: this.#lastErrorCause,
    };
    return Object.defineProperty(status, 'toJSON', {
      value: () => statusJson(status),
    }) as TableflowMaterializerStatus;
  }

  async run(options: { signal?: AbortSignal } = {}): Promise<void> {
    const { signal } = options;
    if (this.#runStarted) {
      throw new TableflowError('INVALID_CONFIG', 'A materializer instance can only be run once');
    }
    this.#runStarted = true;
    let runFailure: unknown;
    let hasRunFailure = false;
    const stallTimeoutMs = this.#config.stallTimeoutMs ?? 300_000;
    let stallTimer: ReturnType<typeof setTimeout> | undefined;
    let operation: TableflowStall['operation'] = 'poll';
    let retryAttempt = 0;
    let buffered: KafkaConsumerRecord[] = [];
    let active: readonly KafkaConsumerRecord[] = [];
    const watchProgress = (): void => {
      if (stallTimeoutMs === 0 || stallTimer !== undefined) return;
      const since = new Date().toISOString();
      stallTimer = setTimeout(() => {
        this.#stalledSince = since;
        const topic = this.#config.kafka.topic;
        // Never await broker I/O from the watchdog. Walk the pending records
        // only on timeout, and expose offsets without keys, headers or values.
        const pending = nextSourceOffsets(nextSourceOffsets(new Map(), active), buffered);
        const stall: TableflowStall = Object.freeze({
          operation,
          retryAttempt,
          assignmentRevision: this.#assignmentRevision,
          pendingRecords: active.length + buffered.length,
          partitions: Object.freeze(
            [...pending].map(([key, value]) => {
              const checkpoint = this.#sourceOffsets.get(key)?.nextOffset;
              return Object.freeze({
                partition: value.partition,
                nextOffset: String(value.nextOffset),
                ...(checkpoint === undefined ? {} : { checkpoint: String(checkpoint) }),
              });
            }),
          ),
        });
        this.#stall = stall;
        process.emitWarning(
          `Tableflow has made no commit progress for topic '${topic}' for ${stallTimeoutMs}ms during ${operation} (${stall.pendingRecords} pending records, retry ${retryAttempt})`,
          {
            code: 'TABLEFLOW_STALLED',
            type: 'TableflowWarning',
          },
        );
        this.#emitEvent({ type: 'stalled', topic, since, stall });
        this.#emitMetric('stalls', 1);
      }, stallTimeoutMs);
      stallTimer.unref();
    };
    const clearProgressWatch = (resumed = false): void => {
      if (stallTimer !== undefined) clearTimeout(stallTimer);
      stallTimer = undefined;
      const since = this.#stalledSince;
      this.#stalledSince = undefined;
      this.#stall = undefined;
      active = [];
      if (resumed && since !== undefined) {
        this.#emitEvent({
          type: 'resumed',
          topic: this.#config.kafka.topic,
          since,
          at: new Date().toISOString(),
        });
      }
    };
    try {
      if (signal?.aborted) {
        this.#state = 'stopped';
        this.#emitEvent({ type: 'stopped', topic: this.#config.kafka.topic, table: this.status.table });
        return;
      }
      for (;;) {
        try {
          await this.#identifyKafkaCluster(signal);
          await this.#loadExistingTable(signal);
          retryAttempt = 0;
          break;
        } catch (cause) {
          if (isAbortFailure(cause, signal) || !isRetryableMaterializationError(cause)) throw cause;
          await this.#waitForRetry(cause, retryAttempt++, signal);
        }
      }
      const consumer = this.#createConsumer(signal);
      this.#consumer = consumer;
      await consumer.subscribe([this.#config.kafka.topic]);
      this.#state = 'running';
      this.#lastError = undefined;
      this.#lastErrorCause = undefined;
      this.#emitEvent({ type: 'started', topic: this.#config.kafka.topic, table: this.status.table });
      const batchConfig =
        this.#config.table.batch ??
        (this.#config.table.writeMode === 'UPSERT'
          ? {
              maxRecords: defaultBatchRecords,
              maxBytes: defaultBatchBytes,
              maxWaitMs: defaultUpsertBatchWaitMs,
            }
          : undefined);
      const maxRecords = batchConfig?.maxRecords ?? defaultBatchRecords;
      const maxBytes = batchConfig?.maxBytes ?? defaultBatchBytes;
      const maxBufferedBytes = this.#config.maxBufferedBytes ?? defaultMaxBufferedBytes;
      const maxWaitMs = batchConfig ? (batchConfig.maxWaitMs ?? 1_000) : 0;
      let bufferedBytes = 0;
      let bufferedSince = 0;
      let bufferedRevision = this.#assignmentRevision;
      // Finish the position operation before polling, writing or committing again.
      // A partial seek must never send a discarded batch back through the writer.
      const retryPosition = async (readOrSeek: () => Promise<void>): Promise<void> => {
        for (;;) {
          try {
            await readOrSeek();
            retryAttempt = 0;
            return;
          } catch (cause) {
            if (isAbortFailure(cause, signal) || !isRetryableMaterializationError(cause)) throw cause;
            await this.#waitForRetry(cause, retryAttempt++, signal);
          }
        }
      };
      const discardBuffered = async (records: readonly KafkaConsumerRecord[]): Promise<void> => {
        operation = 'rewind';
        const first = firstSourceOffsets(records, buffered);
        await retryPosition(() => this.#rewindBatch(first, signal));
        buffered = [];
        bufferedBytes = 0;
        bufferedSince = 0;
        bufferedRevision = this.#assignmentRevision;
      };
      while (!signal?.aborted) {
        if (this.#pendingAssignment) {
          await discardBuffered([]);
          clearProgressWatch();
        }
        if (buffered.length > 0) watchProgress();
        let polled: readonly KafkaConsumerRecord[] = [];
        let pollWaitElapsed = false;
        const remainingWaitMs =
          batchConfig && buffered.length > 0 ? maxWaitMs - (Date.now() - bufferedSince) : undefined;
        if (
          (buffered.length === 0 ||
            (batchConfig && buffered.length < maxRecords && bufferedBytes < maxBytes)) &&
          (remainingWaitMs === undefined || remainingWaitMs > 0)
        ) {
          const pollTimeout = remainingWaitMs === undefined ? undefined : new AbortController();
          const timer = pollTimeout
            ? setTimeout(
                () => pollTimeout.abort(new DOMException('Batch wait elapsed', 'TimeoutError')),
                Math.min(remainingWaitMs!, 2_147_483_647),
              )
            : undefined;
          const pollSignal = pollTimeout
            ? signal
              ? AbortSignal.any([signal, pollTimeout.signal])
              : pollTimeout.signal
            : signal;
          try {
            operation = 'poll';
            this.#polling = true;
            polled = await consumer.poll(pollSignal ? { signal: pollSignal } : {});
            this.#lastError = undefined;
            this.#lastErrorCause = undefined;
          } catch (cause) {
            if (pollTimeout && !signal?.aborted && isAbortFailure(cause, pollTimeout.signal)) {
              pollWaitElapsed = true;
            } else {
              if (isAbortFailure(cause, signal) || !isRetryableMaterializationError(cause)) throw cause;
              await this.#waitForRetry(cause, retryAttempt++, signal);
              continue;
            }
          } finally {
            this.#polling = false;
            if (timer !== undefined) clearTimeout(timer);
          }
        }
        retryAttempt = 0;
        active = polled;
        operation = 'position';
        if (polled.length > 0) watchProgress();
        await retryPosition(() => this.#recordStartingOffsets(buffered, polled, signal));
        if (bufferedRevision !== this.#assignmentRevision) {
          await discardBuffered(polled);
          clearProgressWatch();
          continue;
        }
        active = [];
        if (polled.length > 0) {
          this.#recordsRead += BigInt(polled.length);
          this.#emitMetric('records_read', polled.length);
          if (buffered.length === 0) bufferedSince = Date.now();
          for (const record of polled) {
            const recordBytes = estimatedRecordBytes(record);
            if (bufferedBytes + recordBytes > maxBufferedBytes) {
              throw new TableflowError(
                'MATERIALIZATION_FAILED',
                `Kafka records exceed maxBufferedBytes (${maxBufferedBytes}); reduce consumer fetch or poll sizes, or raise the limit`,
              );
            }
            buffered.push(record);
            bufferedBytes += recordBytes;
          }
        }
        if (buffered.length === 0) continue;
        watchProgress();
        const batchExpired =
          pollWaitElapsed || (batchConfig !== undefined && Date.now() - bufferedSince >= maxWaitMs);
        if (batchConfig && buffered.length < maxRecords && bufferedBytes < maxBytes && !batchExpired)
          continue;
        // The common case fits in one commit. Hand off the buffer without copying
        // its records or walking all of their headers again to estimate the size.
        let batchRecords: KafkaConsumerRecord[];
        if (buffered.length <= maxRecords && bufferedBytes <= maxBytes) {
          batchRecords = buffered;
          buffered = [];
          bufferedBytes = 0;
        } else {
          const { count, bytes } = batchPrefix(buffered, maxRecords, maxBytes);
          batchRecords = buffered.splice(0, count);
          bufferedBytes -= bytes;
        }
        active = batchRecords;
        const recordsWrittenBefore = this.#recordsWritten;
        // A failed refresh can already have updated local offsets. Compare every
        // retry and schema change against the checkpoint used to fetch this batch.
        const batchCheckpoint = this.#checkpoint();
        let materialized = false;
        for (;;) {
          try {
            operation = 'materialize';
            if (
              !materialized &&
              (bufferedRevision !== this.#assignmentRevision ||
                !(await this.#materialize(batchRecords, batchCheckpoint, signal, bufferedRevision)))
            ) {
              await discardBuffered(batchRecords);
              clearProgressWatch();
              break;
            }
            materialized = true;
            // The batch is in the table from here on, so it is reported as committed even
            // when a rebalance leaves its Kafka offsets to the next owner.
            if (bufferedRevision !== this.#assignmentRevision) {
              await discardBuffered(batchRecords);
            } else {
              try {
                operation = 'commit';
                await consumer.commit(offsetCommits(batchRecords, this.#sourceOffsets));
              } catch (cause) {
                if (!isKafkaRebalanceError(cause)) throw cause;
                // Polling drives the consumer's rejoin. The table checkpoint already
                // contains this batch, so restore positions before polling again.
                await this.#waitForRetry(cause, retryAttempt++, signal);
                this.#restoreAllOnRewind = true;
                await discardBuffered(batchRecords);
              }
            }
            this.#lastError = undefined;
            this.#lastErrorCause = undefined;
            this.#lastCommittedAt = new Date().toISOString();
            clearProgressWatch(true);
            const written = Number(this.#recordsWritten - recordsWrittenBefore);
            this.#emitEvent({
              type: 'committed',
              topic: this.#config.kafka.topic,
              records: batchRecords.length,
              written,
              at: this.#lastCommittedAt,
            });
            this.#emitMetric('commits', 1);
            if (written > 0) this.#emitMetric('records_written', written);
            retryAttempt = 0;
            break;
          } catch (cause) {
            if (isAbortFailure(cause, signal) || !isRetryableMaterializationError(cause)) throw cause;
            await this.#waitForRetry(cause, retryAttempt++, signal);
          }
        }
        if (buffered.length === 0) bufferedSince = 0;
      }
      this.#state = 'stopped';
      this.#emitEvent({ type: 'stopped', topic: this.#config.kafka.topic, table: this.status.table });
    } catch (cause) {
      runFailure = cause;
      hasRunFailure = true;
      if (isAbortFailure(cause, signal)) {
        this.#state = 'stopped';
        this.#emitEvent({ type: 'stopped', topic: this.#config.kafka.topic, table: this.status.table });
        return;
      }
      this.#state = 'failed';
      this.#lastError = cause instanceof Error ? cause.message : String(cause);
      this.#lastErrorCause = cause instanceof Error && cause.cause !== undefined ? cause.cause : cause;
      this.#emitEvent({ type: 'failed', topic: this.#config.kafka.topic, error: cause });
      throw cause;
    } finally {
      clearProgressWatch();
      await this.#closeAfterRun(hasRunFailure, runFailure);
    }
  }

  async #closeAfterRun(hasRunFailure: boolean, runFailure: unknown): Promise<void> {
    try {
      await this.close();
    } catch (closeFailure) {
      if (!hasRunFailure) {
        this.#state = 'failed';
        this.#lastError = closeFailure instanceof Error ? closeFailure.message : String(closeFailure);
        this.#lastErrorCause =
          closeFailure instanceof Error && closeFailure.cause !== undefined
            ? closeFailure.cause
            : closeFailure;
        this.#emitEvent({ type: 'failed', topic: this.#config.kafka.topic, error: closeFailure });
        throw closeFailure;
      }
      if (runFailure instanceof Error) {
        try {
          Object.defineProperty(runFailure, 'closeError', { value: closeFailure, configurable: true });
        } catch {
          // Keep the materialization error as the primary failure.
        }
      }
    }
  }

  async #identifyKafkaCluster(signal?: AbortSignal): Promise<void> {
    signal?.throwIfAborted();
    let clusterId: string;
    try {
      clusterId = (await raceWithSignal(this.#kafka.admin.cluster.describeCluster(), signal)).clusterId;
    } catch (cause) {
      if (signal?.aborted) throw signal.reason ?? cause;
      throw new TableflowError(
        'MATERIALIZATION_FAILED',
        'Could not identify the Kafka cluster for source checkpoint safety; verify broker connectivity and DESCRIBE access on the cluster',
        { cause },
      );
    }
    signal?.throwIfAborted();
    if (!clusterId.trim()) {
      throw new TableflowError('MATERIALIZATION_FAILED', 'Kafka returned an empty cluster ID');
    }
    this.#sourceClusterId = clusterId;
    this.#delta?.setSourceClusterId(clusterId);
  }

  /** Calls `close()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  close(): Promise<void> {
    if (this.#closePromise) return this.#closePromise;
    this.#closePromise = Promise.resolve().then(async () => {
      try {
        await this.#consumer?.close();
      } finally {
        this.#kafka.disconnect();
      }
    });
    return this.#closePromise;
  }

  #checkpoint(): BatchCheckpoint {
    return {
      offsets: new Map(this.#sourceOffsets),
      reset: this.#sourceOffsetsReset,
      hasTable: this.#tableSchema !== undefined,
    };
  }

  #createConsumer(signal?: AbortSignal): KafkaConsumer {
    const configuredListener = this.#config.consumer?.rebalanceListener;
    const rebalanceListener = {
      onPartitionsRevoked: (partitions: readonly KafkaConsumerPartition[]) => {
        this.#assignmentRevision += 1;
        return configuredListener?.onPartitionsRevoked?.call(configuredListener, partitions);
      },
      onPartitionsLost: (partitions: readonly KafkaConsumerPartition[]) => {
        this.#assignmentRevision += 1;
        return configuredListener?.onPartitionsLost?.call(configuredListener, partitions);
      },
      onPartitionsAssigned: async (partitions: readonly KafkaConsumerPartition[]) => {
        // A synchronous subscription can use the startup read. Joining during
        // poll can take long enough for a previously loaded table to change.
        if ((this.#assignmentRevision > 0 || (this.#polling && this.#tableSchema)) && !signal?.aborted) {
          this.#pendingAssignment ??= this.#checkpoint();
        }
        this.#assignmentRevision += 1;
        if (!this.#hasSourceCheckpoint) {
          // The consumer reloads these positions from the group, which may have moved.
          for (const { topic, partition } of partitions) {
            this.#startingOffsets.delete(offsetKey(topic, partition));
          }
        }
        await configuredListener?.onPartitionsAssigned?.call(configuredListener, partitions);
        if (this.#pendingAssignment) {
          // A background rebalance can interrupt a table write. In that case the
          // run loop refreshes and seeks after the write has settled.
          if (this.#polling) await this.#rewindBatch(new Map(), signal);
          return;
        }
        await this.#restoreAssignedPartitions(partitions);
      },
    };
    const options = {
      ...this.#config.consumer,
      groupId: this.#config.kafka.groupId,
      enableAutoCommit: false,
      autoOffsetReset: this.#hasSourceCheckpoint
        ? 'earliest'
        : (this.#config.kafka.autoOffsetReset ?? 'earliest'),
      isolationLevel: this.#config.consumer?.isolationLevel ?? 'read_committed',
      rebalanceListener,
    } satisfies KafkaConsumerOptions & { readonly enableAutoCommit: false };
    return this.#kafka.consumer(options);
  }

  async #restoreAssignedPartitions(partitions: readonly KafkaConsumerPartition[]): Promise<void> {
    const consumer = this.#consumer;
    if (!consumer) return;
    for (const partition of partitions) {
      if (partition.topic !== this.#config.kafka.topic) continue;
      const offset = this.#resumeOffset(offsetKey(partition.topic, partition.partition));
      if (offset !== undefined) await consumer.seek(partition, offset);
    }
  }

  #batchNeedsRewind(start: BatchCheckpoint, records: readonly KafkaConsumerRecord[]): boolean {
    // A newly created table also has an empty snapshot. Preserve the configured
    // Kafka starting positions when no table existed at the start of the batch.
    const replaced =
      start.hasTable &&
      (start.reset !== this.#sourceOffsetsReset ||
        (!this.#sourceOffsetsReset &&
          [...start.offsets].some(([key, offset]) => {
            const active = this.#sourceOffsets.get(key);
            return !active || active.nextOffset < offset.nextOffset;
          })));
    if (!replaced) return checkpointAdvancedIntoBatch(start.offsets, this.#sourceOffsets, records);
    // Leaving the reset state means another worker made the first commit. Anything else
    // is a restored or emptied table, which no longer matches where this worker started.
    if (!start.reset) this.#startingOffsets.clear();
    this.#restoreAllOnRewind = true;
    return true;
  }

  /** Where the table says a partition resumes, or undefined to keep the Kafka group position. */
  #resumeOffset(key: string): bigint | undefined {
    const checkpoint = this.#sourceOffsets.get(key);
    if (checkpoint) return checkpoint.nextOffset;
    return this.#hasSourceCheckpoint ? (this.#startingOffsets.get(key) ?? 0n) : undefined;
  }

  /**
   * Remember where each partition without a table checkpoint started. A partition
   * can stay idle through the first commits, and its position is otherwise lost.
   */
  async #recordStartingOffsets(
    buffered: readonly KafkaConsumerRecord[],
    polled: readonly KafkaConsumerRecord[],
    signal?: AbortSignal,
  ): Promise<void> {
    const consumer = this.#consumer;
    const reader = consumer as (KafkaConsumer & PositionReader) | undefined;
    if (!consumer || typeof reader?.position !== 'function') return;
    let first: Map<string, bigint> | undefined;
    for (const partition of consumer.assignment) {
      const key = offsetKey(partition.topic, partition.partition);
      if (this.#sourceOffsets.has(key) || this.#startingOffsets.has(key)) continue;
      const revision = this.#assignmentRevision;
      let start: bigint;
      try {
        start = await reader.position(partition, signal ? { signal } : {});
      } catch (cause) {
        // A rebalance may remove this partition during position(). The caller
        // discards the old assignment's batch before any write.
        if (revision !== this.#assignmentRevision && !isAbortFailure(cause, signal)) return;
        throw cause;
      }
      if (revision !== this.#assignmentRevision) return;
      // position() is already past polled records. Scan them once across all partitions.
      first ??= firstSourceOffsets(buffered, polled);
      const earliest = first.get(key);
      if (earliest !== undefined && earliest < start) start = earliest;
      this.#startingOffsets.set(key, start);
    }
  }

  /** Offsets to save with a batch, including the start of assigned partitions still idle. */
  #checkpointAfter(records: readonly KafkaConsumerRecord[], hasTable: boolean): Map<string, SourceOffset> {
    const next = nextSourceOffsets(this.#sourceOffsets, records);
    if (!hasTable) return next;
    for (const { topic, partition } of this.#consumer?.assignment ?? []) {
      const key = offsetKey(topic, partition);
      const nextOffset = this.#startingOffsets.get(key);
      if (nextOffset !== undefined && !next.has(key)) next.set(key, { topic, partition, nextOffset });
    }
    return next;
  }

  async #loadExistingTable(signal?: AbortSignal): Promise<void> {
    if (this.#delta) {
      const snapshot = await this.#delta.load(signal);
      this.#sourceCheckpointLoaded = true;
      if (snapshot) {
        this.#assertSourceTopic(snapshot.sourceOffsets.values());
        this.#tableSchema = snapshot.schema;
        this.#sourceOffsets = new Map(snapshot.sourceOffsets);
        this.#hasSourceCheckpoint =
          snapshot.hasMaterializerTransaction ||
          snapshot.hasSourceOffsetFormatMarker ||
          snapshot.sourceOffsets.size > 0 ||
          snapshot.sourceOffsetsReset;
        this.#sourceOffsetsReset = snapshot.sourceOffsetsReset;
      }
      this.#sourceOffsetsReset = this.#delta.sourceOffsetsReset;
      this.#hasSourceCheckpoint ||= this.#sourceOffsetsReset;
      return;
    }
    const catalog = await this.#getCatalog();
    const namespace = this.#config.table.namespace;
    if (!(await catalog.namespaceExists(namespace))) return;
    const identifier = {
      namespace,
      name: this.#config.table.name ?? this.#config.kafka.topic,
    };
    if (!(await catalog.tableExists(identifier))) return;
    this.#table = await catalog.loadTable(identifier, { signal });
    this.#tableSchema = this.#table.schema as Schema;
    await this.#loadSourceCheckpoint(signal);
    await this.#ensureSourceTopicMarker(signal);
    await this.#ensureIcebergMergeOnRead(signal);
  }

  async #loadSourceCheckpoint(signal?: AbortSignal): Promise<void> {
    if (this.#sourceCheckpointLoaded || !this.#table) return;
    const previousOffsets = new Map(this.#sourceOffsets);
    const previousHasCheckpoint = this.#hasSourceCheckpoint;
    const previousReset = this.#sourceOffsetsReset;
    try {
      await this.#readSourceCheckpoint(signal);
      this.#sourceCheckpointLoaded = true;
    } catch (cause) {
      this.#sourceOffsets = previousOffsets;
      this.#hasSourceCheckpoint = previousHasCheckpoint;
      this.#sourceOffsetsReset = previousReset;
      throw cause;
    }
  }

  async #readSourceCheckpoint(signal?: AbortSignal): Promise<void> {
    if (!this.#table) return;
    const snapshots = this.#table.metadata.snapshots ?? [];
    const currentSnapshotId = this.#table.metadata['current-snapshot-id'];
    const snapshotLog = this.#table.metadata['snapshot-log'] ?? [];
    const resolvedSnapshotId =
      currentSnapshotId !== undefined ? currentSnapshotId : snapshotLog.at(-1)?.['snapshot-id'];
    if (currentSnapshotId === undefined && resolvedSnapshotId === undefined && snapshots.length > 0) {
      throw new TableflowError(
        'MATERIALIZATION_FAILED',
        'Cannot determine the active Iceberg snapshot for Kafka offset recovery',
      );
    }
    const noActiveSnapshot =
      resolvedSnapshotId === undefined ||
      resolvedSnapshotId === null ||
      resolvedSnapshotId === -1n ||
      Object.is(resolvedSnapshotId, -1);
    const currentSnapshot = noActiveSnapshot
      ? undefined
      : snapshots.find((snapshot) => snapshot['snapshot-id'] === resolvedSnapshotId);
    if (!noActiveSnapshot && !currentSnapshot) {
      throw new TableflowError(
        'MATERIALIZATION_FAILED',
        'The active Iceberg snapshot is missing from table metadata; Kafka offsets cannot be recovered safely',
      );
    }
    this.#icebergCheckpointSnapshotId = noActiveSnapshot ? null : (resolvedSnapshotId ?? null);
    const activeSnapshotIsEmpty = async (): Promise<boolean> => {
      if (!currentSnapshot) return true;
      const totalRecords = currentSnapshot.summary?.['total-records'];
      if (typeof totalRecords === 'string' && /^\d+$/u.test(totalRecords)) {
        return BigInt(totalRecords) === 0n;
      }
      try {
        return (await this.#table!.countRows(signal ? { signal } : {})) === 0n;
      } catch (cause) {
        throw new TableflowError(
          'MATERIALIZATION_FAILED',
          'Could not verify the active Iceberg row count for Kafka offset recovery',
          { cause },
        );
      }
    };
    const markedTopic = this.#table.properties()[SOURCE_TOPIC_PROPERTY];
    if (markedTopic !== undefined && markedTopic !== this.#config.kafka.topic) {
      throw new TableflowError(
        'MATERIALIZATION_FAILED',
        `Iceberg table is marked for Kafka topic '${markedTopic}', not configured topic '${this.#config.kafka.topic}'`,
      );
    }
    this.#assertSourceClusterId(this.#table.properties()[SOURCE_CLUSTER_ID_PROPERTY]);
    const encoded = icebergOffsetSummary(currentSnapshot, snapshots);
    if (encoded === undefined) {
      const hasRetainedCheckpoint = snapshots.some(
        (snapshot) => snapshot.summary?.[SOURCE_OFFSET_SUMMARY] !== undefined,
      );
      const legacyCheckpoint = this.#table.properties()[SOURCE_OFFSET_SUMMARY];
      if (
        this.#config.table.allowUncheckpointedExistingTable &&
        !hasRetainedCheckpoint &&
        legacyCheckpoint === undefined
      ) {
        return;
      }
      const activeTableIsEmpty = await activeSnapshotIsEmpty();
      if (hasRetainedCheckpoint || legacyCheckpoint !== undefined || markedTopic !== undefined) {
        // An empty compaction can still represent processed Kafka deletes.
        if (activeTableIsEmpty && currentSnapshot?.summary?.['operation'] !== 'replace') {
          this.#hasSourceCheckpoint = true;
          this.#sourceOffsetsReset = true;
          return;
        }
        throw new TableflowError(
          'MATERIALIZATION_FAILED',
          'The active Iceberg snapshot has no Kafka offset summary; recover the table checkpoint before continuing',
        );
      }
      if (activeTableIsEmpty && !this.#config.table.allowUncheckpointedExistingTable) {
        this.#hasSourceCheckpoint = true;
        this.#sourceOffsetsReset = true;
        return;
      }
      if (!activeTableIsEmpty && !this.#config.table.allowUncheckpointedExistingTable) {
        throw new TableflowError(
          'MATERIALIZATION_FAILED',
          'The existing Iceberg table has rows but no Kafka offset checkpoint; set table.allowUncheckpointedExistingTable to initialize it from the Kafka group position',
        );
      }
    }
    if (encoded === undefined) return;
    this.#hasSourceCheckpoint = true;
    let checkpoint: unknown;
    try {
      checkpoint = parseLosslessJson(encoded);
    } catch (cause) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Iceberg source offset checkpoint is invalid JSON', {
        cause,
      });
    }
    if (!Array.isArray(checkpoint)) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Iceberg source offset checkpoint must be an array');
    }
    if (checkpoint.length === 0) {
      const activeTableIsEmpty = await activeSnapshotIsEmpty();
      if (!activeTableIsEmpty) {
        throw new TableflowError(
          'MATERIALIZATION_FAILED',
          'The active Iceberg snapshot has an empty Kafka offset summary; recover the table checkpoint before continuing',
        );
      }
      this.#sourceOffsetsReset = true;
      return;
    }
    const seenOffsets = new Set<string>();
    for (const value of checkpoint) {
      if (typeof value !== 'object' || value === null || Array.isArray(value)) {
        throw new TableflowError(
          'KAFKA_RECORD_INVALID',
          'Iceberg source offset checkpoint has an invalid entry',
        );
      }
      const item = value as Record<string, unknown>;
      if (
        typeof item['topic'] !== 'string' ||
        !item['topic'] ||
        !Number.isSafeInteger(item['partition']) ||
        (item['partition'] as number) < 0 ||
        typeof item['nextOffset'] !== 'string' ||
        !/^\d+$/u.test(item['nextOffset'])
      ) {
        throw new TableflowError(
          'KAFKA_RECORD_INVALID',
          'Iceberg source offset checkpoint has invalid coordinates',
        );
      }
      const sourceOffset: SourceOffset = {
        topic: item['topic'],
        partition: item['partition'] as number,
        nextOffset: BigInt(item['nextOffset']),
      };
      this.#assertSourceTopic([sourceOffset]);
      const key = offsetKey(sourceOffset.topic, sourceOffset.partition);
      if (seenOffsets.has(key)) {
        throw new TableflowError(
          'KAFKA_RECORD_INVALID',
          'Iceberg source offset checkpoint contains duplicate partitions',
        );
      }
      seenOffsets.add(key);
      const previous = this.#sourceOffsets.get(key);
      if (!previous || sourceOffset.nextOffset > previous.nextOffset) {
        this.#sourceOffsets.set(key, sourceOffset);
      }
    }
  }

  async #ensureSourceTopicMarker(signal?: AbortSignal): Promise<void> {
    const table = this.#table;
    if (!table) return;
    const topic = this.#config.kafka.topic;
    const currentTopic = table.properties()[SOURCE_TOPIC_PROPERTY];
    if (currentTopic !== undefined) {
      if (currentTopic !== topic) {
        throw new TableflowError(
          'MATERIALIZATION_FAILED',
          `Iceberg table is marked for Kafka topic '${currentTopic}', not configured topic '${topic}'`,
        );
      }
    }
    const currentClusterId = table.properties()[SOURCE_CLUSTER_ID_PROPERTY];
    this.#assertSourceClusterId(currentClusterId);
    const clusterId = this.#sourceClusterId;
    if (!clusterId) {
      throw new TableflowError('MATERIALIZATION_FAILED', 'Kafka cluster identity was not loaded');
    }
    const updates = {
      ...(currentTopic === undefined && { [SOURCE_TOPIC_PROPERTY]: topic }),
      ...(currentClusterId === undefined && { [SOURCE_CLUSTER_ID_PROPERTY]: clusterId }),
    };
    if (Object.keys(updates).length === 0) return;
    try {
      this.#table = await table.updateProperties(updates, [], { signal });
    } catch (cause) {
      throw new TableflowError(
        'MATERIALIZATION_FAILED',
        `Could not save Kafka topic '${topic}' and cluster '${clusterId}' as the Iceberg table source`,
        { cause },
      );
    }
  }

  async #ensureIcebergMergeOnRead(signal?: AbortSignal): Promise<void> {
    if (!this.#config.table.icebergMergeOnRead || !this.#table) return;
    if (this.#table.metadata['format-version'] < 2) {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        'Iceberg merge-on-read requires format version 2 or later',
      );
    }
    if (this.#table.properties()['write.merge.mode'] === 'merge-on-read') return;
    this.#table = await this.#table.updateProperties({ 'write.merge.mode': 'merge-on-read' }, [], { signal });
    await this.#readIcebergCheckpoint(signal);
  }

  #assertSourceClusterId(clusterId: string | undefined): void {
    if (clusterId !== undefined && clusterId !== this.#sourceClusterId) {
      throw new TableflowError(
        'MATERIALIZATION_FAILED',
        `Table checkpoint belongs to Kafka cluster '${clusterId}', not configured cluster '${this.#sourceClusterId ?? 'unknown'}'`,
      );
    }
  }

  #assertSourceTopic(offsets: Iterable<SourceOffset>): void {
    for (const offset of offsets) {
      if (offset.topic !== this.#config.kafka.topic) {
        throw new TableflowError(
          'MATERIALIZATION_FAILED',
          `Table checkpoint belongs to Kafka topic '${offset.topic}', not configured topic '${this.#config.kafka.topic}'`,
        );
      }
    }
  }

  async #materialize(
    records: readonly KafkaConsumerRecord[],
    batchCheckpoint: BatchCheckpoint,
    signal?: AbortSignal,
    assignmentRevision = this.#assignmentRevision,
  ): Promise<boolean> {
    const mode = this.#config.table.writeMode ?? 'APPEND';
    let deltaSnapshot: DeltaTableSnapshot | undefined;
    if (this.#delta && this.#tableSchema) {
      deltaSnapshot = await this.#delta.load(signal);
      if (deltaSnapshot) {
        this.#assertSourceTopic(deltaSnapshot.sourceOffsets.values());
        this.#tableSchema = deltaSnapshot.schema;
        this.#sourceOffsets = new Map(deltaSnapshot.sourceOffsets);
        this.#hasSourceCheckpoint =
          deltaSnapshot.hasMaterializerTransaction ||
          deltaSnapshot.hasSourceOffsetFormatMarker ||
          deltaSnapshot.sourceOffsets.size > 0 ||
          deltaSnapshot.sourceOffsetsReset;
        this.#sourceOffsetsReset = deltaSnapshot.sourceOffsetsReset;
      }
    } else if (this.#table) {
      await this.#refreshIcebergCheckpoint(signal);
    }
    if (this.#batchNeedsRewind(batchCheckpoint, records)) return false;
    const staleRecord = records.find((record) => {
      const checkpoint = this.#sourceOffsets.get(offsetKey(record.topic, record.partition));
      return checkpoint !== undefined && record.offset < checkpoint.nextOffset;
    });
    if (staleRecord) {
      const key = offsetKey(staleRecord.topic, staleRecord.partition);
      const checkpoint = this.#sourceOffsets.get(key)!;
      if (this.#consumer && this.#staleRewinds.get(key) !== checkpoint.nextOffset) {
        // Another worker advanced this partition before it was assigned here, and an
        // earlier batch refreshed the checkpoint. Seek once; a repeat is a consumer fault.
        this.#staleRewinds.set(key, checkpoint.nextOffset);
        this.#restoreAllOnRewind = true;
        return false;
      }
      throw new TableflowError(
        'MATERIALIZATION_FAILED',
        `Kafka returned offset ${staleRecord.offset} for ${staleRecord.topic} partition ${staleRecord.partition}, before the table checkpoint ${checkpoint.nextOffset}`,
      );
    }

    const schemaBatch = new SchemaBatch();
    const latestSchemas = schemaBatch.latest;
    const validatedSchemaPairs = new Map<string, Schema>();
    const deleteKeySchemas = new WeakMap<object, Schema>();

    const appendRows: Record<string, unknown>[] = [];
    const latestUpsertEvents = new Map<string, MaterializedEvent>();
    const skippedRecords: RejectedRecord[] = [];
    let skippedTombstones = 0n;
    const handleInvalidRecord = (record: KafkaConsumerRecord, cause: unknown): boolean => {
      if (!(cause instanceof TableflowError) || cause.code !== 'KAFKA_RECORD_INVALID') return false;
      if (this.#recordFailureStrategy === 'FAIL') {
        throw new TableflowError(
          cause.code,
          `Kafka record at topic '${record.topic}' partition ${record.partition} offset ${record.offset}: ${cause.message}`,
          { cause },
        );
      }
      skippedRecords.push({ record, error: cause.message });
      return true;
    };
    const metadataNamesForTable = metadataNames(this.#config.table.metadataColumnNamingScheme ?? 'PORTABLE');
    const mappedSchema = (key: DecodedSchema | undefined, value: DecodedSchema) =>
      icebergSchemaForSources(
        key
          ? { format: key.schemaType, schema: key.schema, ...(key.fields && { fields: key.fields }) }
          : undefined,
        { format: value.schemaType, schema: value.schema, ...(value.fields && { fields: value.fields }) },
        metadataNamesForTable,
        mode === 'APPEND',
      );
    // Retain only the projected row or delete key while waiting to commit a batch.
    const stageUpsert = (record: KafkaConsumerRecord, row?: Record<string, unknown>) => {
      const key = row ? row['cflt_key'] : record.key === null ? null : encodedKey(record.key);
      if (typeof key !== 'string') {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'UPSERT records require a Kafka key');
      }
      const identity = `${record.topic}\u0000${record.partition}\u0000${key}`;
      latestUpsertEvents.set(identity, {
        row: row ?? { cflt_key: key, [metadataNamesForTable[1]]: record.partition },
        tombstone: row === undefined,
      });
    };
    const tableRow = (record: KafkaConsumerRecord, row: Record<string, unknown>) => {
      row['cflt_key'] = record.key === null ? null : encodedKey(record.key);
      row[metadataNamesForTable[0]] = record.topic;
      row[metadataNamesForTable[1]] = record.partition;
      row[metadataNamesForTable[2]] = record.offset;
      row[metadataNamesForTable[3]] = record.timestamp < 0n ? null : record.timestamp * 1_000n;
      row[metadataNamesForTable[4]] = record.leaderEpoch ?? null;
      return rowForTable(row, this.#tableSchema!);
    };

    for (const record of records) {
      signal?.throwIfAborted();
      if (record.value === null) {
        if (mode === 'APPEND') {
          skippedTombstones += 1n;
          continue;
        }
        try {
          if (record.key === null) {
            throw new TableflowError('KAFKA_RECORD_INVALID', 'UPSERT tombstones require a Kafka key');
          }
          const decodedKey = this.#schemas.tryDecodeAvailable(record.key, 'key', latestSchemas, signal);
          if (decodedKey instanceof Promise) await decodedKey;
          stageUpsert(record);
        } catch (cause) {
          if (handleInvalidRecord(record, cause)) continue;
          throw cause;
        }
        continue;
      }

      let value: DecodedValue;
      let key: DecodedValue | undefined;
      try {
        if (mode === 'UPSERT' && record.key === null) {
          throw new TableflowError('KAFKA_RECORD_INVALID', 'UPSERT records require a Kafka key');
        }
        const decoding = this.#schemas.decodeAvailable(record.value, 'value', latestSchemas, signal);
        const decodedValue = decoding instanceof Promise ? await decoding : decoding;
        if (!decodedValue) {
          throw new TableflowError('SCHEMA_UNSUPPORTED', 'Kafka value schema cannot be materialized');
        }
        value = decodedValue;
        const decodedKey =
          record.key !== null
            ? this.#schemas.tryDecodeAvailable(record.key, 'key', latestSchemas, signal)
            : undefined;
        key = decodedKey instanceof Promise ? await decodedKey : decodedKey;
      } catch (cause) {
        if (handleInvalidRecord(record, cause)) continue;
        throw cause;
      }
      // The before image can have a different schema from the after image.
      // Compare just the supplied key fields before replacing a pending upsert.
      if (this.#config.table.valueEnvelope === 'DEBEZIUM' && value.value === null) {
        if (key && value.deleteBefore && schemaIsRecord(key.schemaType, key.schema)) {
          try {
            const keys = normalizeSourceRecord(key);
            const before = normalizeDeleteKeys(value, value.deleteBefore, keys, key);
            if (Object.keys(before).length) {
              const definition = key.fields ?? key.schema;
              let schema = deleteKeySchemas.get(definition);
              if (!schema) {
                schema = icebergSchemaForSources(
                  undefined,
                  { format: key.schemaType, schema: key.schema, ...(key.fields && { fields: key.fields }) },
                  metadataNamesForTable,
                );
                deleteKeySchemas.set(definition, schema);
              }
              applyKeyFields(keys, before, schema, 'before');
            }
          } catch (cause) {
            if (handleInvalidRecord(record, cause)) continue;
            throw cause;
          }
        }
        stageUpsert(record);
        continue;
      }
      // Null keys contribute no values, but their nullable columns are part of the table.
      const projectedKey = key ?? (mode === 'APPEND' ? this.#schemas.appendKey : undefined);
      const schemaPair = JSON.stringify([
        projectedKey?.schemaId,
        projectedKey?.version,
        projectedKey?.protobufMessageName,
        value.schemaId,
        value.version,
        value.protobufMessageName,
      ]);
      const cached = validatedSchemaPairs.get(schemaPair);
      const validated = cached && cached === this.#tableSchema;
      let schema = validated ? cached : mappedSchema(projectedKey, value);
      let checked: Record<string, unknown> | undefined;
      if (this.#config.table.valueEnvelope === 'DEBEZIUM' && key) {
        try {
          checked = sourceRow(key, value, schema, 'after');
        } catch (cause) {
          if (handleInvalidRecord(record, cause)) continue;
          throw cause;
        }
      }
      if (!validated) {
        const resolveHistory = (keySchema: DecodedSchema | undefined) =>
          this.#schemas.historicalTargetSchema(
            schema,
            keySchema ? [value, keySchema] : [value],
            schemaBatch,
            this.#tableSchema,
            signal,
          );
        let historicalResolution = await resolveHistory(projectedKey);
        if (!projectedKey && record.key === null && this.#tableSchema) {
          const recovered = await this.#schemas.recoverAppendKey(
            this.#tableSchema,
            historicalResolution?.targetSchema ?? schema,
            latestSchemas,
            signal,
          );
          if (recovered) {
            schema = mappedSchema(recovered, value);
            historicalResolution = await resolveHistory(recovered);
          }
        }
        const ensuredDeltaSnapshot = await this.#ensureTable(
          historicalResolution?.targetSchema ?? schema,
          false,
          signal,
          deltaSnapshot,
        );
        if (ensuredDeltaSnapshot) deltaSnapshot = ensuredDeltaSnapshot;
        if (
          !this.#tableSchema ||
          (historicalResolution?.targetSchema !== this.#tableSchema &&
            !sameSchema(this.#tableSchema, schema) &&
            !(historicalResolution && schemaAllowsHistoricalProjection(this.#tableSchema, schema)))
        ) {
          throw new TableflowError(
            'SCHEMA_EVOLUTION_REQUIRED',
            `Kafka topic '${record.topic}' changed its table schema; update the table schema before continuing`,
          );
        }
        validatedSchemaPairs.set(schemaPair, this.#tableSchema);
      }
      let row: Record<string, unknown>;
      try {
        row = tableRow(record, checked ?? sourceRow(key, value, schema));
      } catch (cause) {
        if (handleInvalidRecord(record, cause)) continue;
        throw cause;
      }
      if (mode === 'APPEND') {
        appendRows.push(row);
      } else {
        stageUpsert(record, row);
      }
    }

    if (this.#batchNeedsRewind(batchCheckpoint, records)) return false;
    if (assignmentRevision !== this.#assignmentRevision) return false;

    // Gate every write, including empty checkpoints and the first group-only
    // commit. A later table retry can redeliver with the same Kafka key.
    if (this.#deadLetterTopic && skippedRecords.length > 0) {
      signal?.throwIfAborted();
      try {
        await raceWithSignal(
          publishDeadLetters(
            this.#kafka,
            this.#deadLetterTopic,
            this.#sourceClusterId!,
            this.#config.kafka.groupId,
            skippedRecords,
            signal,
          ),
          signal,
        );
      } catch (cause) {
        throw new TableflowError(
          'MATERIALIZATION_FAILED',
          `Could not publish to dead-letter topic '${this.#deadLetterTopic}'`,
          { cause },
        );
      }
      signal?.throwIfAborted();
      if (assignmentRevision !== this.#assignmentRevision) return false;
    }

    const hasTable = this.#delta ? this.#tableSchema !== undefined : this.#table !== undefined;
    const checkpoint = this.#checkpointAfter(records, hasTable);
    if (mode === 'APPEND') {
      if (appendRows.length === 0) {
        await this.#commitCheckpointOnly(checkpoint, deltaSnapshot, signal);
        this.#tombstonesSkipped += skippedTombstones;
        this.#recordSkippedRecords(skippedRecords);
        return true;
      }
      try {
        if (this.#delta) {
          const snapshot = await this.#delta.append(appendRows, checkpoint, signal, deltaSnapshot);
          this.#tableSchema = snapshot.schema;
          this.#sourceOffsets = new Map(snapshot.sourceOffsets);
        } else {
          await this.#writeIceberg(signal, async (transaction) => {
            await transaction.append(appendRows, {
              signal,
              snapshotSummary: snapshotOffsetSummary(checkpoint),
            });
          });
          this.#sourceOffsets = new Map(checkpoint);
        }
        this.#hasSourceCheckpoint = true;
        this.#sourceOffsetsReset = false;
      } catch (cause) {
        throw new TableflowError(
          'MATERIALIZATION_FAILED',
          `${this.#delta ? 'Delta' : 'Iceberg'} append failed for Kafka topic '${this.#config.kafka.topic}'`,
          { cause },
        );
      }
      this.#recordsWritten += BigInt(appendRows.length);
      this.#tombstonesSkipped += skippedTombstones;
      this.#recordSkippedRecords(skippedRecords);
      return true;
    }

    const upsertRows: Record<string, unknown>[] = [];
    const tombstoneRows: Record<string, unknown>[] = [];
    for (const { row, tombstone } of latestUpsertEvents.values()) {
      if (tombstone) tombstoneRows.push(row);
      else upsertRows.push(row);
    }

    if ((upsertRows.length === 0 && tombstoneRows.length === 0) || (upsertRows.length === 0 && !hasTable)) {
      await this.#commitCheckpointOnly(checkpoint, deltaSnapshot, signal);
      this.#recordSkippedRecords(skippedRecords);
      return true;
    }
    if (!this.#table && !this.#delta) {
      throw new TableflowError('MATERIALIZATION_FAILED', 'Iceberg table is unavailable for UPSERT writes');
    }
    const mergeColumns: [string, string] = ['cflt_key', metadataNamesForTable[1]];
    try {
      if (this.#delta) {
        const snapshot = await this.#delta.upsert(
          upsertRows,
          tombstoneRows,
          mergeColumns,
          checkpoint,
          signal,
          deltaSnapshot,
        );
        this.#tableSchema = snapshot.schema;
        this.#sourceOffsets = new Map(snapshot.sourceOffsets);
      } else {
        const tombstoneMarker = `__tableflow_tombstone_${randomUUID()}__`;
        const mergeRows = [
          ...upsertRows,
          ...tombstoneRows.map((row) => ({ ...row, [tombstoneMarker]: true })),
        ];
        await this.#writeIceberg(signal, async (transaction) => {
          const previousSnapshot = transaction.table.currentSnapshot()?.['snapshot-id'];
          await transaction.mergeInto(mergeRows, {
            keys: mergeColumns,
            signal,
            snapshotSummary: snapshotOffsetSummary(checkpoint),
            whenMatched: (_target, source) =>
              (source as Record<string, unknown>)[tombstoneMarker] === true
                ? { action: 'delete' }
                : { action: 'update', values: source },
            whenNotMatched: (source) =>
              (source as Record<string, unknown>)[tombstoneMarker] === true ? undefined : source,
          });
          if (transaction.table.currentSnapshot()?.['snapshot-id'] === previousSnapshot) {
            await transaction.append([], {
              signal,
              commitEmpty: true,
              snapshotSummary: snapshotOffsetSummary(checkpoint),
            });
          }
        });
        this.#sourceOffsets = new Map(checkpoint);
      }
      this.#hasSourceCheckpoint = true;
      this.#sourceOffsetsReset = false;
    } catch (cause) {
      throw new TableflowError(
        'MATERIALIZATION_FAILED',
        `${this.#delta ? 'Delta' : 'Iceberg'} UPSERT failed for Kafka topic '${this.#config.kafka.topic}'`,
        { cause },
      );
    }
    this.#recordsWritten += BigInt(upsertRows.length);
    this.#tombstonesDeleted += BigInt(tombstoneRows.length);
    this.#recordSkippedRecords(skippedRecords);
    return true;
  }

  async #commitCheckpointOnly(
    checkpoint: ReadonlyMap<string, SourceOffset>,
    deltaSnapshot: DeltaTableSnapshot | undefined,
    signal?: AbortSignal,
  ): Promise<void> {
    if (this.#delta && (deltaSnapshot || this.#tableSchema)) {
      const snapshot = await this.#delta.append([], checkpoint, signal, deltaSnapshot);
      this.#tableSchema = snapshot.schema;
      this.#sourceOffsets = new Map(snapshot.sourceOffsets);
      this.#hasSourceCheckpoint = true;
      this.#sourceOffsetsReset = false;
      return;
    }
    if (!this.#delta && this.#table) {
      try {
        await this.#writeIceberg(signal, async (transaction) => {
          await transaction.append([], {
            signal,
            commitEmpty: true,
            snapshotSummary: snapshotOffsetSummary(checkpoint),
          });
        });
      } catch (cause) {
        throw new TableflowError(
          'MATERIALIZATION_FAILED',
          `Iceberg offset checkpoint failed for Kafka topic '${this.#config.kafka.topic}'`,
          { cause },
        );
      }
      this.#hasSourceCheckpoint = true;
      this.#sourceOffsetsReset = false;
    } else {
      // A tombstone or rejected record can advance Kafka before a table exists.
      // The first schema load replaces local offsets with the table's empty map.
      for (const [key, offset] of checkpoint) this.#startingOffsets.set(key, offset.nextOffset);
    }
    this.#sourceOffsets = new Map(checkpoint);
  }

  #recordSkippedRecords(skipped: readonly RejectedRecord[]): void {
    for (const { record, error } of skipped) {
      this.#recordsSkipped += 1n;
      this.#lastSkippedRecord = {
        topic: record.topic,
        partition: record.partition,
        offset: record.offset,
        error,
        ...(this.#deadLetterTopic && { deadLetterTopic: this.#deadLetterTopic }),
      };
      this.#emitEvent({ type: 'skipped', ...this.#lastSkippedRecord });
    }
    if (skipped.length > 0) this.#emitMetric('records_skipped', skipped.length);
  }

  #emitEvent(event: TableflowMaterializerEvent): void {
    try {
      this.#observer.onEvent?.(event);
    } catch {
      // Observer failures must not interrupt materialization.
    }
  }

  #emitMetric(name: TableflowMaterializerMetric['name'], value: number): void {
    try {
      this.#observer.onMetric?.({
        name,
        value,
        labels: {
          topic: this.#config.kafka.topic,
          format: this.#config.table.format ?? 'ICEBERG',
        },
      });
    } catch {
      // Observer failures must not interrupt materialization.
    }
  }

  async #waitForRetry(cause: unknown, attempt: number, signal?: AbortSignal): Promise<void> {
    const delayMs = retryDelayMs(attempt);
    this.#lastError = cause instanceof Error ? cause.message : String(cause);
    this.#lastErrorCause = cause instanceof Error && cause.cause !== undefined ? cause.cause : cause;
    this.#emitEvent({
      type: 'retry',
      topic: this.#config.kafka.topic,
      attempt: attempt + 1,
      delayMs,
      error: cause,
    });
    this.#emitMetric('retries', 1);
    await delay(delayMs, undefined, signal ? { signal } : {});
  }

  async #ensureTable(
    schema: Schema,
    historicalSchema: boolean,
    signal?: AbortSignal,
    deltaSnapshot?: DeltaTableSnapshot,
  ): Promise<DeltaTableSnapshot | undefined> {
    if (this.#delta) {
      if (
        this.#tableSchema &&
        (sameSchema(this.#tableSchema, schema) ||
          (historicalSchema && schemaAllowsHistoricalProjection(this.#tableSchema, schema)))
      ) {
        return;
      }
      const snapshot = await this.#delta.ensureSchema(schema, signal, deltaSnapshot);
      this.#assertSourceTopic(snapshot.sourceOffsets.values());
      this.#tableSchema = snapshot.schema;
      this.#sourceOffsets = new Map(snapshot.sourceOffsets);
      this.#sourceCheckpointLoaded = true;
      this.#hasSourceCheckpoint =
        snapshot.hasMaterializerTransaction ||
        snapshot.hasSourceOffsetFormatMarker ||
        snapshot.sourceOffsets.size > 0 ||
        snapshot.sourceOffsetsReset;
      this.#sourceOffsetsReset = snapshot.sourceOffsetsReset;
      return snapshot;
    }
    if (!this.#table) {
      const catalog = await this.#getCatalog();
      const namespace = this.#config.table.namespace;
      const identifier = {
        namespace,
        name: this.#config.table.name ?? this.#config.kafka.topic,
      };
      if (!(await catalog.namespaceExists(namespace))) {
        try {
          await catalog.createNamespace(namespace, {}, { signal });
        } catch (cause) {
          if (!(await catalog.namespaceExists(namespace))) throw cause;
        }
      }
      if (await catalog.tableExists(identifier)) {
        this.#table = await catalog.loadTable(identifier, { signal });
      } else {
        try {
          this.#table = await catalog.createTable(identifier, mutableSchema(schema), {
            signal,
            ...(this.#config.table.icebergMergeOnRead && {
              formatVersion: 2,
              properties: { 'write.merge.mode': 'merge-on-read' },
            }),
          });
        } catch (cause) {
          if (!(await catalog.tableExists(identifier))) throw cause;
          this.#table = await catalog.loadTable(identifier, { signal });
        }
      }
      this.#tableSchema = this.#table.schema as Schema;
    }
    await this.#loadSourceCheckpoint(signal);
    await this.#ensureSourceTopicMarker(signal);
    await this.#ensureIcebergMergeOnRead(signal);
    if (!this.#tableSchema) {
      this.#tableSchema = this.#table.schema as Schema;
    }
    if (
      sameSchema(this.#tableSchema, schema) ||
      (historicalSchema && schemaAllowsHistoricalProjection(this.#tableSchema, schema))
    ) {
      return;
    }
    if (!sameSchema(this.#tableSchema, schema)) {
      try {
        this.#table = await this.#table.updateSchema(
          (update) => update.unionByNameWith(mutableSchema(schema)),
          { signal },
        );
        this.#tableSchema = this.#table.schema as Schema;
        await this.#readIcebergCheckpoint(signal);
      } catch (cause) {
        throw new TableflowError(
          'SCHEMA_EVOLUTION_REQUIRED',
          `Iceberg table schema cannot evolve to match Kafka topic '${this.#config.kafka.topic}'`,
          { cause },
        );
      }
    }
  }

  async #getCatalog(): Promise<RestCatalog> {
    if (this.#catalogPromise) {
      try {
        return await this.#catalogPromise;
      } catch (cause) {
        this.#catalogPromise = undefined;
        throw cause;
      }
    }
    const catalog = this.#config.catalog!;
    const { url, token, oauth2, ...catalogOptions } = catalog;
    const authOptions = oauth2 ? { oauth2 } : token ? { token } : {};
    const promise = RestCatalog.connect(url, { ...catalogOptions, ...authOptions });
    this.#catalogPromise = promise;
    try {
      return await promise;
    } catch (cause) {
      if (this.#catalogPromise === promise) this.#catalogPromise = undefined;
      throw cause;
    }
  }

  async #writeIceberg(
    signal: AbortSignal | undefined,
    write: (transaction: RestTransaction) => Promise<void>,
  ): Promise<void> {
    const catalog = await this.#getCatalog();
    const identifier = {
      namespace: this.#config.table.namespace,
      name: this.#config.table.name ?? this.#config.kafka.topic,
    };
    await catalog.transaction(
      identifier,
      async (transaction) => {
        const metadata = transaction.table.metadata;
        const current = metadata['current-snapshot-id'];
        const head = current === undefined ? metadata['snapshot-log']?.at(-1)?.['snapshot-id'] : current;
        const actual = head === undefined || head === null || BigInt(head) === -1n ? null : BigInt(head);
        const expected = this.#icebergCheckpointSnapshotId;
        const cached = this.#table?.metadata;
        if (
          actual !== (expected === null ? null : BigInt(expected)) ||
          (cached &&
            (metadata['table-uuid'] !== cached['table-uuid'] ||
              metadata['current-schema-id'] !== cached['current-schema-id']))
        ) {
          throw new TableflowError(
            'MATERIALIZATION_FAILED',
            'The Iceberg checkpoint changed before writing',
            {
              retryable: true,
            },
          );
        }
        await write(transaction);
      },
      { signal, retries: 0 },
    );
  }

  async #refreshIcebergCheckpoint(signal?: AbortSignal): Promise<void> {
    if (!this.#table) return;
    const catalog = await this.#getCatalog();
    this.#table = await catalog.loadTable(
      {
        namespace: this.#config.table.namespace,
        name: this.#config.table.name ?? this.#config.kafka.topic,
      },
      { signal },
    );
    this.#tableSchema = this.#table.schema as Schema;
    await this.#readIcebergCheckpoint(signal);
  }

  async #readIcebergCheckpoint(signal?: AbortSignal): Promise<void> {
    this.#sourceOffsets = new Map();
    this.#sourceCheckpointLoaded = false;
    this.#hasSourceCheckpoint = false;
    this.#sourceOffsetsReset = false;
    await this.#loadSourceCheckpoint(signal);
    await this.#ensureSourceTopicMarker(signal);
  }

  async #rewindBatch(firstOffsets: ReadonlyMap<string, bigint>, signal?: AbortSignal): Promise<void> {
    if (!this.#consumer) return;
    const revision = this.#assignmentRevision;
    const previous = this.#pendingAssignment;
    if (previous) {
      // Seek retained partitions too. After a rollback they can be idle at the
      // old end of the log, so waiting for a record would leave a permanent gap.
      if (this.#table) await this.#refreshIcebergCheckpoint(signal);
      else await this.#loadExistingTable(signal);
      this.#batchNeedsRewind(previous, []);
      this.#restoreAllOnRewind = true;
      this.#staleRewinds.clear();
    }
    for (const partition of this.#consumer.assignment) {
      if (revision !== this.#assignmentRevision) return;
      const key = offsetKey(partition.topic, partition.partition);
      const first = firstOffsets.get(key);
      if (first === undefined && !this.#restoreAllOnRewind) continue;
      const offset = this.#resumeOffset(key) ?? first;
      if (offset !== undefined) await this.#consumer.seek(partition, offset);
    }
    if (revision !== this.#assignmentRevision) return;
    this.#pendingAssignment = undefined;
    this.#restoreAllOnRewind = false;
  }
}

function localDeltaFileIO(): DeltaFileIO {
  const writeTemporary = async (path: string, bytes: Uint8Array, signal?: AbortSignal) => {
    const file = await open(path, 'wx');
    try {
      await file.writeFile(bytes, signal ? { signal } : undefined);
      await file.sync();
    } finally {
      await file.close();
    }
  };
  const syncDirectory = async (path: string) => {
    const directory = await open(dirname(path), 'r');
    try {
      await directory.sync();
    } finally {
      await directory.close();
    }
  };
  return {
    ...localFileIO,
    async writeIfAbsent(location, bytes, signal) {
      signal?.throwIfAborted();
      const filePath = location.startsWith('file:') ? fileURLToPath(location) : location;
      await mkdir(dirname(filePath), { recursive: true });
      const temporaryPath = `${filePath}.${randomUUID()}.tmp`;
      try {
        await writeTemporary(temporaryPath, bytes, signal);
        signal?.throwIfAborted();
        await link(temporaryPath, filePath);
        await syncDirectory(filePath);
        return true;
      } catch (cause) {
        if (typeof cause === 'object' && cause !== null && 'code' in cause && cause.code === 'EEXIST') {
          return false;
        }
        throw cause;
      } finally {
        await rm(temporaryPath, { force: true }).catch(() => {});
      }
    },
    async replace(location, bytes, signal) {
      signal?.throwIfAborted();
      const filePath = location.startsWith('file:') ? fileURLToPath(location) : location;
      await mkdir(dirname(filePath), { recursive: true });
      const temporaryPath = `${filePath}.${randomUUID()}.tmp`;
      try {
        await writeTemporary(temporaryPath, bytes, signal);
        await rename(temporaryPath, filePath);
        await syncDirectory(filePath);
      } finally {
        await rm(temporaryPath, { force: true }).catch(() => {});
      }
    },
  };
}
