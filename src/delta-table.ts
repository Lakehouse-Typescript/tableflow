import { randomUUID } from 'node:crypto';
import { decodeParquet, encodeParquet } from 'iceberg-typescript/parquet';
import { defineSchema } from 'iceberg-typescript';
import type { FieldDefinition, IcebergType, Schema } from 'iceberg-typescript';
import type { WritableFileIO } from 'iceberg-typescript/storage';
import { parseLosslessJson } from './confluent-json.js';
import { TableflowError } from './errors.js';
import {
  deltaSchemaFromIceberg,
  deltaSchemaMetadata,
  icebergSchemaFromDelta,
  unionIcebergSchemasByName,
} from './delta-schema.js';

const ICEBERG_SCHEMA_PROPERTY = 'tableflow.iceberg.schema';
const SOURCE_OFFSET_METADATA_PROPERTY = 'tableflow.kafka.offsets';
const SOURCE_CLUSTER_ID_PROPERTY = 'tableflow.kafka.cluster.id';
const SOURCE_MARKER_FILE = '_tableflow_source.json';
const SOURCE_CLUSTER_MARKER_FILE = '_tableflow_source_cluster.json';
const MAX_COMMIT_ATTEMPTS = 5;
const SOURCE_TXN_PREFIX = 'tableflow-source:';
const SOURCE_OFFSET_FORMAT_SUFFIX = ':source-offset-format-v1';
const SUPPORTED_DELTA_ACTIONS = new Set(['metaData', 'protocol', 'txn', 'add', 'remove', 'commitInfo']);

export interface DeltaSourceOffset {
  topic: string;
  partition: number;
  nextOffset: bigint;
}

export interface DeltaTableWriterOptions {
  location: string;
  fileIO: WritableFileIO;
  appId: string;
  sourceTopic?: string;
  sourceClusterId?: string;
  allowUncheckpointedExistingTable?: boolean;
}

interface DeltaSourceMarker {
  version: 1;
  topic: string;
}

interface DeltaSourceClusterMarker {
  version: 1;
  topic: string;
  clusterId: string;
}

interface DeltaProtocol {
  minReaderVersion: number;
  minWriterVersion: number;
  readerFeatures?: string[];
  writerFeatures?: string[];
}

interface DeltaMetadata {
  id: string;
  name?: string;
  description?: string;
  format: { provider: string; options: Record<string, string> };
  schemaString: string;
  partitionColumns: string[];
  configuration: Record<string, string>;
  createdTime?: number | bigint;
}

interface DeltaAddFile {
  path: string;
  partitionValues: Record<string, string | null>;
  size: number;
  modificationTime: number;
  dataChange: boolean;
  stats?: string;
}

export interface DeltaTableSnapshot {
  version: bigint;
  schema: Schema;
  metadata: DeltaMetadata;
  protocol: DeltaProtocol;
  activeFiles: readonly DeltaAddFile[];
  sourceOffsets: ReadonlyMap<string, DeltaSourceOffset>;
  sourceTxnOffsets: ReadonlyMap<string, DeltaSourceOffset>;
  hasMaterializerTransaction: boolean;
  hasSourceOffsetFormatMarker: boolean;
  materializerTxnVersion?: bigint;
  sourceOffsetsFromCommitInfo: boolean;
  sourceOffsetsFromMetadata: boolean;
  sourceOffsetsReset: boolean;
}

interface MutableDeltaSnapshot {
  version: bigint;
  metadata: DeltaMetadata | undefined;
  protocol: DeltaProtocol | undefined;
  activeFiles: Map<string, DeltaAddFile>;
  sourceOffsets: Map<string, DeltaSourceOffset>;
  sourceTxnOffsets: Map<string, DeltaSourceOffset>;
  hasMaterializerTransaction: boolean;
  hasSourceOffsetFormatMarker: boolean;
  materializerTxnVersion: bigint | undefined;
  sourceOffsetsFromCommitInfo: boolean;
  sourceOffsetsFromMetadata: boolean;
}

interface BuiltActions {
  actions: Record<string, unknown>[];
  stagedPaths: string[];
}

interface DeltaMergeTarget {
  partition: number;
}

function object(value: unknown): Record<string, unknown> | undefined {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return undefined;
  return value as Record<string, unknown>;
}

function mapObject(value: unknown): Record<string, unknown> | undefined {
  if (value instanceof Map) {
    const entries = [...value.entries()];
    if (!entries.every(([key]) => typeof key === 'string')) return undefined;
    return Object.fromEntries(entries) as Record<string, unknown>;
  }
  return object(value);
}

function logError(message: string, cause?: unknown): TableflowError {
  return new TableflowError(
    'MATERIALIZATION_FAILED',
    message,
    cause instanceof Error ? { cause } : undefined,
  );
}

function decodeUtf8(input: Uint8Array, label: string): string {
  try {
    return new TextDecoder('utf-8', { fatal: true }).decode(input);
  } catch (cause) {
    throw new TableflowError('KAFKA_RECORD_INVALID', `${label} is not valid UTF-8`, { cause });
  }
}

function isMissingFileError(error: unknown): boolean {
  const visited = new Set<object>();
  let current = error;
  while (typeof current === 'object' && current !== null && !visited.has(current)) {
    visited.add(current);
    const value = object(current);
    if (!value) return false;
    const metadata = object(value['$metadata']);
    const response = object(value['$response']);
    const status = value['status'] ?? value['statusCode'] ??
      metadata?.['httpStatusCode'] ?? response?.['statusCode'];
    const message = value['message'];
    if (
      value['code'] === 'ENOENT' || value['code'] === 'ENOTDIR' ||
      value['code'] === 'FILE_NOT_FOUND' ||
      value['icebergCode'] === 'FILE_NOT_FOUND' || status === 404 ||
      value['name'] === 'NoSuchKey' || value['name'] === 'NotFound' ||
      (typeof message === 'string' && /\b(?:ENOENT|ENOTDIR|404)\b/.test(message))
    ) {
      return true;
    }
    current = value['cause'];
  }
  return false;
}

function offsetKey(topic: string, partition: number): string {
  return `${topic}\u0000${partition}`;
}

function sourceTxnAppId(topic: string, partition: number): string {
  return `${SOURCE_TXN_PREFIX}${encodeURIComponent(topic)}:${partition}`;
}

function mergeSourceTransaction(
  target: Map<string, DeltaSourceOffset>,
  value: unknown,
): void {
  const txn = object(value);
  if (typeof txn?.['appId'] !== 'string') return;
  const match = /^tableflow-source:([^:]+):(\d+)$/u.exec(txn['appId']);
  if (!match) return;
  let topic: string;
  try {
    topic = decodeURIComponent(match[1]!);
  } catch {
    return;
  }
  const partition = Number(match[2]);
  const version = txn['version'];
  let nextOffset: bigint;
  try {
    if (typeof version === 'bigint' && version >= 0n) nextOffset = version;
    else if (typeof version === 'number' && Number.isSafeInteger(version) && version >= 0) {
      nextOffset = BigInt(version);
    } else if (typeof version === 'string' && /^\d+$/u.test(version)) nextOffset = BigInt(version);
    else return;
  } catch {
    return;
  }
  if (!topic || !Number.isSafeInteger(partition) || partition < 0) return;
  const sourceOffset: DeltaSourceOffset = { topic, partition, nextOffset };
  const key = offsetKey(topic, partition);
  const previous = target.get(key);
  if (!previous || sourceOffset.nextOffset > previous.nextOffset) target.set(key, sourceOffset);
}

function transactionVersion(value: unknown): bigint | undefined {
  if (typeof value === 'bigint' && value >= 0n) return value;
  if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) return BigInt(value);
  if (typeof value === 'string' && /^\d+$/u.test(value)) return BigInt(value);
  return undefined;
}

function isDeltaLong(value: unknown): boolean {
  if (typeof value === 'number') return Number.isSafeInteger(value);
  return typeof value === 'bigint' && value >= -(1n << 63n) && value <= (1n << 63n) - 1n;
}

function sourceTransactionActions(
  persisted: ReadonlyMap<string, DeltaSourceOffset>,
  next: ReadonlyMap<string, DeltaSourceOffset>,
): Record<string, unknown>[] {
  return [...next.values()]
    .filter((offset) => (persisted.get(offsetKey(offset.topic, offset.partition))?.nextOffset ?? -1n) < offset.nextOffset)
    .sort((left, right) => left.topic.localeCompare(right.topic) || left.partition - right.partition)
    .map((offset) => ({
      txn: {
        appId: sourceTxnAppId(offset.topic, offset.partition),
        version: offset.nextOffset,
        lastUpdated: Date.now(),
      },
    }));
}

function sourceCheckpointMovedBackwards(
  previous: DeltaTableSnapshot,
  current: DeltaTableSnapshot,
): boolean {
  if ((!previous.sourceOffsetsReset && current.sourceOffsetsReset) ||
    (previous.hasMaterializerTransaction && !current.hasMaterializerTransaction) ||
    (previous.hasSourceOffsetFormatMarker && !current.hasSourceOffsetFormatMarker)) {
    return true;
  }
  for (const [key, offset] of previous.sourceOffsets) {
    const next = current.sourceOffsets.get(key);
    if (!next || next.nextOffset < offset.nextOffset) return true;
  }
  return false;
}

function deltaParquetType(type: IcebergType): IcebergType {
  if (typeof type === 'string') {
    return type === 'time' || type === 'timestamp_ns' || type === 'timestamptz_ns'
      ? 'long'
      : type === 'uuid'
        ? 'string'
        : type === 'unknown'
          ? 'string'
          : type.startsWith('fixed[')
            ? 'binary'
      : type;
  }
  if (type.type === 'struct') {
    return {
      ...type,
      fields: type.fields.map((field) => ({ ...field, type: deltaParquetType(field.type) })),
    };
  }
  if (type.type === 'list') {
    return { ...type, element: deltaParquetType(type.element) };
  }
  return {
    ...type,
    key: deltaParquetType(type.key),
    value: deltaParquetType(type.value),
  };
}

function deltaParquetSchema(schema: Schema): Schema {
  return {
    ...schema,
    fields: schema.fields.map((field) => ({ ...field, type: deltaParquetType(field.type) })),
  };
}

const checkpointStringMap = {
  type: 'map',
  key: 'string',
  value: 'string',
  valueRequired: false,
} as const;

const DELTA_CHECKPOINT_SCHEMA = defineSchema([
  {
    name: 'metaData',
    required: false,
    type: {
      type: 'struct',
      fields: [
        { name: 'id', type: 'string', required: false },
        {
          name: 'format',
          type: {
            type: 'struct',
            fields: [
              { name: 'provider', type: 'string', required: false },
              { name: 'options', type: checkpointStringMap, required: false },
            ],
          },
          required: false,
        },
        { name: 'schemaString', type: 'string', required: false },
        {
          name: 'partitionColumns',
          type: { type: 'list', element: 'string', elementRequired: false },
          required: false,
        },
        { name: 'configuration', type: checkpointStringMap, required: false },
        { name: 'createdTime', type: 'long', required: false },
      ],
    },
  },
  {
    name: 'protocol',
    required: false,
    type: {
      type: 'struct',
      fields: [
        { name: 'minReaderVersion', type: 'int', required: false },
        { name: 'minWriterVersion', type: 'int', required: false },
        {
          name: 'readerFeatures',
          type: { type: 'list', element: 'string', elementRequired: false },
          required: false,
        },
        {
          name: 'writerFeatures',
          type: { type: 'list', element: 'string', elementRequired: false },
          required: false,
        },
      ],
    },
  },
  {
    name: 'txn',
    required: false,
    type: {
      type: 'struct',
      fields: [
        { name: 'appId', type: 'string', required: false },
        { name: 'version', type: 'long', required: false },
      ],
    },
  },
  {
    name: 'add',
    required: false,
    type: {
      type: 'struct',
      fields: [
        { name: 'path', type: 'string', required: false },
        { name: 'partitionValues', type: checkpointStringMap, required: false },
        { name: 'size', type: 'long', required: false },
        { name: 'modificationTime', type: 'long', required: false },
        { name: 'dataChange', type: 'boolean', required: false },
        { name: 'stats', type: 'string', required: false },
      ],
    },
  },
  {
    name: 'checkpointMetadata',
    required: false,
    type: {
      type: 'struct',
      fields: [
        { name: 'version', type: 'long', required: false },
        { name: 'tags', type: checkpointStringMap, required: false },
      ],
    },
  },
  {
    name: 'sidecar',
    required: false,
    type: {
      type: 'struct',
      fields: [
        { name: 'path', type: 'string', required: false },
        { name: 'sizeInBytes', type: 'long', required: false },
        { name: 'modificationTime', type: 'long', required: false },
        { name: 'tags', type: checkpointStringMap, required: false },
      ],
    },
  },
] satisfies FieldDefinition[]);

function hasTimestampWithoutTimezone(type: IcebergType): boolean {
  if (typeof type === 'string') return type === 'timestamp';
  if (type.type === 'struct') return type.fields.some((field) => hasTimestampWithoutTimezone(field.type));
  if (type.type === 'list') return hasTimestampWithoutTimezone(type.element);
  return hasTimestampWithoutTimezone(type.key) || hasTimestampWithoutTimezone(type.value);
}

function protocolForSchema(
  current: DeltaProtocol | undefined,
  schema: Schema,
): DeltaProtocol {
  if (!schema.fields.some((field) => hasTimestampWithoutTimezone(field.type))) {
    return current ?? { minReaderVersion: 1, minWriterVersion: 2 };
  }
  return {
    minReaderVersion: Math.max(3, current?.minReaderVersion ?? 1),
    minWriterVersion: Math.max(7, current?.minWriterVersion ?? 2),
    readerFeatures: [...new Set([...(current?.readerFeatures ?? []), 'timestampNtz'])],
    writerFeatures: [...new Set([...(current?.writerFeatures ?? []), 'timestampNtz'])],
  };
}

function tablePath(location: string, child: string): string {
  return `${location.replace(/\/+$/u, '')}/${child.replace(/^\/+/, '')}`;
}

function commitName(version: bigint): string {
  return `${version.toString().padStart(20, '0')}.json`;
}

function stringifyActions(actions: readonly Record<string, unknown>[]): Uint8Array {
  const marker = `__tableflow_bigint_${randomUUID()}_`;
  const text = actions.map((action) => JSON.stringify(action, (_key, value: unknown) =>
    typeof value === 'bigint' ? `${marker}${value.toString()}__` : value,
  ).replace(new RegExp(`"${marker}(-?\\d+)__"`, 'gu'), '$1')).join('\n');
  return new TextEncoder().encode(`${text}\n`);
}

function statsProveNoMergeMatch(
  file: DeltaAddFile,
  targets: readonly DeltaMergeTarget[],
  partitionColumn: string,
): boolean {
  if (!file.stats || targets.length === 0) return false;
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
  if (typeof minimumPartition !== 'number' || typeof maximumPartition !== 'number' ||
    !Number.isSafeInteger(minimumPartition) || !Number.isSafeInteger(maximumPartition) ||
    minimumPartition > maximumPartition) {
    return false;
  }
  for (const target of targets) {
    if (target.partition >= minimumPartition && target.partition <= maximumPartition) return false;
  }
  return true;
}

function mergeStats(
  rows: readonly Record<string, unknown>[],
  mergeColumns: readonly [string, string],
): string | undefined {
  const keys = rows.map((row) => row[mergeColumns[0]]);
  const partitions = rows.map((row) => row[mergeColumns[1]]);
  if (keys.some((key) => typeof key !== 'string') ||
    partitions.some((partition) => typeof partition !== 'number' || !Number.isSafeInteger(partition))) {
    return undefined;
  }
  const keyValues = keys as string[];
  const partitionValues = partitions as number[];
  const minKey = keyValues.reduce((min, key) => key < min ? key : min);
  const maxKey = keyValues.reduce((max, key) => key > max ? key : max);
  const minPartition = partitionValues.reduce((min, partition) => Math.min(min, partition));
  const maxPartition = partitionValues.reduce((max, partition) => Math.max(max, partition));
  return JSON.stringify({
    numRecords: rows.length,
    minValues: { [mergeColumns[0]]: minKey, [mergeColumns[1]]: minPartition },
    maxValues: { [mergeColumns[0]]: maxKey, [mergeColumns[1]]: maxPartition },
    nullCount: { [mergeColumns[0]]: 0, [mergeColumns[1]]: 0 },
  });
}

function parseCommit(text: string): Record<string, unknown>[] {
  const actions = text.split(/\r?\n/u).filter((line) => line.trim().length > 0).map((line) => {
    let parsed: unknown;
    try {
      parsed = parseLosslessJson(line);
    } catch (cause) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta transaction log contains invalid JSON', { cause });
    }
    const action = object(parsed);
    if (!action) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta transaction log action must be an object');
    }
    return action;
  });
  if (actions.length === 0) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta transaction log commit has no actions');
  }
  return actions;
}

function checkpointCovers(
  current: ReadonlyMap<string, DeltaSourceOffset>,
  target: ReadonlyMap<string, DeltaSourceOffset>,
): boolean {
  for (const [key, offset] of target) {
    if ((current.get(key)?.nextOffset ?? -1n) < offset.nextOffset) return false;
  }
  return true;
}

function mergeOffsetCheckpoint(
  target: Map<string, DeltaSourceOffset>,
  encoded: unknown,
): void {
  if (typeof encoded !== 'string') return;
  let parsed: unknown;
  try {
    parsed = JSON.parse(encoded) as unknown;
  } catch (cause) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta source checkpoint is invalid JSON', { cause });
  }
  if (!Array.isArray(parsed)) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta source checkpoint must be an array');
  }
  for (const value of parsed) {
    const item = object(value);
    if (typeof item?.['topic'] !== 'string' || !Number.isSafeInteger(item['partition']) ||
      (item['partition'] as number) < 0 || typeof item['nextOffset'] !== 'string' ||
      !/^\d+$/u.test(item['nextOffset'])) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta source checkpoint has invalid coordinates');
    }
    const offset: DeltaSourceOffset = {
      topic: item['topic'],
      partition: item['partition'] as number,
      nextOffset: BigInt(item['nextOffset']),
    };
    const key = offsetKey(offset.topic, offset.partition);
    const previous = target.get(key);
    if (!previous || offset.nextOffset > previous.nextOffset) target.set(key, offset);
  }
}

function replaceOffsetCheckpoint(
  target: Map<string, DeltaSourceOffset>,
  encoded: unknown,
): void {
  if (typeof encoded !== 'string') {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta source checkpoint must be a string');
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(encoded) as unknown;
  } catch (cause) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta source checkpoint is invalid JSON', { cause });
  }
  if (!Array.isArray(parsed)) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta source checkpoint must be an array');
  }
  const offsets = new Map<string, DeltaSourceOffset>();
  for (const value of parsed) {
    const item = object(value);
    if (typeof item?.['topic'] !== 'string' || !item['topic'] ||
      !Number.isSafeInteger(item['partition']) || (item['partition'] as number) < 0 ||
      typeof item['nextOffset'] !== 'string' || !/^\d+$/u.test(item['nextOffset'])) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta source checkpoint has invalid coordinates');
    }
    const offset: DeltaSourceOffset = {
      topic: item['topic'],
      partition: item['partition'] as number,
      nextOffset: BigInt(item['nextOffset']),
    };
    const key = offsetKey(offset.topic, offset.partition);
    if (offsets.has(key)) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta source checkpoint contains duplicate partitions');
    }
    offsets.set(key, offset);
  }
  target.clear();
  for (const [key, offset] of offsets) target.set(key, offset);
}

function mergeSourceOffsets(
  current: ReadonlyMap<string, DeltaSourceOffset>,
  next: ReadonlyMap<string, DeltaSourceOffset>,
): Map<string, DeltaSourceOffset> {
  const merged = new Map(current);
  for (const [key, offset] of next) {
    const previous = merged.get(key);
    if (!previous || offset.nextOffset > previous.nextOffset) merged.set(key, offset);
  }
  return merged;
}

function encodeOffsetCheckpoint(offsets: ReadonlyMap<string, DeltaSourceOffset>): string {
  return JSON.stringify([...offsets.values()]
    .sort((left, right) => left.topic.localeCompare(right.topic) || left.partition - right.partition)
    .map(({ topic, partition, nextOffset }) => ({ topic, partition, nextOffset: nextOffset.toString() })));
}

function validateMetadata(value: unknown): DeltaMetadata {
  const metadata = object(value);
  const format = object(metadata?.['format']);
  const options = mapObject(format?.['options']);
  const configuration = mapObject(metadata?.['configuration']);
  const createdTime = metadata?.['createdTime'];
  const validCreatedTime = typeof createdTime === 'bigint'
    ? createdTime >= -(1n << 63n) && createdTime <= (1n << 63n) - 1n
    : Number.isSafeInteger(createdTime);
  if (typeof metadata?.['id'] !== 'string' || typeof metadata['schemaString'] !== 'string' ||
    !Array.isArray(metadata['partitionColumns']) ||
    !metadata['partitionColumns'].every((column) => typeof column === 'string') ||
    (metadata['name'] !== undefined && metadata['name'] !== null && typeof metadata['name'] !== 'string') ||
    (metadata['description'] !== undefined && metadata['description'] !== null && typeof metadata['description'] !== 'string') ||
    (createdTime !== undefined && createdTime !== null && !validCreatedTime) ||
    typeof format?.['provider'] !== 'string' || !options ||
    !Object.values(options).every((item) => typeof item === 'string') || !configuration ||
    !Object.entries(configuration).every(([key, item]) => typeof key === 'string' && typeof item === 'string')) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta metadata action has invalid fields');
  }
  return {
    id: metadata['id'],
    ...(typeof metadata['name'] === 'string' && { name: metadata['name'] }),
    ...(typeof metadata['description'] === 'string' && { description: metadata['description'] }),
    format: {
      provider: format['provider'],
      options: options as Record<string, string>,
    },
    schemaString: metadata['schemaString'],
    partitionColumns: metadata['partitionColumns'] as string[],
    configuration: configuration as Record<string, string>,
    ...((typeof createdTime === 'number' && Number.isSafeInteger(createdTime) ||
      typeof createdTime === 'bigint') && { createdTime }),
  };
}

function validateProtocol(value: unknown): DeltaProtocol {
  const protocol = object(value);
  if (!protocol || !Number.isSafeInteger(protocol['minReaderVersion']) ||
    (protocol['minReaderVersion'] as number) < 1 ||
    !Number.isSafeInteger(protocol['minWriterVersion']) ||
    (protocol['minWriterVersion'] as number) < 1) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta protocol action has invalid versions');
  }
  const readerFeatures = protocol['readerFeatures'];
  const writerFeatures = protocol['writerFeatures'];
  if ((readerFeatures !== undefined && (!Array.isArray(readerFeatures) ||
      !readerFeatures.every((feature) => typeof feature === 'string'))) ||
    (writerFeatures !== undefined && (!Array.isArray(writerFeatures) ||
      !writerFeatures.every((feature) => typeof feature === 'string')))) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta protocol action has invalid feature lists');
  }
  return {
    minReaderVersion: protocol['minReaderVersion'] as number,
    minWriterVersion: protocol['minWriterVersion'] as number,
    ...(readerFeatures !== undefined && { readerFeatures: readerFeatures as string[] }),
    ...(writerFeatures !== undefined && { writerFeatures: writerFeatures as string[] }),
  };
}

function deltaBooleanProperty(configuration: Readonly<Record<string, string>>, property: string): boolean {
  const values = Object.entries(configuration)
    .filter(([key]) => key.toLowerCase() === property.toLowerCase())
    .map(([, value]) => value.trim().toLowerCase());
  if (values.length === 0) return false;
  if (values.includes('true')) return true;
  if (values.every((value) => value === 'false')) return false;
  throw new TableflowError(
    'SCHEMA_UNSUPPORTED',
    `Delta property '${property}' has an invalid boolean value`,
  );
}

function inspectDeltaSchema(schemaString: string): {
  hasTimestampNtz: boolean;
  hasDeltaWriterFieldMetadata: boolean;
} {
  let parsed: unknown;
  try {
    parsed = JSON.parse(schemaString) as unknown;
  } catch {
    // The Delta schema parser reports malformed JSON after capability checks.
    return { hasTimestampNtz: false, hasDeltaWriterFieldMetadata: false };
  }
  const schema = object(parsed);
  if (!Array.isArray(schema?.['fields'])) {
    return { hasTimestampNtz: false, hasDeltaWriterFieldMetadata: false };
  }

  let hasTimestampNtz = false;
  let hasDeltaWriterFieldMetadata = false;
  const fields = [...schema['fields']];
  const types: unknown[] = [];
  while (fields.length > 0 || types.length > 0) {
    if (fields.length > 0) {
      const field = object(fields.pop());
      if (!field) continue;
      const fieldMetadata = mapObject(field['metadata']);
      if (fieldMetadata && Object.keys(fieldMetadata).some((key) => key.toLowerCase().startsWith('delta.'))) {
        hasDeltaWriterFieldMetadata = true;
      }
      types.push(field['type']);
      continue;
    }

    const candidate = types.pop();
    if (candidate === 'timestamp_ntz') {
      hasTimestampNtz = true;
      continue;
    }
    const type = object(candidate);
    if (!type) continue;
    if (Array.isArray(type['fields'])) fields.push(...type['fields']);
    types.push(type['elementType'], type['keyType'], type['valueType']);
  }
  return { hasTimestampNtz, hasDeltaWriterFieldMetadata };
}

function validateDeltaCapabilities(snapshot: {
  protocol: DeltaProtocol | undefined;
  metadata: DeltaMetadata | undefined;
}): void {
  const protocol = snapshot.protocol;
  const metadata = snapshot.metadata;
  if (!protocol || !metadata) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta transaction log is missing protocol or metadata');
  }
  const readerFeatures = protocol.readerFeatures ?? [];
  const writerFeatures = protocol.writerFeatures ?? [];
  const timestampNtzEnabled = readerFeatures.includes('timestampNtz') &&
    writerFeatures.includes('timestampNtz') &&
    protocol.minReaderVersion === 3 && protocol.minWriterVersion === 7;
  const legacyProtocol = protocol.minReaderVersion === 1 && protocol.minWriterVersion === 2 &&
    readerFeatures.length === 0 && writerFeatures.length === 0;
  if (!legacyProtocol && (!timestampNtzEnabled ||
    readerFeatures.some((feature) => feature !== 'timestampNtz') ||
    writerFeatures.some((feature) => feature !== 'timestampNtz'))) {
    throw new TableflowError(
      'SCHEMA_UNSUPPORTED',
      `Delta protocol ${protocol.minReaderVersion}/${protocol.minWriterVersion} uses features outside the materializer's writer profile`,
    );
  }
  const schemaFeatures = inspectDeltaSchema(metadata.schemaString);
  if (schemaFeatures.hasTimestampNtz && !timestampNtzEnabled) {
    throw new TableflowError(
      'SCHEMA_UNSUPPORTED',
      "Delta schema uses 'timestamp_ntz' without the required timestampNtz protocol feature",
    );
  }
  if (metadata.format.provider !== 'parquet') {
    throw new TableflowError('SCHEMA_UNSUPPORTED', `Delta format '${metadata.format.provider}' is not Parquet`);
  }
  if (deltaBooleanProperty(metadata.configuration, 'delta.enableChangeDataFeed')) {
    throw new TableflowError(
      'SCHEMA_UNSUPPORTED',
      'Delta change data feed requires CDC files in every data commit',
    );
  }
  const hasDeltaConstraints = Object.keys(metadata.configuration)
    .some((key) => key.toLowerCase().startsWith('delta.constraints.'));
  if (hasDeltaConstraints || schemaFeatures.hasDeltaWriterFieldMetadata) {
    throw new TableflowError(
      'SCHEMA_UNSUPPORTED',
      'Delta schema contains column constraints or writer metadata that this materializer cannot enforce',
    );
  }
  if (metadata.partitionColumns.length > 0) {
    throw new TableflowError('SCHEMA_UNSUPPORTED', 'Delta table partition columns require partitioned file output');
  }
}

function mutableFromSnapshot(snapshot: DeltaTableSnapshot): MutableDeltaSnapshot {
  return {
    version: snapshot.version,
    metadata: snapshot.metadata,
    protocol: snapshot.protocol,
    activeFiles: new Map(snapshot.activeFiles.map((file) => [file.path, file])),
    sourceOffsets: new Map(snapshot.sourceOffsets),
    sourceTxnOffsets: new Map(snapshot.sourceTxnOffsets),
    hasMaterializerTransaction: snapshot.hasMaterializerTransaction,
    hasSourceOffsetFormatMarker: snapshot.hasSourceOffsetFormatMarker,
    materializerTxnVersion: snapshot.materializerTxnVersion,
    sourceOffsetsFromCommitInfo: snapshot.sourceOffsetsFromCommitInfo,
    sourceOffsetsFromMetadata: snapshot.sourceOffsetsFromMetadata,
  };
}

function applyActions(
  mutable: MutableDeltaSnapshot,
  actions: readonly Record<string, unknown>[],
  materializerAppId: string,
): void {
  for (const action of actions) {
    const keys = Object.keys(action);
    if (keys.length !== 1) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta transaction log action must have one action type');
    }
    if (!SUPPORTED_DELTA_ACTIONS.has(keys[0]!)) {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        `Delta action '${keys[0]}' is outside the materializer's writer profile`,
      );
    }
  }
  const materializerCommit = actions.some((action) =>
    object(action['txn'])?.['appId'] === materializerAppId);
  const sourceOffsetFormatAppId = `${materializerAppId}${SOURCE_OFFSET_FORMAT_SUFFIX}`;
  for (const action of actions) {
    if (action['metaData'] !== undefined) {
      const metadata = validateMetadata(action['metaData']);
      mutable.metadata = metadata;
      const encodedOffsets = metadata.configuration[SOURCE_OFFSET_METADATA_PROPERTY];
      if (encodedOffsets !== undefined) {
        replaceOffsetCheckpoint(mutable.sourceOffsets, encodedOffsets);
        mutable.sourceOffsetsFromMetadata = true;
        mutable.sourceOffsetsFromCommitInfo = false;
      } else {
        mutable.sourceOffsets.clear();
        mutable.sourceOffsetsFromMetadata = false;
        mutable.sourceOffsetsFromCommitInfo = false;
      }
    }
    if (action['protocol'] !== undefined) mutable.protocol = validateProtocol(action['protocol']);
    if (Object.hasOwn(action, 'add')) {
      const add = object(action['add']);
      if (!add) throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta add action must be an object');
      const partitionValues = mapObject(add['partitionValues']);
      const size = checkpointNumber(add['size']);
      const modificationTime = checkpointSignedNumber(add['modificationTime']);
      if (!partitionValues || !Object.values(partitionValues).every((value) =>
          value === null || typeof value === 'string') ||
        size === undefined || modificationTime === undefined || typeof add['dataChange'] !== 'boolean') {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta add action has invalid fields');
      }
      const path = validateDeltaFilePath(add['path'], 'add action');
      if (['deletionVector', 'baseRowId', 'defaultRowCommitVersion'].some((key) =>
        add[key] !== undefined && add[key] !== null)) {
        throw new TableflowError(
          'SCHEMA_UNSUPPORTED',
          'Delta add action contains deletion vector or row tracking metadata outside the writer profile',
        );
      }
      mutable.activeFiles.set(path, {
        path,
        partitionValues: partitionValues as Record<string, string | null>,
        size,
        modificationTime,
        dataChange: add['dataChange'],
        ...(typeof add['stats'] === 'string' && { stats: add['stats'] }),
      });
    }
    if (Object.hasOwn(action, 'remove')) {
      const remove = object(action['remove']);
      if (!remove || typeof remove['dataChange'] !== 'boolean' ||
        (remove['deletionTimestamp'] !== undefined && remove['deletionTimestamp'] !== null &&
          checkpointSignedNumber(remove['deletionTimestamp']) === undefined)) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta remove action has invalid fields');
      }
      const path = validateDeltaFilePath(remove['path'], 'remove action');
      if (remove['extendedFileMetadata'] !== undefined && typeof remove['extendedFileMetadata'] !== 'boolean') {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta remove action has invalid extended file metadata');
      }
      if (['deletionVector', 'baseRowId', 'defaultRowCommitVersion'].some((key) =>
        remove[key] !== undefined && remove[key] !== null)) {
        throw new TableflowError(
          'SCHEMA_UNSUPPORTED',
          'Delta remove action contains deletion vector or row tracking metadata outside the writer profile',
        );
      }
      mutable.activeFiles.delete(path);
    }
    const commitInfo = Object.hasOwn(action, 'commitInfo') ? object(action['commitInfo']) : undefined;
    if (Object.hasOwn(action, 'commitInfo') && !commitInfo) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta commitInfo action must be an object');
    }
    if (commitInfo && materializerCommit && !mutable.hasSourceOffsetFormatMarker &&
      !mutable.sourceOffsetsFromMetadata && typeof commitInfo['userMetadata'] === 'string') {
      mergeOffsetCheckpoint(mutable.sourceOffsets, commitInfo['userMetadata']);
      mutable.sourceOffsetsFromCommitInfo = true;
    }
    const txn = Object.hasOwn(action, 'txn') ? object(action['txn']) : undefined;
    if (Object.hasOwn(action, 'txn') && (!txn || typeof txn['appId'] !== 'string' ||
      !txn['appId'] || !isDeltaLong(txn['version']))) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta transaction action has invalid fields');
    }
    if (txn?.['appId'] === sourceOffsetFormatAppId && transactionVersion(txn['version']) !== undefined) {
      mutable.hasSourceOffsetFormatMarker = true;
    }
    if (txn?.['appId'] === materializerAppId) {
      const version = transactionVersion(txn['version']);
      if (version === undefined) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta Tableflow transaction has an invalid version');
      }
      mutable.hasMaterializerTransaction = true;
      if (mutable.materializerTxnVersion === undefined || version > mutable.materializerTxnVersion) {
        mutable.materializerTxnVersion = version;
      }
    }
    if (action['txn'] !== undefined) {
      if (!mutable.hasSourceOffsetFormatMarker && !mutable.sourceOffsetsFromMetadata &&
        !mutable.sourceOffsetsFromCommitInfo) {
        mergeSourceTransaction(mutable.sourceOffsets, action['txn']);
      }
      mergeSourceTransaction(mutable.sourceTxnOffsets, action['txn']);
    }
  }
}

function snapshotFromMutable(mutable: MutableDeltaSnapshot): DeltaTableSnapshot {
  validateDeltaCapabilities(mutable);
  const metadata = mutable.metadata!;
  const schema = icebergSchemaFromDelta(
    metadata.schemaString,
    metadata.configuration[ICEBERG_SCHEMA_PROPERTY],
  );
  return {
    version: mutable.version,
    schema,
    metadata,
    protocol: mutable.protocol!,
    activeFiles: [...mutable.activeFiles.values()],
    sourceOffsets: new Map(mutable.sourceOffsets),
    sourceTxnOffsets: new Map(mutable.sourceTxnOffsets),
    hasMaterializerTransaction: mutable.hasMaterializerTransaction,
    hasSourceOffsetFormatMarker: mutable.hasSourceOffsetFormatMarker,
    ...(mutable.materializerTxnVersion !== undefined && {
      materializerTxnVersion: mutable.materializerTxnVersion,
    }),
    sourceOffsetsFromCommitInfo: mutable.sourceOffsetsFromCommitInfo,
    sourceOffsetsFromMetadata: mutable.sourceOffsetsFromMetadata,
    sourceOffsetsReset: mutable.hasSourceOffsetFormatMarker && mutable.hasMaterializerTransaction &&
      mutable.sourceOffsetsFromMetadata && mutable.sourceOffsets.size === 0 && mutable.activeFiles.size === 0,
  };
}

function actionPathToLocation(location: string, actionPath: string): string {
  const decoded = decodeURIComponent(actionPath);
  if (/^[a-z][a-z\d+.-]*:/iu.test(decoded) || decoded.startsWith('/')) return decoded;
  return tablePath(location, decoded);
}

function validateDeltaFilePath(value: unknown, label: string): string {
  if (typeof value !== 'string' || !value.trim() || value.includes('\u0000')) {
    throw new TableflowError('KAFKA_RECORD_INVALID', `Delta ${label} has an invalid path`);
  }
  try {
    const decoded = decodeURIComponent(value);
    if (!decoded || decoded.includes('\u0000')) throw new URIError('Invalid file path');
  } catch (cause) {
    throw new TableflowError('KAFKA_RECORD_INVALID', `Delta ${label} has an invalid URI path`, { cause });
  }
  return value;
}

function checkpointNumber(value: unknown): number | undefined {
  if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) return value;
  if (typeof value === 'bigint' && value >= 0n && value <= BigInt(Number.MAX_SAFE_INTEGER)) {
    return Number(value);
  }
  return undefined;
}

function checkpointSignedNumber(value: unknown): number | undefined {
  if (typeof value === 'number' && Number.isSafeInteger(value)) return value;
  if (typeof value === 'bigint' && value >= BigInt(Number.MIN_SAFE_INTEGER) &&
    value <= BigInt(Number.MAX_SAFE_INTEGER)) return Number(value);
  return undefined;
}

function checkpointActions(row: unknown): Record<string, unknown>[] {
  const checkpointRow = object(row);
  if (!checkpointRow) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta checkpoint row must be an object');
  }
  const checkpointMetadata = object(checkpointRow['checkpointMetadata']);
  const sidecar = object(checkpointRow['sidecar']);
  if ((checkpointRow['checkpointMetadata'] !== undefined && checkpointRow['checkpointMetadata'] !== null &&
      !checkpointMetadata) ||
    (checkpointRow['sidecar'] !== undefined && checkpointRow['sidecar'] !== null && !sidecar)) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta checkpoint has invalid V2 action fields');
  }
  if (checkpointMetadata || sidecar) {
    throw new TableflowError(
      'SCHEMA_UNSUPPORTED',
      'Delta V2 checkpoints are not supported by this reader; recovery needs a classic V1 checkpoint or matching JSON commits',
    );
  }
  const populatedActions = ['metaData', 'protocol', 'txn', 'add']
    .filter((key) => checkpointRow[key] !== undefined && checkpointRow[key] !== null);
  if (populatedActions.length !== 1) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta checkpoint row must contain one action');
  }
  const actions: Record<string, unknown>[] = [];
  const metadataValue = checkpointRow['metaData'];
  if (metadataValue !== undefined && metadataValue !== null) {
    const metadata = object(metadataValue);
    if (!metadata) throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta checkpoint metadata must be an object');
    const format = object(metadata['format']);
    const options = mapObject(format?.['options']);
    const configuration = mapObject(metadata['configuration']);
    if (!format || !options || !configuration) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta checkpoint metadata has invalid fields');
    }
    actions.push({
      metaData: {
        ...metadata,
        format: {
          ...format,
          options,
        },
        configuration,
      },
    });
  }
  const protocolValue = checkpointRow['protocol'];
  if (protocolValue !== undefined && protocolValue !== null) {
    const protocol = object(protocolValue);
    if (!protocol) throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta checkpoint protocol must be an object');
    const normalized = { ...protocol };
    if (normalized['readerFeatures'] === null) delete normalized['readerFeatures'];
    if (normalized['writerFeatures'] === null) delete normalized['writerFeatures'];
    actions.push({ protocol: normalized });
  }
  const txnValue = checkpointRow['txn'];
  if (txnValue !== undefined && txnValue !== null) {
    const txn = object(txnValue);
    if (!txn) throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta checkpoint transaction must be an object');
    actions.push({ txn });
  }
  const addValue = checkpointRow['add'];
  if (addValue !== undefined && addValue !== null) {
    const add = object(addValue);
    if (!add) throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta checkpoint add action must be an object');
    const size = checkpointNumber(add['size']);
    const modificationTime = checkpointSignedNumber(add['modificationTime']);
    const partitionValues = mapObject(add['partitionValues']);
    if (size === undefined || modificationTime === undefined ||
      typeof add['dataChange'] !== 'boolean' || !partitionValues) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta checkpoint add action has invalid fields');
    }
    actions.push({
      add: {
        path: add['path'],
        partitionValues,
        size,
        modificationTime,
        dataChange: add['dataChange'],
        ...(typeof add['stats'] === 'string' && { stats: add['stats'] }),
      },
    });
  }
  return actions;
}

export class DeltaTableWriter {
  readonly #location: string;
  readonly #fileIO: WritableFileIO;
  readonly #appId: string;
  readonly #sourceTopic: string;
  #sourceClusterId: string | undefined;
  readonly #allowUncheckpointedExistingTable: boolean;
  #sourceMarkerLoaded = false;
  #sourceMarker: DeltaSourceMarker | undefined;
  #sourceClusterMarkerLoaded = false;
  #sourceClusterMarker: DeltaSourceClusterMarker | undefined;
  #sourceOffsetsReset = false;
  #snapshotCache: DeltaTableSnapshot | undefined;

  constructor(options: DeltaTableWriterOptions) {
    if (!options.location.trim()) {
      throw new TableflowError('INVALID_CONFIG', 'Delta table location must be non-empty');
    }
    if (!options.appId.trim()) {
      throw new TableflowError('INVALID_CONFIG', 'Delta transaction app ID must be non-empty');
    }
    const sourceTopic = options.sourceTopic ?? options.appId;
    if (!sourceTopic.trim()) {
      throw new TableflowError('INVALID_CONFIG', 'Delta source topic must be non-empty');
    }
    if (!options.fileIO.listFiles) {
      throw new TableflowError('INVALID_CONFIG', 'Delta materialization needs a WritableFileIO adapter with listFiles');
    }
    this.#location = options.location.replace(/\/+$/u, '');
    this.#fileIO = options.fileIO;
    this.#appId = options.appId;
    this.#sourceTopic = sourceTopic;
    if (options.sourceClusterId !== undefined) this.setSourceClusterId(options.sourceClusterId);
    this.#allowUncheckpointedExistingTable = options.allowUncheckpointedExistingTable ?? false;
  }

  setSourceClusterId(clusterId: string): void {
    if (!clusterId.trim()) {
      throw new TableflowError('INVALID_CONFIG', 'Kafka source cluster ID must be non-empty');
    }
    if (this.#sourceClusterMarker && this.#sourceClusterMarker.clusterId !== clusterId) {
      throw new TableflowError(
        'MATERIALIZATION_FAILED',
        `Delta location is marked for Kafka cluster '${this.#sourceClusterMarker.clusterId}', not configured cluster '${clusterId}'`,
      );
    }
    this.#sourceClusterId = clusterId;
  }

  get sourceOffsetsReset(): boolean {
    return this.#sourceOffsetsReset;
  }

  async load(signal?: AbortSignal): Promise<DeltaTableSnapshot | undefined> {
    return this.#loadSnapshot(signal);
  }

  async #loadSourceMarker(signal?: AbortSignal): Promise<DeltaSourceMarker | undefined> {
    if (this.#sourceMarkerLoaded) return this.#sourceMarker;
    const path = tablePath(this.#location, SOURCE_MARKER_FILE);
    try {
      const parsed = parseLosslessJson(decodeUtf8(
        await this.#fileIO.read(path, signal),
        'Delta source marker',
      ));
      const marker = object(parsed);
      const version = marker?.['version'];
      const topic = marker?.['topic'];
      if (version !== 1 || typeof topic !== 'string' || !topic) {
        throw new TableflowError('SCHEMA_UNSUPPORTED', 'Delta source marker has an unsupported format');
      }
      if (topic !== this.#sourceTopic) {
        throw new TableflowError(
          'MATERIALIZATION_FAILED',
          `Delta location is marked for Kafka topic '${topic}', not configured topic '${this.#sourceTopic}'`,
        );
      }
      this.#sourceMarker = { version: 1, topic };
      this.#sourceMarkerLoaded = true;
      return this.#sourceMarker;
    } catch (cause) {
      if (isMissingFileError(cause)) {
        this.#sourceMarkerLoaded = true;
        return undefined;
      }
      if (cause instanceof TableflowError) throw cause;
      throw logError('Could not read the Delta source marker', cause);
    }
  }

  async #ensureSourceMarker(signal?: AbortSignal): Promise<void> {
    if (await this.#loadSourceMarker(signal)) return;
    const marker: DeltaSourceMarker = { version: 1, topic: this.#sourceTopic };
    const path = tablePath(this.#location, SOURCE_MARKER_FILE);
    try {
      await this.#fileIO.write(path, new TextEncoder().encode(JSON.stringify(marker)), signal);
      this.#sourceMarker = marker;
      this.#sourceMarkerLoaded = true;
    } catch (cause) {
      this.#sourceMarkerLoaded = false;
      if (await this.#loadSourceMarker(signal)) return;
      throw logError('Could not persist the Delta source marker', cause);
    }
  }

  async #loadSourceClusterMarker(signal?: AbortSignal): Promise<DeltaSourceClusterMarker | undefined> {
    if (this.#sourceClusterMarkerLoaded) return this.#sourceClusterMarker;
    const path = tablePath(this.#location, SOURCE_CLUSTER_MARKER_FILE);
    try {
      const parsed = parseLosslessJson(decodeUtf8(
        await this.#fileIO.read(path, signal),
        'Delta source cluster marker',
      ));
      const marker = object(parsed);
      const version = marker?.['version'];
      const topic = marker?.['topic'];
      const clusterId = marker?.['clusterId'];
      if (version !== 1 || typeof topic !== 'string' || !topic ||
        typeof clusterId !== 'string' || !clusterId.trim()) {
        throw new TableflowError('SCHEMA_UNSUPPORTED', 'Delta source cluster marker has an unsupported format');
      }
      if (topic !== this.#sourceTopic) {
        throw new TableflowError(
          'MATERIALIZATION_FAILED',
          `Delta location is marked for Kafka topic '${topic}', not configured topic '${this.#sourceTopic}'`,
        );
      }
      if (this.#sourceClusterId !== undefined && clusterId !== this.#sourceClusterId) {
        throw new TableflowError(
          'MATERIALIZATION_FAILED',
          `Delta location is marked for Kafka cluster '${clusterId}', not configured cluster '${this.#sourceClusterId}'`,
        );
      }
      this.#sourceClusterMarker = { version: 1, topic, clusterId };
      this.#sourceClusterMarkerLoaded = true;
      return this.#sourceClusterMarker;
    } catch (cause) {
      if (isMissingFileError(cause)) {
        this.#sourceClusterMarkerLoaded = true;
        return undefined;
      }
      if (cause instanceof TableflowError) throw cause;
      throw logError('Could not read the Delta source cluster marker', cause);
    }
  }

  async #ensureSourceClusterMarker(signal?: AbortSignal): Promise<void> {
    if (await this.#loadSourceClusterMarker(signal)) return;
    const clusterId = this.#sourceClusterId;
    if (!clusterId) return;
    const marker: DeltaSourceClusterMarker = {
      version: 1,
      topic: this.#sourceTopic,
      clusterId,
    };
    const path = tablePath(this.#location, SOURCE_CLUSTER_MARKER_FILE);
    try {
      await this.#fileIO.write(path, new TextEncoder().encode(JSON.stringify(marker)), signal);
      this.#sourceClusterMarker = marker;
      this.#sourceClusterMarkerLoaded = true;
    } catch (cause) {
      this.#sourceClusterMarkerLoaded = false;
      if (await this.#loadSourceClusterMarker(signal)) return;
      throw logError('Could not persist the Delta source cluster marker', cause);
    }
  }

  async #applySourceMarker(
    snapshot: DeltaTableSnapshot,
    signal?: AbortSignal,
  ): Promise<DeltaTableSnapshot> {
    const marker = await this.#loadSourceMarker(signal);
    const clusterMarker = await this.#loadSourceClusterMarker(signal);
    const recordedClusterId = snapshot.metadata.configuration[SOURCE_CLUSTER_ID_PROPERTY];
    if (recordedClusterId !== undefined && this.#sourceClusterId !== undefined &&
      recordedClusterId !== this.#sourceClusterId) {
      throw new TableflowError(
        'MATERIALIZATION_FAILED',
        `Delta table is marked for Kafka cluster '${recordedClusterId}', not configured cluster '${this.#sourceClusterId}'`,
      );
    }
    for (const offset of [...snapshot.sourceOffsets.values(), ...snapshot.sourceTxnOffsets.values()]) {
      if (offset.topic !== this.#sourceTopic) {
        throw new TableflowError(
          'MATERIALIZATION_FAILED',
          `Delta checkpoint belongs to Kafka topic '${offset.topic}', not configured topic '${this.#sourceTopic}'`,
        );
      }
    }
    const hasSourceCheckpoint = snapshot.hasMaterializerTransaction ||
      snapshot.hasSourceOffsetFormatMarker || snapshot.sourceOffsets.size > 0 ||
      snapshot.sourceTxnOffsets.size > 0;
    if (clusterMarker || marker || hasSourceCheckpoint || recordedClusterId !== undefined) {
      if (clusterMarker && recordedClusterId !== undefined &&
        clusterMarker.clusterId !== recordedClusterId) {
        throw new TableflowError(
          'MATERIALIZATION_FAILED',
          `Delta source marker cluster '${clusterMarker.clusterId}' does not match table metadata cluster '${recordedClusterId}'`,
        );
      }
      if (hasSourceCheckpoint || clusterMarker || recordedClusterId !== undefined) {
        await this.#ensureSourceMarker(signal);
      }
      await this.#ensureSourceClusterMarker(signal);
    }
    if (!marker) {
      if (!hasSourceCheckpoint && !this.#allowUncheckpointedExistingTable) {
        if (snapshot.activeFiles.length > 0) {
          throw new TableflowError(
            'MATERIALIZATION_FAILED',
            'The existing Delta table has data but no Kafka offset checkpoint; set table.allowUncheckpointedExistingTable to initialize it from the Kafka group position',
          );
        }
        this.#sourceOffsetsReset = true;
      } else {
        this.#sourceOffsetsReset = snapshot.sourceOffsetsReset;
      }
      await this.#ensureSourceMarker(signal);
      await this.#ensureSourceClusterMarker(signal);
      return this.#sourceOffsetsReset ? { ...snapshot, sourceOffsetsReset: true } : snapshot;
    }
    if (hasSourceCheckpoint) {
      this.#sourceOffsetsReset = snapshot.sourceOffsetsReset;
      return snapshot;
    }
    if (snapshot.activeFiles.length > 0) {
      throw new TableflowError(
        'MATERIALIZATION_FAILED',
        `Delta location for Kafka topic '${marker.topic}' has data but no active source checkpoint; recover the table checkpoint before continuing`,
      );
    }
    this.#sourceOffsetsReset = true;
    return { ...snapshot, sourceOffsetsReset: true };
  }

  async ensureSchema(
    schema: Schema,
    signal?: AbortSignal,
    loadedSnapshot?: DeltaTableSnapshot,
  ): Promise<DeltaTableSnapshot> {
    let snapshot = loadedSnapshot ?? await this.#loadSnapshot(signal);
    if (!snapshot) {
      const metadata = this.#metadataForSchema(schema);
      try {
        await this.#fileIO.write(
          tablePath(this.#location, `_delta_log/${commitName(0n)}`),
          stringifyActions([
            { commitInfo: this.#commitInfo('CREATE TABLE') },
            { protocol: protocolForSchema(undefined, schema) },
            { metaData: metadata },
          ]),
          signal,
        );
        const created = await this.#loadSnapshot(signal);
        if (!created) throw logError('Delta table was initialized without a readable snapshot');
        return created;
      } catch (cause) {
        snapshot = await this.#loadSnapshot(signal);
        if (!snapshot) {
          throw logError('Could not initialize the Delta table transaction log', cause);
        }
      }
    }

  validateDeltaCapabilities(snapshot);
    const stored = snapshot.metadata.configuration[ICEBERG_SCHEMA_PROPERTY];
    const current = icebergSchemaFromDelta(snapshot.metadata.schemaString, stored);
    const merged = unionIcebergSchemasByName(current, schema);
    if (JSON.stringify(merged) !== JSON.stringify(current)) {
      return this.#commitWithRetry(
        undefined,
        async (latest) => {
          const latestSchema = unionIcebergSchemasByName(
            icebergSchemaFromDelta(
              latest.metadata.schemaString,
              latest.metadata.configuration[ICEBERG_SCHEMA_PROPERTY],
            ),
            schema,
          );
          const metadata = {
            ...latest.metadata,
            schemaString: JSON.stringify(deltaSchemaFromIceberg(latestSchema)),
            configuration: {
              ...latest.metadata.configuration,
              ...deltaSchemaMetadata(latestSchema),
              ...(this.#sourceClusterId && {
                [SOURCE_CLUSTER_ID_PROPERTY]: this.#sourceClusterId,
              }),
              ...(latest.sourceOffsets.size > 0 && {
                [SOURCE_OFFSET_METADATA_PROPERTY]: encodeOffsetCheckpoint(latest.sourceOffsets),
              }),
            },
          };
          const protocol = protocolForSchema(latest.protocol, latestSchema);
          return {
            actions: [
              ...(JSON.stringify(protocol) !== JSON.stringify(latest.protocol)
                ? [{ protocol }]
                : []),
              { metaData: metadata },
            ],
            stagedPaths: [],
          };
        },
        'UPDATE SCHEMA',
        signal,
        snapshot,
      );
    }
    return snapshot;
  }

  async append(
    rows: readonly Record<string, unknown>[],
    checkpoint: ReadonlyMap<string, DeltaSourceOffset>,
    signal?: AbortSignal,
    loadedSnapshot?: DeltaTableSnapshot,
  ): Promise<DeltaTableSnapshot> {
    return this.#commitWithRetry(
      checkpoint,
      async (snapshot) => {
        const staged = rows.length > 0
          ? await this.#writeDataFile(rows, snapshot.schema, signal)
          : undefined;
        return {
          actions: staged ? [{ add: staged.add }] : [],
          stagedPaths: staged ? [staged.fullPath] : [],
        };
      },
      'APPEND',
      signal,
      loadedSnapshot,
    );
  }

  async upsert(
    rows: readonly Record<string, unknown>[],
    tombstones: readonly Record<string, unknown>[],
    mergeColumns: readonly [string, string],
    checkpoint: ReadonlyMap<string, DeltaSourceOffset>,
    signal?: AbortSignal,
    loadedSnapshot?: DeltaTableSnapshot,
  ): Promise<DeltaTableSnapshot> {
    return this.#commitWithRetry(
      checkpoint,
      async (snapshot) => {
        if (deltaBooleanProperty(snapshot.metadata.configuration, 'delta.appendOnly')) {
          throw new TableflowError('SCHEMA_UNSUPPORTED', 'Delta append-only tables do not accept UPSERT writes');
        }
        const targetIdentities = new Set<string>();
        const targets: DeltaMergeTarget[] = [];
        for (const row of [...tombstones, ...rows]) {
          const identity = this.#mergeIdentity(row, mergeColumns);
          if (targetIdentities.has(identity)) continue;
          targetIdentities.add(identity);
          targets.push({
            partition: row[mergeColumns[1]] as number,
          });
        }
        const touchedFiles = snapshot.activeFiles.filter((file) =>
          targets.length > 0 && !statsProveNoMergeMatch(file, targets, mergeColumns[1]));
        const touchedRows = await this.#readCurrentRows(snapshot, touchedFiles, signal);
        const mergedRows = [
          ...touchedRows.filter((row) => {
            const identity = this.#existingMergeIdentity(row, mergeColumns);
            return identity === undefined || !targetIdentities.has(identity);
          }),
          ...rows,
        ];
        const staged = mergedRows.length > 0
          ? await this.#writeDataFile(mergedRows, snapshot.schema, signal, mergeColumns)
          : undefined;
        const now = Date.now();
        const removeActions = touchedFiles.map((file) => ({
          remove: {
            path: file.path,
            deletionTimestamp: now,
            dataChange: true,
            extendedFileMetadata: true,
            partitionValues: file.partitionValues,
            size: file.size,
          },
        }));
        return {
          actions: [
            ...removeActions,
            ...(staged ? [{ add: staged.add }] : []),
          ],
          stagedPaths: staged ? [staged.fullPath] : [],
        };
      },
      'MERGE',
      signal,
      loadedSnapshot,
    );
  }

  async #commitWithRetry(
    checkpoint: ReadonlyMap<string, DeltaSourceOffset> | undefined,
    build: (snapshot: DeltaTableSnapshot, version: bigint) => Promise<BuiltActions>,
    operation: string,
    signal?: AbortSignal,
    loadedSnapshot?: DeltaTableSnapshot,
  ): Promise<DeltaTableSnapshot> {
    let nextSnapshot = loadedSnapshot;
    for (let attempt = 0; attempt < MAX_COMMIT_ATTEMPTS; attempt += 1) {
      signal?.throwIfAborted();
      const snapshot = nextSnapshot ?? await this.#loadSnapshot(signal);
      nextSnapshot = undefined;
      if (!snapshot) throw logError('Delta table disappeared before a commit');
      if (checkpoint && checkpointCovers(snapshot.sourceOffsets, checkpoint)) return snapshot;
      validateDeltaCapabilities(snapshot);
      const version = snapshot.version + 1n;
      const built = await build(snapshot, version);
      const committedCheckpoint = checkpoint
        ? mergeSourceOffsets(snapshot.sourceOffsets, checkpoint)
        : undefined;
      const sourceActions = committedCheckpoint
        ? sourceTransactionActions(snapshot.sourceTxnOffsets, committedCheckpoint)
        : [];
      const sourceOffsetFormatAction = committedCheckpoint && !snapshot.hasSourceOffsetFormatMarker
        ? [{
            txn: {
              appId: `${this.#appId}${SOURCE_OFFSET_FORMAT_SUFFIX}`,
              version: 1,
              lastUpdated: Date.now(),
            },
          }]
        : [];
      const sourceMetadata = committedCheckpoint
        ? {
            metaData: {
              ...snapshot.metadata,
              configuration: {
                ...snapshot.metadata.configuration,
                [SOURCE_OFFSET_METADATA_PROPERTY]: encodeOffsetCheckpoint(committedCheckpoint),
                ...(this.#sourceClusterId && {
                  [SOURCE_CLUSTER_ID_PROPERTY]: this.#sourceClusterId,
                }),
              },
            },
          }
        : undefined;
      const actions: Record<string, unknown>[] = [
        { commitInfo: this.#commitInfo(operation, committedCheckpoint) },
        ...built.actions,
        ...(sourceMetadata ? [sourceMetadata] : []),
        ...(committedCheckpoint ? [{ txn: { appId: this.#appId, version, lastUpdated: Date.now() } }] : []),
        ...sourceOffsetFormatAction,
        ...sourceActions,
      ];
      try {
        await this.#fileIO.write(
          tablePath(this.#location, `_delta_log/${commitName(version)}`),
          stringifyActions(actions),
          signal,
        );
        const mutable = mutableFromSnapshot(snapshot);
        applyActions(mutable, actions, this.#appId);
        mutable.version = version;
        if (committedCheckpoint) {
          for (const [key, offset] of committedCheckpoint) {
            const previous = mutable.sourceOffsets.get(key);
            if (!previous || offset.nextOffset > previous.nextOffset) {
              mutable.sourceOffsets.set(key, offset);
            }
          }
          await this.#ensureSourceMarker(signal);
        }
        const committed = await this.#applySourceMarker(snapshotFromMutable(mutable), signal);
        this.#snapshotCache = committed;
        return committed;
      } catch (cause) {
        const latest = await this.#loadSnapshot(signal);
        if (latest && checkpoint && checkpointCovers(latest.sourceOffsets, checkpoint)) {
          await this.#cleanOrphanFiles(built.stagedPaths, latest.activeFiles);
          return latest;
        }
        if (latest && latest.version >= version) {
          await this.#cleanOrphanFiles(built.stagedPaths, latest.activeFiles);
          if (sourceCheckpointMovedBackwards(snapshot, latest)) {
            throw logError(
              'Delta source checkpoint moved backwards while committing; restart the materializer to resume from the restored checkpoint',
              cause,
            );
          }
          nextSnapshot = latest;
          continue;
        }
        await this.#cleanOrphanFiles(built.stagedPaths, latest?.activeFiles ?? []);
        throw logError(`Delta ${operation.toLowerCase()} commit failed`, cause);
      }
    }
    throw logError('Delta transaction log changed repeatedly while committing; the Kafka batch is ready for retry');
  }

  async #loadSnapshot(signal?: AbortSignal): Promise<DeltaTableSnapshot | undefined> {
    const sourceMarker = await this.#loadSourceMarker(signal);
    await this.#loadSourceClusterMarker(signal);
    const directory = tablePath(this.#location, '_delta_log');
    const listed: { version: bigint; path: string }[] = [];
    const checkpoints = new Map<bigint, {
      single?: string;
      multipart: Map<number, Map<number, string>>;
    }>();
    let lastCheckpointVersion: bigint | undefined;
    let latestUuidCheckpointVersion: bigint | undefined;
    try {
      for await (const file of this.#fileIO.listFiles!(directory, signal)) {
        const relative = file.path.startsWith(`${directory}/`)
          ? file.path.slice(directory.length + 1)
          : file.path.split('/').at(-1) ?? file.path;
        if (relative === '_last_checkpoint') {
          let lastCheckpoint: unknown;
          try {
            lastCheckpoint = parseLosslessJson(
              decodeUtf8(await this.#fileIO.read(file.path, signal), 'Delta _last_checkpoint'),
            );
          } catch (cause) {
            if (isMissingFileError(cause)) {
              continue;
            }
            throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta _last_checkpoint is invalid JSON', { cause });
          }
          lastCheckpointVersion = transactionVersion(object(lastCheckpoint)?.['version']);
          if (lastCheckpointVersion === undefined) {
            throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta _last_checkpoint has an invalid version');
          }
          continue;
        }
        if (relative.includes('/')) continue;
        const match = /^(\d{20})\.json$/u.exec(relative);
        if (match) listed.push({ version: BigInt(match[1]!), path: file.path });
        const uuidCheckpoint = /^(\d{20})\.checkpoint\.[0-9a-f-]{36}\.(?:json|parquet)$/iu.exec(relative);
        if (uuidCheckpoint) {
          const version = BigInt(uuidCheckpoint[1]!);
          if (latestUuidCheckpointVersion === undefined || version > latestUuidCheckpointVersion) {
            latestUuidCheckpointVersion = version;
          }
          continue;
        }
        const single = /^(\d{20})\.checkpoint\.parquet$/u.exec(relative);
        const multipart = /^(\d{20})\.checkpoint\.(\d{10})\.(\d{10})\.parquet$/u.exec(relative);
        const versionText = single?.[1] ?? multipart?.[1];
        if (!versionText) continue;
        const version = BigInt(versionText);
        const checkpoint = checkpoints.get(version) ?? { multipart: new Map<number, Map<number, string>>() };
        if (single) {
          checkpoint.single = file.path;
        } else if (multipart) {
          const part = Number(multipart[2]);
          const total = Number(multipart[3]);
          if (Number.isSafeInteger(part) && Number.isSafeInteger(total) &&
            part >= 1 && total > 1 && part <= total) {
            const parts = checkpoint.multipart.get(total) ?? new Map<number, string>();
            parts.set(part, file.path);
            checkpoint.multipart.set(total, parts);
          }
        }
        checkpoints.set(version, checkpoint);
      }
    } catch (cause) {
      if (isMissingFileError(cause)) {
        this.#sourceOffsetsReset = sourceMarker !== undefined || this.#sourceClusterMarker !== undefined;
        return undefined;
      }
      throw logError('Could not list the Delta transaction log', cause);
    }
    listed.sort((left, right) => left.version < right.version ? -1 : left.version > right.version ? 1 : 0);
    const cache = this.#snapshotCache;
    const checkpointCandidates: { version: bigint; paths: string[] }[] = [];
    for (const [version, checkpoint] of checkpoints) {
      if (checkpoint.single) {
        checkpointCandidates.push({ version, paths: [checkpoint.single] });
      }
      for (const [total, parts] of checkpoint.multipart) {
        if (parts.size !== total) continue;
        const paths: string[] = [];
        for (let part = 1; part <= total; part += 1) {
          const path = parts.get(part);
          if (!path) {
            paths.length = 0;
            break;
          }
          paths.push(path);
        }
        if (paths.length === total) checkpointCandidates.push({ version, paths });
      }
    }
    checkpointCandidates.sort((left, right) => {
      if (left.version !== right.version) return left.version < right.version ? -1 : 1;
      if (left.paths.length !== right.paths.length) return right.paths.length - left.paths.length;
      return left.paths[0]!.localeCompare(right.paths[0]!);
    });
    const highestVisibleVersion = [
      listed.at(-1)?.version,
      checkpointCandidates.at(-1)?.version,
      lastCheckpointVersion,
      latestUuidCheckpointVersion,
    ].reduce<bigint | undefined>((highest, version) =>
      version !== undefined && (highest === undefined || version > highest) ? version : highest,
    undefined);
    if (cache && (highestVisibleVersion === undefined || highestVisibleVersion < cache.version)) {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        `Delta transaction log history ends at version ${highestVisibleVersion ?? 'before version 0'}, behind the cached version ${cache.version}; restore the table checkpoint before continuing`,
      );
    }
    const completeCheckpoints = checkpointCandidates;
    let latestCheckpoint = completeCheckpoints.at(-1);
    let checkpointSnapshot: DeltaTableSnapshot | undefined;
    let highestUnreadableCheckpointVersion: bigint | undefined;
    while (latestCheckpoint) {
      try {
        checkpointSnapshot = await this.#loadCheckpoint(
          latestCheckpoint.version,
          latestCheckpoint.paths,
          signal,
        );
        break;
      } catch (cause) {
        if (signal?.aborted) throw cause;
        if (highestUnreadableCheckpointVersion === undefined ||
          latestCheckpoint.version > highestUnreadableCheckpointVersion) {
          highestUnreadableCheckpointVersion = latestCheckpoint.version;
        }
        const index = completeCheckpoints.indexOf(latestCheckpoint);
        latestCheckpoint = index > 0 ? completeCheckpoints[index - 1] : undefined;
        if (!latestCheckpoint && listed[0]?.version !== 0n && !cache) throw cause;
      }
    }
    let mutable: MutableDeltaSnapshot;
    if (cache && (!latestCheckpoint || latestCheckpoint.version <= cache.version)) {
      mutable = mutableFromSnapshot(cache);
    } else if (latestCheckpoint) {
      mutable = mutableFromSnapshot(checkpointSnapshot!);
    } else {
      if (listed.length === 0) {
        if (checkpoints.size > 0 || lastCheckpointVersion !== undefined ||
          latestUuidCheckpointVersion !== undefined) {
          throw new TableflowError(
            'SCHEMA_UNSUPPORTED',
            'Delta checkpoint metadata exists without a complete readable checkpoint or commit history',
          );
        }
        if (cache) return this.#applySourceMarker(cache, signal);
        this.#sourceOffsetsReset = sourceMarker !== undefined || this.#sourceClusterMarker !== undefined;
        return undefined;
      }
      if (!cache && listed[0]!.version !== 0n) {
        throw new TableflowError(
          'SCHEMA_UNSUPPORTED',
          'Delta transaction log has neither a complete checkpoint nor commit version 0',
        );
      }
      mutable = cache
        ? mutableFromSnapshot(cache)
        : {
            version: -1n,
            metadata: undefined,
            protocol: undefined,
            activeFiles: new Map(),
            sourceOffsets: new Map(),
            sourceTxnOffsets: new Map(),
            hasMaterializerTransaction: false,
            hasSourceOffsetFormatMarker: false,
            materializerTxnVersion: undefined,
            sourceOffsetsFromCommitInfo: false,
            sourceOffsetsFromMetadata: false,
          };
    }
    let expectedVersion = mutable.version + 1n;
    for (const item of listed) {
      if (item.version < expectedVersion) continue;
      if (item.version !== expectedVersion) {
        throw new TableflowError('SCHEMA_UNSUPPORTED', 'Delta transaction log has a missing commit JSON file');
      }
      const actions = parseCommit(decodeUtf8(
        await this.#fileIO.read(item.path, signal),
        'Delta transaction log',
      ));
      applyActions(mutable, actions, this.#appId);
      mutable.version = item.version;
      expectedVersion += 1n;
    }
    if (lastCheckpointVersion !== undefined && mutable.version < lastCheckpointVersion) {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        `Delta log history ends at version ${mutable.version}, before its checkpoint version ${lastCheckpointVersion}`,
      );
    }
    if (latestUuidCheckpointVersion !== undefined && mutable.version < latestUuidCheckpointVersion) {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        `Delta V2 checkpoint at version ${latestUuidCheckpointVersion} is newer than the readable history at version ${mutable.version}`,
      );
    }
    if (highestUnreadableCheckpointVersion !== undefined &&
      mutable.version < highestUnreadableCheckpointVersion) {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        `Delta checkpoint at version ${highestUnreadableCheckpointVersion} could not be read, and the available history ends at version ${mutable.version}`,
      );
    }
    const tableflowSchema = mutable.metadata?.configuration[ICEBERG_SCHEMA_PROPERTY] !== undefined;
    const needsSourceCheckpoint = mutable.hasMaterializerTransaction ||
      mutable.hasSourceOffsetFormatMarker || tableflowSchema;
    const legacyCommitIsCurrent = mutable.materializerTxnVersion !== undefined &&
      mutable.materializerTxnVersion === mutable.version;
    if (needsSourceCheckpoint && !mutable.sourceOffsetsFromMetadata &&
      (!mutable.sourceOffsetsFromCommitInfo || mutable.hasSourceOffsetFormatMarker ||
        !legacyCommitIsCurrent)) {
      const checkpointTxnVersion = legacyCommitIsCurrent
        ? mutable.materializerTxnVersion
        : undefined;
      const retainedCommit = checkpointTxnVersion === undefined
        ? undefined
        : listed.find((item) => item.version === checkpointTxnVersion);
      if (retainedCommit) {
        const actions = parseCommit(decodeUtf8(
          await this.#fileIO.read(retainedCommit.path, signal),
          'Delta transaction log',
        ));
        const transactionIsCurrent = actions.some((action) => {
          const txn = object(action['txn']);
          return txn?.['appId'] === this.#appId &&
            transactionVersion(txn['version']) === checkpointTxnVersion;
        });
        const commitInfo = actions
          .map((action) => object(action['commitInfo']))
          .find((action) => action !== undefined);
        if (!mutable.hasSourceOffsetFormatMarker && transactionIsCurrent &&
          typeof commitInfo?.['userMetadata'] === 'string') {
          mergeOffsetCheckpoint(mutable.sourceOffsets, commitInfo['userMetadata']);
          mutable.sourceOffsetsFromCommitInfo = true;
        }
      }
      if (!mutable.sourceOffsetsFromMetadata &&
        (!mutable.sourceOffsetsFromCommitInfo || mutable.hasSourceOffsetFormatMarker ||
          !legacyCommitIsCurrent)) {
        throw new TableflowError(
          'SCHEMA_UNSUPPORTED',
          `Delta checkpoint at version ${mutable.version} has no complete Kafka offset checkpoint; retain its matching commit JSON or restore the source offsets before restarting`,
        );
      }
    }
    if (mutable.sourceOffsets.size === 0 && needsSourceCheckpoint && mutable.activeFiles.size > 0) {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        `Delta checkpoint at version ${mutable.version} has no Kafka offsets for a nonempty table`,
      );
    }
    const snapshot = await this.#applySourceMarker(snapshotFromMutable(mutable), signal);
    this.#snapshotCache = snapshot;
    return snapshot;
  }

  async #loadCheckpoint(
    version: bigint,
    paths: readonly string[],
    signal?: AbortSignal,
  ): Promise<DeltaTableSnapshot> {
    const mutable: MutableDeltaSnapshot = {
      version: -1n,
      metadata: undefined,
      protocol: undefined,
      activeFiles: new Map(),
      sourceOffsets: new Map(),
      sourceTxnOffsets: new Map(),
      hasMaterializerTransaction: false,
      hasSourceOffsetFormatMarker: false,
      materializerTxnVersion: undefined,
      sourceOffsetsFromCommitInfo: false,
      sourceOffsetsFromMetadata: false,
    };
    try {
      for (const path of paths) {
        const bytes = await this.#fileIO.read(path, signal);
        const rows = await decodeParquet(bytes, DELTA_CHECKPOINT_SCHEMA);
        for (const row of rows) applyActions(mutable, checkpointActions(row), this.#appId);
      }
      mutable.version = version;
      return snapshotFromMutable(mutable);
    } catch (cause) {
      if (cause instanceof TableflowError) throw cause;
      throw logError(`Could not load Delta checkpoint at version ${version}`, cause);
    }
  }

  #metadataForSchema(schema: Schema): DeltaMetadata {
    return {
      id: randomUUID(),
      format: { provider: 'parquet', options: {} },
      schemaString: JSON.stringify(deltaSchemaFromIceberg(schema)),
      partitionColumns: [],
      configuration: {
        ...deltaSchemaMetadata(schema),
        [SOURCE_OFFSET_METADATA_PROPERTY]: '[]',
        ...(this.#sourceClusterId && {
          [SOURCE_CLUSTER_ID_PROPERTY]: this.#sourceClusterId,
        }),
      },
      createdTime: Date.now(),
    };
  }

  #commitInfo(
    operation: string,
    checkpoint?: ReadonlyMap<string, DeltaSourceOffset>,
  ): Record<string, unknown> {
    return {
      timestamp: Date.now(),
      operation,
      operationParameters: {},
      ...(checkpoint && { userMetadata: encodeOffsetCheckpoint(checkpoint) }),
      engineInfo: 'tableflow',
    };
  }

  async #writeDataFile(
    rows: readonly Record<string, unknown>[],
    schema: Schema,
    signal?: AbortSignal,
    statsColumns?: readonly [string, string],
  ): Promise<{ add: DeltaAddFile; fullPath: string }> {
    let bytes: Uint8Array;
    try {
      bytes = encodeParquet(deltaParquetSchema(schema), [...rows]);
    } catch (cause) {
      throw logError('Could not encode a Delta Parquet data file', cause);
    }
    const path = `part-${randomUUID()}.parquet`;
    const fullPath = tablePath(this.#location, path);
    await this.#fileIO.write(fullPath, bytes, signal);
    const stats = statsColumns ? mergeStats(rows, statsColumns) : undefined;
    return {
      fullPath,
      add: {
        path,
        partitionValues: {},
        size: bytes.byteLength,
        modificationTime: Date.now(),
        dataChange: true,
        ...(stats !== undefined && { stats }),
      },
    };
  }

  async #readCurrentRows(
    snapshot: DeltaTableSnapshot,
    files: readonly DeltaAddFile[],
    signal?: AbortSignal,
  ): Promise<Record<string, unknown>[]> {
    const rows: Record<string, unknown>[] = [];
    for (const file of files) {
      try {
        const bytes = await this.#fileIO.read(actionPathToLocation(this.#location, file.path), signal);
        const decoded = await decodeParquet(bytes, deltaParquetSchema(snapshot.schema));
        rows.push(...decoded.map((row) => ({ ...row })));
      } catch (cause) {
        throw logError(`Could not read active Delta data file '${file.path}' for UPSERT`, cause);
      }
    }
    return rows;
  }

  #mergeIdentity(
    row: Record<string, unknown>,
    columns: readonly [string, string],
  ): string {
    const key = row[columns[0]];
    const partition = row[columns[1]];
    if (typeof key !== 'string' || typeof partition !== 'number' || !Number.isSafeInteger(partition)) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta UPSERT row has no raw key and partition identity');
    }
    return `${partition}\u0000${key}`;
  }

  #existingMergeIdentity(
    row: Record<string, unknown>,
    columns: readonly [string, string],
  ): string | undefined {
    if (row[columns[0]] === null || row[columns[0]] === undefined) {
      const partition = row[columns[1]];
      if (typeof partition !== 'number' || !Number.isSafeInteger(partition)) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta UPSERT row has no Kafka partition identity');
      }
      return undefined;
    }
    return this.#mergeIdentity(row, columns);
  }

  async #cleanOrphanFiles(
    stagedPaths: readonly string[],
    activeFiles: readonly DeltaAddFile[],
  ): Promise<void> {
    const active = new Set(activeFiles.map((file) => actionPathToLocation(this.#location, file.path)));
    await Promise.all(stagedPaths.filter((path) => !active.has(path)).map(async (path) => {
      try {
        await this.#fileIO.delete(path);
      } catch {
        // An unreferenced data file is safe to leave for later storage cleanup.
      }
    }));
  }
}
