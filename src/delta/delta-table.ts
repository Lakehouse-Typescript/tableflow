import { hash, randomUUID } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { decodeParquetFile, encodeParquet, type RangeFile } from 'iceberg-typescript/parquet';
import { deltaParquetByName } from './delta-parquet.js';
import type { IcebergType as NativeIcebergType, Schema as NativeSchema } from 'iceberg-typescript';
import type { IcebergType, Schema } from '../schema/schema-types.js';
import type { WritableFileIO } from 'iceberg-typescript/storage';
import { parseLosslessJson } from '../confluent/confluent-json.js';
import { TableflowError } from '../errors.js';
import {
  MERGE_FILE_ROWS,
  MERGE_BUCKET_TAG,
  mergeStats,
  fileMergeBucket,
  DeltaMergeTargets,
} from './delta-merge.js';
import {
  checkpointActions,
  checkpointNumber,
  checkpointSignedNumber,
  DELTA_CHECKPOINT_SCHEMA,
  parquetNameMapping,
} from './delta-checkpoint.js';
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
const MERGE_UPLOAD_CONCURRENCY = 4;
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
  fileIO: DeltaFileIO;
  appId: string;
  sourceTopic?: string;
  sourceClusterId?: string;
  allowUncheckpointedExistingTable?: boolean;
  onCheckpointError?: (error: unknown) => void;
}

export interface DeltaFileIO extends WritableFileIO {
  /** Atomically creates an immutable object, returning false when it already exists. */
  writeIfAbsent(location: string, bytes: Uint8Array, signal?: AbortSignal): Promise<boolean>;
  /** Atomically replaces a checkpoint hint when the storage provider supports it. */
  replace?(location: string, bytes: Uint8Array, signal?: AbortSignal): Promise<void>;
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
  tags?: Record<string, string>;
}

export interface DeltaTableSnapshot {
  version: bigint;
  schema: Schema;
  metadata: DeltaMetadata;
  protocol: DeltaProtocol;
  activeFiles: readonly DeltaAddFile[];
  removedFiles: readonly Record<string, unknown>[];
  transactions: readonly Record<string, unknown>[];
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
  removedFiles: Map<string, Record<string, unknown>>;
  transactions: Map<string, Record<string, unknown>>;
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

// A RESTORE can target a version which itself contains earlier restores.
// Keep only the verified positions for each target during one log replay.
type RestoreHistory = Map<bigint, ReadonlyMap<string, DeltaSourceOffset>>;

class DeltaCheckpointError extends Error {
  constructor(version: bigint, cause: unknown) {
    super(`Delta version ${version} committed, but its checkpoint could not be written`, { cause });
  }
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

function logError(message: string, cause?: unknown, retryable = false): TableflowError {
  return new TableflowError('MATERIALIZATION_FAILED', message, {
    ...(cause instanceof Error && { cause }),
    retryable,
  });
}

function unknownCommit(operation: string, cause: unknown): TableflowError {
  return Object.assign(
    logError(`Delta ${operation.toLowerCase()} commit failed; its outcome could not be confirmed`, cause),
    { deltaCode: 'COMMIT_STATE_UNKNOWN' },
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
    const status =
      value['status'] ?? value['statusCode'] ?? metadata?.['httpStatusCode'] ?? response?.['statusCode'];
    const message = value['message'];
    if (
      value['code'] === 'ENOENT' ||
      value['code'] === 'ENOTDIR' ||
      value['code'] === 'FILE_NOT_FOUND' ||
      value['icebergCode'] === 'FILE_NOT_FOUND' ||
      status === 404 ||
      value['name'] === 'NoSuchKey' ||
      value['name'] === 'NotFound' ||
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

function mergeSourceTransaction(target: Map<string, DeltaSourceOffset>, value: unknown): void {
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
  target.set(key, sourceOffset);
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
  snapshot: DeltaTableSnapshot,
  next: ReadonlyMap<string, DeltaSourceOffset>,
): Record<string, unknown>[] {
  return [...next.values()]
    .filter((offset) => {
      const key = offsetKey(offset.topic, offset.partition);
      // A RESTORE rewinds the active offsets while Delta retains the old
      // transactions. JSON replay and Parquet checkpoints must agree again.
      return (
        snapshot.sourceTxnOffsets.get(key)?.nextOffset !== offset.nextOffset ||
        snapshot.sourceOffsets.get(key)?.nextOffset !== offset.nextOffset
      );
    })
    .sort((left, right) => left.topic.localeCompare(right.topic) || left.partition - right.partition)
    .map((offset) => ({
      txn: {
        appId: sourceTxnAppId(offset.topic, offset.partition),
        version: offset.nextOffset,
        lastUpdated: Date.now(),
      },
    }));
}

function sourceCheckpointMovedBackwards(previous: DeltaTableSnapshot, current: DeltaTableSnapshot): boolean {
  if (
    (!previous.sourceOffsetsReset && current.sourceOffsetsReset) ||
    (previous.hasMaterializerTransaction && !current.hasMaterializerTransaction) ||
    (previous.hasSourceOffsetFormatMarker && !current.hasSourceOffsetFormatMarker)
  ) {
    return true;
  }
  for (const [key, offset] of previous.sourceOffsets) {
    const next = current.sourceOffsets.get(key);
    if (!next || next.nextOffset < offset.nextOffset) return true;
  }
  return false;
}

function hasPartialBatchOverlap(
  starting: DeltaTableSnapshot,
  latest: DeltaTableSnapshot,
  checkpoint: ReadonlyMap<string, DeltaSourceOffset>,
): boolean {
  for (const [key, target] of checkpoint) {
    const startingOffset = starting.sourceOffsets.get(key)?.nextOffset ?? -1n;
    if (target.nextOffset <= startingOffset) continue;
    const latestOffset = latest.sourceOffsets.get(key)?.nextOffset;
    if (latestOffset !== undefined && latestOffset > startingOffset) return true;
  }
  return false;
}

function deltaParquetType(type: IcebergType): NativeIcebergType {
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

function deltaParquetSchema(schema: Schema): NativeSchema {
  const { 'identifier-field-ids': identifiers, ...rest } = schema;
  return {
    ...rest,
    fields: schema.fields.map((field) => ({ ...field, type: deltaParquetType(field.type) })),
    ...(identifiers !== undefined && { 'identifier-field-ids': [...identifiers] }),
  };
}

function hasTimestampWithoutTimezone(type: IcebergType): boolean {
  if (typeof type === 'string') return type === 'timestamp';
  if (type.type === 'struct') return type.fields.some((field) => hasTimestampWithoutTimezone(field.type));
  if (type.type === 'list') return hasTimestampWithoutTimezone(type.element);
  return hasTimestampWithoutTimezone(type.key) || hasTimestampWithoutTimezone(type.value);
}

// Features that a legacy writer version supports without listing them. Supporting one
// does not activate it: validateDeltaCapabilities rejects tables that use one.
const legacyWriterFeatures = new Map([
  ['appendOnly', 2],
  ['invariants', 2],
  ['checkConstraints', 3],
  ['changeDataFeed', 4],
  ['generatedColumns', 4],
  ['columnMapping', 5],
  ['identityColumns', 6],
]);

function protocolForSchema(current: DeltaProtocol | undefined, schema: Schema): DeltaProtocol {
  if (!schema.fields.some((field) => hasTimestampWithoutTimezone(field.type))) {
    return current ?? { minReaderVersion: 1, minWriterVersion: 2 };
  }
  if (!current) {
    return {
      minReaderVersion: 3,
      minWriterVersion: 7,
      readerFeatures: ['timestampNtz'],
      writerFeatures: ['timestampNtz'],
    };
  }
  if (current.readerFeatures?.includes('timestampNtz') && current.writerFeatures?.includes('timestampNtz')) {
    return current;
  }
  // Version 3/7 supports only what it lists, so an upgrade must name everything the
  // legacy version implied. Otherwise other writers would stop honoring those settings.
  const readerFeatures = new Set(current.readerFeatures);
  if (current.minReaderVersion === 2) readerFeatures.add('columnMapping');
  readerFeatures.add('timestampNtz');
  const writerFeatures = new Set(current.writerFeatures);
  if (current.minWriterVersion < 7) {
    for (const [feature, version] of legacyWriterFeatures) {
      if (version <= current.minWriterVersion) writerFeatures.add(feature);
    }
  }
  for (const feature of readerFeatures) writerFeatures.add(feature);
  return {
    minReaderVersion: 3,
    minWriterVersion: 7,
    readerFeatures: [...readerFeatures],
    writerFeatures: [...writerFeatures],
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
  const text = actions
    .map((action) =>
      JSON.stringify(action, (_key, value: unknown) =>
        typeof value === 'bigint' ? `${marker}${value.toString()}__` : value,
      ).replace(new RegExp(`"${marker}(-?\\d+)__"`, 'gu'), '$1'),
    )
    .join('\n');
  return new TextEncoder().encode(`${text}\n`);
}

function parseCommit(text: string): Record<string, unknown>[] {
  const actions = text
    .split(/\r?\n/u)
    .filter((line) => line.trim().length > 0)
    .map((line) => {
      let parsed: unknown;
      try {
        parsed = parseLosslessJson(line);
      } catch (cause) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta transaction log contains invalid JSON', {
          cause,
        });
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

function decodeOffsetCheckpoint(encoded: unknown): Map<string, DeltaSourceOffset> {
  if (typeof encoded !== 'string') {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta source checkpoint must be a string');
  }
  let parsed: unknown;
  try {
    parsed = parseLosslessJson(encoded);
  } catch (cause) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta source checkpoint is invalid JSON', { cause });
  }
  if (!Array.isArray(parsed)) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta source checkpoint must be an array');
  }
  const offsets = new Map<string, DeltaSourceOffset>();
  for (const value of parsed) {
    const item = object(value);
    if (
      typeof item?.['topic'] !== 'string' ||
      !item['topic'] ||
      !Number.isSafeInteger(item['partition']) ||
      (item['partition'] as number) < 0 ||
      typeof item['nextOffset'] !== 'string' ||
      !/^\d+$/u.test(item['nextOffset'])
    ) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta source checkpoint has invalid coordinates');
    }
    const offset: DeltaSourceOffset = {
      topic: item['topic'],
      partition: item['partition'] as number,
      nextOffset: BigInt(item['nextOffset']),
    };
    const key = offsetKey(offset.topic, offset.partition);
    if (offsets.has(key)) {
      throw new TableflowError(
        'KAFKA_RECORD_INVALID',
        'Delta source checkpoint contains duplicate partitions',
      );
    }
    offsets.set(key, offset);
  }
  return offsets;
}

function replaceOffsetCheckpoint(target: Map<string, DeltaSourceOffset>, encoded: unknown): void {
  const offsets = decodeOffsetCheckpoint(encoded);
  target.clear();
  for (const [key, offset] of offsets) target.set(key, offset);
}

function mergeOffsetCheckpoint(target: Map<string, DeltaSourceOffset>, encoded: string): void {
  // Legacy commits can advance a partition across versions. Each version
  // still needs one unambiguous position per partition.
  for (const [key, offset] of decodeOffsetCheckpoint(encoded)) {
    const previous = target.get(key);
    if (!previous || offset.nextOffset > previous.nextOffset) target.set(key, offset);
  }
}

function checkpointForCommit(
  snapshot: DeltaTableSnapshot,
  next?: ReadonlyMap<string, DeltaSourceOffset>,
): Map<string, DeltaSourceOffset> | undefined {
  // Schema commits also become Parquet checkpoints. Once this table uses
  // source transactions, persist its active positions with every such commit.
  if (!next && !snapshot.hasSourceOffsetFormatMarker) return;
  const merged = new Map(snapshot.sourceOffsets);
  if (snapshot.hasSourceOffsetFormatMarker && snapshot.sourceOffsetsFromMetadata) {
    // Partitions created after a metadata rollback still have old transactions.
    for (const [key, offset] of snapshot.sourceTxnOffsets) {
      if (!merged.has(key)) merged.set(key, { ...offset, nextOffset: 0n });
    }
  }
  if (!next) return merged;
  for (const [key, offset] of next) {
    const previous = merged.get(key);
    if (!previous || offset.nextOffset > previous.nextOffset) merged.set(key, offset);
  }
  return merged;
}

function encodeOffsetCheckpoint(offsets: ReadonlyMap<string, DeltaSourceOffset>): string {
  return JSON.stringify(
    [...offsets.values()]
      .sort((left, right) => left.topic.localeCompare(right.topic) || left.partition - right.partition)
      .map(({ topic, partition, nextOffset }) => ({ topic, partition, nextOffset: nextOffset.toString() })),
  );
}

function validateMetadata(value: unknown): DeltaMetadata {
  const metadata = object(value);
  const format = object(metadata?.['format']);
  const options = mapObject(format?.['options']);
  const configuration = mapObject(metadata?.['configuration']);
  const createdTime = metadata?.['createdTime'];
  const validCreatedTime =
    typeof createdTime === 'bigint'
      ? createdTime >= -(1n << 63n) && createdTime <= (1n << 63n) - 1n
      : Number.isSafeInteger(createdTime);
  if (
    typeof metadata?.['id'] !== 'string' ||
    typeof metadata['schemaString'] !== 'string' ||
    !Array.isArray(metadata['partitionColumns']) ||
    !metadata['partitionColumns'].every((column) => typeof column === 'string') ||
    (metadata['name'] !== undefined && metadata['name'] !== null && typeof metadata['name'] !== 'string') ||
    (metadata['description'] !== undefined &&
      metadata['description'] !== null &&
      typeof metadata['description'] !== 'string') ||
    (createdTime !== undefined && createdTime !== null && !validCreatedTime) ||
    typeof format?.['provider'] !== 'string' ||
    !options ||
    !Object.values(options).every((item) => typeof item === 'string') ||
    !configuration ||
    !Object.entries(configuration).every(([key, item]) => typeof key === 'string' && typeof item === 'string')
  ) {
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
    ...(((typeof createdTime === 'number' && Number.isSafeInteger(createdTime)) ||
      typeof createdTime === 'bigint') && { createdTime }),
  };
}

function validateProtocol(value: unknown): DeltaProtocol {
  const protocol = object(value);
  if (
    !protocol ||
    !Number.isSafeInteger(protocol['minReaderVersion']) ||
    (protocol['minReaderVersion'] as number) < 1 ||
    !Number.isSafeInteger(protocol['minWriterVersion']) ||
    (protocol['minWriterVersion'] as number) < 1
  ) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta protocol action has invalid versions');
  }
  const readerFeatures = protocol['readerFeatures'];
  const writerFeatures = protocol['writerFeatures'];
  if (
    (readerFeatures !== undefined &&
      (!Array.isArray(readerFeatures) || !readerFeatures.every((feature) => typeof feature === 'string'))) ||
    (writerFeatures !== undefined &&
      (!Array.isArray(writerFeatures) || !writerFeatures.every((feature) => typeof feature === 'string')))
  ) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta protocol action has invalid feature lists');
  }
  if (
    (readerFeatures !== undefined && protocol['minReaderVersion'] !== 3) ||
    (writerFeatures !== undefined && protocol['minWriterVersion'] !== 7) ||
    (protocol['minReaderVersion'] === 3 && readerFeatures === undefined) ||
    (protocol['minWriterVersion'] === 7 && writerFeatures === undefined)
  ) {
    throw new TableflowError(
      'KAFKA_RECORD_INVALID',
      'Delta protocol feature lists do not match its protocol versions',
    );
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
  throw new TableflowError('SCHEMA_UNSUPPORTED', `Delta property '${property}' has an invalid boolean value`);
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
  const timestampNtzEnabled =
    readerFeatures.includes('timestampNtz') &&
    writerFeatures.includes('timestampNtz') &&
    protocol.minReaderVersion === 3 &&
    protocol.minWriterVersion === 7;
  const legacyProtocol =
    readerFeatures.length === 0 &&
    writerFeatures.length === 0 &&
    ((protocol.minReaderVersion === 1 && protocol.minWriterVersion >= 2 && protocol.minWriterVersion <= 4) ||
      (protocol.minReaderVersion === 2 && protocol.minWriterVersion >= 5 && protocol.minWriterVersion <= 6));
  // Reader versions 1 and 2 list no features; version 2 implies column mapping.
  const readerSupports = (feature: string) =>
    readerFeatures.includes(feature) || (protocol.minReaderVersion === 2 && feature === 'columnMapping');
  const featureProtocol =
    protocol.minWriterVersion === 7 &&
    protocol.minReaderVersion >= 1 &&
    protocol.minReaderVersion <= 3 &&
    readerFeatures.every((feature) => writerFeatures.includes(feature)) &&
    writerFeatures.every((feature) =>
      feature === 'timestampNtz' || feature === 'columnMapping'
        ? readerSupports(feature)
        : legacyWriterFeatures.has(feature),
    );
  if (!legacyProtocol && !featureProtocol) {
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
    throw new TableflowError(
      'SCHEMA_UNSUPPORTED',
      `Delta format '${metadata.format.provider}' is not Parquet`,
    );
  }
  if (deltaBooleanProperty(metadata.configuration, 'delta.enableChangeDataFeed')) {
    throw new TableflowError(
      'SCHEMA_UNSUPPORTED',
      'Delta change data feed requires CDC files in every data commit',
    );
  }
  if (deltaBooleanProperty(metadata.configuration, 'delta.enableDeletionVectors')) {
    throw new TableflowError(
      'SCHEMA_UNSUPPORTED',
      'Delta deletion vectors require file-level row filtering outside the materializer writer profile',
    );
  }
  const hasDeltaConstraints = Object.keys(metadata.configuration).some((key) =>
    key.toLowerCase().startsWith('delta.constraints.'),
  );
  if (hasDeltaConstraints || schemaFeatures.hasDeltaWriterFieldMetadata) {
    throw new TableflowError(
      'SCHEMA_UNSUPPORTED',
      'Delta schema contains column constraints or writer metadata that this materializer cannot enforce',
    );
  }
  if (metadata.partitionColumns.length > 0) {
    throw new TableflowError(
      'SCHEMA_UNSUPPORTED',
      'Delta table partition columns require partitioned file output',
    );
  }
}

function mutableFromSnapshot(snapshot: DeltaTableSnapshot): MutableDeltaSnapshot {
  return {
    version: snapshot.version,
    metadata: snapshot.metadata,
    protocol: snapshot.protocol,
    activeFiles: new Map(snapshot.activeFiles.map((file) => [file.path, file])),
    removedFiles: new Map(snapshot.removedFiles.map((file) => [file['path'] as string, file])),
    transactions: new Map(snapshot.transactions.map((txn) => [txn['appId'] as string, txn])),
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
      throw new TableflowError(
        'KAFKA_RECORD_INVALID',
        'Delta transaction log action must have one action type',
      );
    }
    if (!SUPPORTED_DELTA_ACTIONS.has(keys[0]!)) {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        `Delta action '${keys[0]}' is outside the materializer's writer profile`,
      );
    }
  }
  const materializerCommit = actions.some((action) => object(action['txn'])?.['appId'] === materializerAppId);
  const sourceOffsetFormatAppId = `${materializerAppId}${SOURCE_OFFSET_FORMAT_SUFFIX}`;
  for (const action of actions) {
    if (action['metaData'] !== undefined) {
      const metadata = validateMetadata(action['metaData']);
      const previousOffsets = mutable.metadata?.configuration[SOURCE_OFFSET_METADATA_PROPERTY];
      mutable.metadata = metadata;
      const encodedOffsets = metadata.configuration[SOURCE_OFFSET_METADATA_PROPERTY];
      if (mutable.hasSourceOffsetFormatMarker) {
        // Ordinary metadata updates retain the transaction offsets. An explicit
        // change to the legacy checkpoint property represents a restored checkpoint.
        if (
          previousOffsets !== undefined &&
          encodedOffsets !== undefined &&
          encodedOffsets !== previousOffsets
        ) {
          replaceOffsetCheckpoint(mutable.sourceOffsets, encodedOffsets);
          mutable.sourceOffsetsFromMetadata = true;
          mutable.sourceOffsetsFromCommitInfo = false;
        }
      } else if (encodedOffsets !== undefined) {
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
      const tags = add['tags'] == null ? undefined : mapObject(add['tags']);
      const size = checkpointNumber(add['size']);
      const modificationTime = checkpointSignedNumber(add['modificationTime']);
      if (
        !partitionValues ||
        !Object.values(partitionValues).every((value) => value === null || typeof value === 'string') ||
        size === undefined ||
        modificationTime === undefined ||
        typeof add['dataChange'] !== 'boolean' ||
        (add['tags'] != null && (!tags || !Object.values(tags).every((value) => typeof value === 'string')))
      ) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta add action has invalid fields');
      }
      const path = validateDeltaFilePath(add['path'], 'add action');
      if (
        ['deletionVector', 'baseRowId', 'defaultRowCommitVersion'].some(
          (key) => add[key] !== undefined && add[key] !== null,
        )
      ) {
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
        ...(tags && { tags: tags as Record<string, string> }),
      });
      mutable.removedFiles.delete(path);
    }
    if (Object.hasOwn(action, 'remove')) {
      const remove = object(action['remove']);
      if (
        !remove ||
        typeof remove['dataChange'] !== 'boolean' ||
        (remove['deletionTimestamp'] !== undefined &&
          remove['deletionTimestamp'] !== null &&
          checkpointSignedNumber(remove['deletionTimestamp']) === undefined)
      ) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta remove action has invalid fields');
      }
      const path = validateDeltaFilePath(remove['path'], 'remove action');
      if (remove['extendedFileMetadata'] != null && typeof remove['extendedFileMetadata'] !== 'boolean') {
        throw new TableflowError(
          'KAFKA_RECORD_INVALID',
          'Delta remove action has invalid extended file metadata',
        );
      }
      if (
        remove['tags'] != null &&
        (!mapObject(remove['tags']) ||
          !Object.values(mapObject(remove['tags'])!).every((value) => typeof value === 'string'))
      ) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta remove action has invalid tags');
      }
      if (
        ['deletionVector', 'baseRowId', 'defaultRowCommitVersion'].some(
          (key) => remove[key] !== undefined && remove[key] !== null,
        )
      ) {
        throw new TableflowError(
          'SCHEMA_UNSUPPORTED',
          'Delta remove action contains deletion vector or row tracking metadata outside the writer profile',
        );
      }
      mutable.activeFiles.delete(path);
      mutable.removedFiles.set(path, { ...remove });
    }
    const commitInfo = Object.hasOwn(action, 'commitInfo') ? object(action['commitInfo']) : undefined;
    if (Object.hasOwn(action, 'commitInfo') && !commitInfo) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta commitInfo action must be an object');
    }
    if (
      commitInfo &&
      materializerCommit &&
      !mutable.hasSourceOffsetFormatMarker &&
      !mutable.sourceOffsetsFromMetadata &&
      typeof commitInfo['userMetadata'] === 'string'
    ) {
      mergeOffsetCheckpoint(mutable.sourceOffsets, commitInfo['userMetadata']);
      mutable.sourceOffsetsFromCommitInfo = true;
    }
    const txn = Object.hasOwn(action, 'txn') ? object(action['txn']) : undefined;
    if (
      Object.hasOwn(action, 'txn') &&
      (!txn || typeof txn['appId'] !== 'string' || !txn['appId'] || !isDeltaLong(txn['version']))
    ) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta transaction action has invalid fields');
    }
    // JSON decodes small versions as numbers. Keep the same representation
    // as live writes and checkpoints when verifying a snapshot after restart.
    if (txn)
      mutable.transactions.set(txn['appId'] as string, {
        ...txn,
        version: BigInt(txn['version'] as number | bigint),
      });
    if (txn?.['appId'] === sourceOffsetFormatAppId && transactionVersion(txn['version']) !== undefined) {
      mutable.hasSourceOffsetFormatMarker = true;
      mutable.sourceOffsets = new Map(mutable.sourceTxnOffsets);
      mutable.sourceOffsetsFromMetadata = false;
      mutable.sourceOffsetsFromCommitInfo = false;
    }
    if (txn?.['appId'] === materializerAppId) {
      const version = transactionVersion(txn['version']);
      if (version === undefined) {
        throw new TableflowError(
          'KAFKA_RECORD_INVALID',
          'Delta Tableflow transaction has an invalid version',
        );
      }
      mutable.hasMaterializerTransaction = true;
      if (mutable.materializerTxnVersion === undefined || version > mutable.materializerTxnVersion) {
        mutable.materializerTxnVersion = version;
      }
    }
    if (action['txn'] !== undefined) {
      if (
        !mutable.hasSourceOffsetFormatMarker &&
        !mutable.sourceOffsetsFromMetadata &&
        !mutable.sourceOffsetsFromCommitInfo
      ) {
        mergeSourceTransaction(mutable.sourceOffsets, action['txn']);
      }
      mergeSourceTransaction(mutable.sourceTxnOffsets, action['txn']);
      if (
        mutable.hasSourceOffsetFormatMarker &&
        typeof txn?.['appId'] === 'string' &&
        txn['appId'].startsWith(SOURCE_TXN_PREFIX)
      ) {
        mergeSourceTransaction(mutable.sourceOffsets, action['txn']);
      }
    }
  }
}

function snapshotFromMutable(mutable: MutableDeltaSnapshot): DeltaTableSnapshot {
  validateDeltaCapabilities(mutable);
  const metadata = mutable.metadata!;
  const retention = deltaDeletedFileRetention(metadata.configuration['delta.deletedFileRetentionDuration']);
  if (retention !== undefined) {
    const cutoff = Date.now() - retention;
    for (const [path, file] of mutable.removedFiles) {
      const deleted = checkpointSignedNumber(file['deletionTimestamp']);
      if (deleted !== undefined && deleted < cutoff) mutable.removedFiles.delete(path);
    }
  }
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
    removedFiles: [...mutable.removedFiles.values()],
    transactions: [...mutable.transactions.values()],
    sourceOffsets: new Map(mutable.sourceOffsets),
    sourceTxnOffsets: new Map(mutable.sourceTxnOffsets),
    hasMaterializerTransaction: mutable.hasMaterializerTransaction,
    hasSourceOffsetFormatMarker: mutable.hasSourceOffsetFormatMarker,
    ...(mutable.materializerTxnVersion !== undefined && {
      materializerTxnVersion: mutable.materializerTxnVersion,
    }),
    sourceOffsetsFromCommitInfo: mutable.sourceOffsetsFromCommitInfo,
    sourceOffsetsFromMetadata: mutable.sourceOffsetsFromMetadata,
    sourceOffsetsReset:
      mutable.hasSourceOffsetFormatMarker &&
      mutable.hasMaterializerTransaction &&
      mutable.sourceOffsets.size === 0 &&
      mutable.activeFiles.size === 0,
  };
}

function deltaDeletedFileRetention(value: string | undefined): number | undefined {
  if (value === undefined) return 7 * 24 * 60 * 60 * 1_000;
  const match = /^\s*interval\s+(\d+)\s+(milliseconds?|seconds?|minutes?|hours?|days?|weeks?)\s*$/iu.exec(
    value,
  );
  if (!match) return undefined;
  const units: Record<string, number> = {
    millisecond: 1,
    second: 1_000,
    minute: 60_000,
    hour: 3_600_000,
    day: 86_400_000,
    week: 604_800_000,
  };
  const duration = Number(match[1]) * units[match[2]!.toLowerCase().replace(/s$/u, '')]!;
  return Number.isSafeInteger(duration) ? duration : undefined;
}

function actionPathToLocation(location: string, actionPath: string): string {
  return tablePath(location, decodeURIComponent(actionPath));
}

function validateDeltaFilePath(value: unknown, label: string): string {
  if (typeof value !== 'string' || !value.trim() || value.includes('\u0000')) {
    throw new TableflowError('KAFKA_RECORD_INVALID', `Delta ${label} has an invalid path`);
  }
  try {
    const decoded = decodeURIComponent(value);
    if (
      !decoded ||
      decoded.includes('\u0000') ||
      decoded.includes('\\') ||
      decoded.startsWith('/') ||
      /^[a-z][a-z\d+.-]*:/iu.test(decoded) ||
      decoded.split('/').some((part) => !part || part === '.' || part === '..')
    ) {
      throw new URIError('Delta data paths must stay inside the table location');
    }
  } catch (cause) {
    throw new TableflowError('KAFKA_RECORD_INVALID', `Delta ${label} has an invalid URI path`, { cause });
  }
  return value;
}

export class DeltaTableWriter {
  readonly #location: string;
  readonly #fileIO: DeltaFileIO;
  readonly #appId: string;
  readonly #onCheckpointError: ((error: unknown) => void) | undefined;
  readonly #sourceTopic: string;
  #sourceClusterId: string | undefined;
  readonly #allowUncheckpointedExistingTable: boolean;
  #sourceMarkerLoaded = false;
  #sourceMarker: DeltaSourceMarker | undefined;
  #sourceClusterMarkerLoaded = false;
  #sourceClusterMarker: DeltaSourceClusterMarker | undefined;
  #sourceOffsetsReset = false;
  #snapshotCache: DeltaTableSnapshot | undefined;
  #cachedCommits = new Map<bigint, string>();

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
      throw new TableflowError(
        'INVALID_CONFIG',
        'Delta materialization needs a WritableFileIO adapter with listFiles',
      );
    }
    if (typeof options.fileIO.writeIfAbsent !== 'function') {
      throw new TableflowError(
        'INVALID_CONFIG',
        'Delta materialization needs a FileIO adapter with atomic writeIfAbsent support',
      );
    }
    this.#location = options.location.replace(/\/+$/u, '');
    this.#fileIO = options.fileIO;
    this.#appId = options.appId;
    this.#onCheckpointError = options.onCheckpointError;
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
      const parsed = parseLosslessJson(
        decodeUtf8(await this.#fileIO.read(path, signal), 'Delta source marker'),
      );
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
      const created = await this.#fileIO.writeIfAbsent(
        path,
        new TextEncoder().encode(JSON.stringify(marker)),
        signal,
      );
      if (!created) {
        this.#sourceMarkerLoaded = false;
        if (await this.#loadSourceMarker(signal)) return;
        throw logError('Delta source marker already exists but could not be read');
      }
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
      const parsed = parseLosslessJson(
        decodeUtf8(await this.#fileIO.read(path, signal), 'Delta source cluster marker'),
      );
      const marker = object(parsed);
      const version = marker?.['version'];
      const topic = marker?.['topic'];
      const clusterId = marker?.['clusterId'];
      if (
        version !== 1 ||
        typeof topic !== 'string' ||
        !topic ||
        typeof clusterId !== 'string' ||
        !clusterId.trim()
      ) {
        throw new TableflowError(
          'SCHEMA_UNSUPPORTED',
          'Delta source cluster marker has an unsupported format',
        );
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
      const created = await this.#fileIO.writeIfAbsent(
        path,
        new TextEncoder().encode(JSON.stringify(marker)),
        signal,
      );
      if (!created) {
        this.#sourceClusterMarkerLoaded = false;
        if (await this.#loadSourceClusterMarker(signal)) return;
        throw logError('Delta source cluster marker already exists but could not be read');
      }
      this.#sourceClusterMarker = marker;
      this.#sourceClusterMarkerLoaded = true;
    } catch (cause) {
      this.#sourceClusterMarkerLoaded = false;
      if (await this.#loadSourceClusterMarker(signal)) return;
      throw logError('Could not persist the Delta source cluster marker', cause);
    }
  }

  async #applySourceMarker(snapshot: DeltaTableSnapshot, signal?: AbortSignal): Promise<DeltaTableSnapshot> {
    const marker = await this.#loadSourceMarker(signal);
    const clusterMarker = await this.#loadSourceClusterMarker(signal);
    const recordedClusterId = snapshot.metadata.configuration[SOURCE_CLUSTER_ID_PROPERTY];
    if (
      recordedClusterId !== undefined &&
      this.#sourceClusterId !== undefined &&
      recordedClusterId !== this.#sourceClusterId
    ) {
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
    const hasSourceCheckpoint =
      snapshot.hasMaterializerTransaction ||
      snapshot.hasSourceOffsetFormatMarker ||
      snapshot.sourceOffsets.size > 0 ||
      snapshot.sourceTxnOffsets.size > 0;
    if (clusterMarker || marker || hasSourceCheckpoint || recordedClusterId !== undefined) {
      if (clusterMarker && recordedClusterId !== undefined && clusterMarker.clusterId !== recordedClusterId) {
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
    if (this.#allowUncheckpointedExistingTable) {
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
    let snapshot = loadedSnapshot ?? (await this.#loadSnapshot(signal));
    if (!snapshot) {
      const metadata = this.#metadataForSchema(schema);
      try {
        const created = await this.#fileIO.writeIfAbsent(
          tablePath(this.#location, `_delta_log/${commitName(0n)}`),
          stringifyActions([
            { commitInfo: this.#commitInfo('CREATE TABLE') },
            { protocol: protocolForSchema(undefined, schema) },
            { metaData: metadata },
          ]),
          signal,
        );
        snapshot = await this.#loadSnapshot(signal);
        if (!snapshot) throw logError('Delta table was initialized without a readable snapshot');
        // A competing creator may have committed a different field set.
        if (created && snapshot.metadata.id === metadata.id && snapshot.version === 0n) return snapshot;
      } catch (cause) {
        signal?.throwIfAborted();
        try {
          snapshot = await this.#loadSnapshot(signal);
        } catch {
          signal?.throwIfAborted();
          throw unknownCommit('CREATE TABLE', cause);
        }
        if (!snapshot) throw unknownCommit('CREATE TABLE', cause);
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
          if (JSON.stringify(latestSchema) === JSON.stringify(latest.schema)) return;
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
              ...(JSON.stringify(protocol) !== JSON.stringify(latest.protocol) ? [{ protocol }] : []),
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
        const staged = rows.length > 0 ? await this.#writeDataFile(rows, snapshot.schema, signal) : undefined;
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
          throw new TableflowError(
            'SCHEMA_UNSUPPORTED',
            'Delta append-only tables do not accept UPSERT writes',
          );
        }
        const targets = new DeltaMergeTargets(mergeColumns);
        for (const row of tombstones) targets.add(row);
        const rowBuckets = new Uint8Array(rows.length);
        for (let i = 0; i < rows.length; i++) rowBuckets[i] = targets.add(rows[i]!);
        const incomingBuckets = new Set(rowBuckets);
        const schema = deltaParquetSchema(snapshot.schema);
        const identity = {
          ...schema,
          fields: schema.fields.filter((field) => mergeColumns.includes(field.name)),
        };
        const actions: Record<string, unknown>[] = [];
        const stagedPaths: string[] = [];
        const buffers = new Map<number, Record<string, unknown>[]>();
        const write = (bucket: number, buffer: Record<string, unknown>[]) =>
          this.#writeDataFile(buffer, snapshot.schema, signal, mergeColumns, bucket);
        const staged = (file: { fullPath: string; add: DeltaAddFile }) => {
          stagedPaths.push(file.fullPath);
          actions.push({ add: file.add });
        };
        const bufferRow = (row: Record<string, unknown>, bucket: number): Promise<void> | undefined => {
          let buffer = buffers.get(bucket);
          if (!buffer) buffers.set(bucket, (buffer = []));
          buffer.push(row);
          if (buffer.length < MERGE_FILE_ROWS) return;
          buffers.set(bucket, []);
          return write(bucket, buffer).then(staged);
        };
        const bufferPrefix = async (prefix: Record<string, unknown>[], bucket: number) => {
          for (const row of prefix) {
            const flush = bufferRow(row, bucket);
            if (flush) await flush;
          }
          prefix.length = 0;
        };
        try {
          for (const file of snapshot.activeFiles) {
            const bucket = fileMergeBucket(file);
            if (targets.canSkip(bucket, file.stats)) continue;
            const ranges = await this.#openMergeFile(file, signal);
            // A missing tombstone in a wide file can be decided from the two
            // identity columns. Only a match or an oversized file needs payloads.
            if (
              this.#fileIO.readRange &&
              file.size >= 256 * 1024 &&
              bucket !== undefined &&
              !incomingBuckets.has(bucket) &&
              identity.fields.length === 2 &&
              schema.fields.length > 2
            ) {
              let scanned = 0;
              let keep = true;
              for await (const row of this.#readCurrentRows(ranges, file, identity, signal)) {
                if (++scanned > MERGE_FILE_ROWS || targets.retainedBucket(row, bucket) !== bucket) {
                  keep = false;
                  break;
                }
              }
              if (keep) continue;
            }
            // Statistics only identify candidates. Hold at most one tagged file's
            // prefix until a match or an oversized file requires a streaming rewrite.
            let pendingBucket = bucket;
            const prefix: Record<string, unknown>[] = [];
            for await (const row of this.#readCurrentRows(ranges, file, schema, signal)) {
              const retained = targets.retainedBucket(row, bucket);
              if (pendingBucket !== undefined) {
                if (retained === pendingBucket && prefix.length < MERGE_FILE_ROWS) {
                  prefix.push(row);
                  continue;
                }
                await bufferPrefix(prefix, pendingBucket);
                pendingBucket = undefined;
              }
              if (retained === undefined) continue;
              const flush = bufferRow(row, retained);
              if (flush) await flush;
            }
            if (pendingBucket !== undefined) {
              // Keep packing small files with incoming rows in the same bucket.
              if (prefix.length === MERGE_FILE_ROWS || !incomingBuckets.has(pendingBucket)) continue;
              await bufferPrefix(prefix, pendingBucket);
            }
            actions.push({
              remove: {
                path: file.path,
                deletionTimestamp: Date.now(),
                dataChange: true,
                extendedFileMetadata: true,
                partitionValues: file.partitionValues,
                size: file.size,
              },
            });
          }
          for (let i = 0; i < rows.length; i++) {
            const flush = bufferRow(rows[i]!, rowBuckets[i]!);
            if (flush) await flush;
          }
          // These buckets are independent. Wait for the entire group even on error so
          // cleanup sees every successful upload and the log keeps its original order.
          const remaining = [...buffers].filter(([, buffer]) => buffer.length > 0);
          for (let i = 0; i < remaining.length; i += MERGE_UPLOAD_CONCURRENCY) {
            const group = remaining.slice(i, i + MERGE_UPLOAD_CONCURRENCY);
            const results = await Promise.allSettled(group.map(([bucket, buffer]) => write(bucket, buffer)));
            for (const result of results) {
              if (result.status === 'fulfilled') staged(result.value);
            }
            const failure = results.find((result) => result.status === 'rejected');
            if (failure) throw failure.reason;
          }
          return { actions, stagedPaths };
        } catch (cause) {
          for (const path of stagedPaths) await this.#fileIO.delete(path).catch(() => {});
          throw cause;
        }
      },
      'MERGE',
      signal,
      loadedSnapshot,
    );
  }

  async #commitWithRetry(
    checkpoint: ReadonlyMap<string, DeltaSourceOffset> | undefined,
    build: (snapshot: DeltaTableSnapshot, version: bigint) => Promise<BuiltActions | undefined>,
    operation: string,
    signal?: AbortSignal,
    loadedSnapshot?: DeltaTableSnapshot,
  ): Promise<DeltaTableSnapshot> {
    let nextSnapshot = loadedSnapshot;
    let startingSnapshot = loadedSnapshot;
    let reusableAppend: BuiltActions | undefined;
    for (let attempt = 0; attempt < MAX_COMMIT_ATTEMPTS; attempt += 1) {
      signal?.throwIfAborted();
      const snapshot = nextSnapshot ?? (await this.#loadSnapshot(signal));
      if (!snapshot) throw logError('Delta table disappeared before a commit');
      startingSnapshot ??= snapshot;
      if (checkpoint && checkpointCovers(snapshot.sourceOffsets, checkpoint)) {
        if (snapshot !== loadedSnapshot) return snapshot;
        // A later RESTORE can rewind offsets without changing a single byte
        // of the supplied snapshot. Only acknowledge coverage at the live head.
        const current = await this.#loadSnapshot(signal);
        if (!current || current.metadata.id !== snapshot.metadata.id)
          throw logError(
            'The Delta table changed before acknowledging a replay; reload the active checkpoint',
          );
        if (!checkpointCovers(current.sourceOffsets, checkpoint))
          throw logError(
            'Delta source checkpoint moved backwards; reload the restored checkpoint',
            undefined,
            true,
          );
        return current;
      }
      validateDeltaCapabilities(snapshot);
      const version = snapshot.version + 1n;
      const built: BuiltActions | undefined = reusableAppend ?? (await build(snapshot, version));
      reusableAppend = undefined;
      if (!built) return snapshot;
      const committedCheckpoint = checkpointForCommit(snapshot, checkpoint);
      const sourceActions = committedCheckpoint
        ? sourceTransactionActions(snapshot, committedCheckpoint)
        : [];
      const sourceOffsetFormatAction =
        committedCheckpoint && !snapshot.hasSourceOffsetFormatMarker
          ? [
              {
                txn: {
                  appId: `${this.#appId}${SOURCE_OFFSET_FORMAT_SUFFIX}`,
                  version: 1,
                  lastUpdated: Date.now(),
                },
              },
            ]
          : [];
      const actions: Record<string, unknown>[] = [
        { commitInfo: this.#commitInfo(operation, committedCheckpoint) },
        ...built.actions,
        ...(committedCheckpoint ? [{ txn: { appId: this.#appId, version, lastUpdated: Date.now() } }] : []),
        ...sourceOffsetFormatAction,
        ...sourceActions,
      ];
      const encoded = stringifyActions(actions);
      // A restore during Parquet staging can leave the proposed version free
      // in a different table. Verify the inputs again before the atomic create.
      try {
        await this.#verifyPredecessor(snapshot, signal);
      } catch (cause) {
        await this.#cleanOrphanFiles(built.stagedPaths, snapshot.activeFiles);
        throw cause;
      }
      let failure: unknown;
      let uncertain = false;
      try {
        const created = await this.#fileIO.writeIfAbsent(
          tablePath(this.#location, `_delta_log/${commitName(version)}`),
          encoded,
          signal,
        );
        if (created) {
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
          this.#rememberSnapshot(committed, encoded);
          await this.#afterCommit(committed, signal);
          return committed;
        }
      } catch (cause) {
        if (cause instanceof DeltaCheckpointError) throw cause;
        signal?.throwIfAborted();
        uncertain = true;
        failure = cause;
      }

      // The same reconciliation applies to a competing commit and a lost
      // acknowledgment. A failed verification leaves the write outcome unknown.
      let latest: DeltaTableSnapshot | undefined;
      try {
        latest = await this.#loadSnapshot(signal);
      } catch (cause) {
        signal?.throwIfAborted();
        throw unknownCommit(operation, failure ?? cause);
      }
      if (!latest || latest.version < version) {
        if (uncertain) throw unknownCommit(operation, failure);
        throw logError(`Delta commit version ${version} already exists but is not yet visible`);
      }
      const observedCommit =
        latest.version === version && this.#snapshotCache === latest
          ? this.#cachedCommits.get(version)
          : undefined;
      if (observedCommit && observedCommit === hash('sha256', encoded)) {
        await this.#afterCommit(latest, signal);
        return latest;
      }

      const covered = checkpoint && checkpointCovers(latest.sourceOffsets, checkpoint);
      const rewound = sourceCheckpointMovedBackwards(snapshot, latest);
      const overlap = checkpoint && hasPartialBatchOverlap(startingSnapshot, latest, checkpoint);
      const schemaChanged = checkpoint && JSON.stringify(snapshot.schema) !== JSON.stringify(latest.schema);
      // An append file contains only this batch. It remains valid across a
      // verified, disjoint commit to the same schema. MERGE reads the target
      // files, so every retry must plan those replacements from scratch.
      if (
        operation === 'APPEND' &&
        snapshot.hasSourceOffsetFormatMarker &&
        observedCommit &&
        attempt + 1 < MAX_COMMIT_ATTEMPTS &&
        !covered &&
        !rewound &&
        !overlap &&
        !schemaChanged &&
        built.stagedPaths.length === 1 &&
        !latest.activeFiles.some(
          (file) => actionPathToLocation(this.#location, file.path) === built.stagedPaths[0],
        )
      ) {
        reusableAppend = built;
      } else {
        await this.#cleanStagedFilesAfterConflict(built.stagedPaths, version, latest.activeFiles, signal);
      }
      if (covered) return latest;
      if (rewound) {
        throw logError(
          'Delta source checkpoint moved backwards while committing; reload the restored checkpoint',
          failure,
          true,
        );
      }
      if (overlap) {
        throw logError(
          'A concurrent Delta commit advanced part of this Kafka batch; reload the active checkpoint before retrying it',
          failure,
          true,
        );
      }
      if (schemaChanged) {
        throw logError(
          'Delta schema changed during the commit; revalidate the Kafka batch before retrying',
          failure,
          true,
        );
      }
      nextSnapshot = latest;
    }
    throw logError(
      'Delta transaction log changed repeatedly while committing; the Kafka batch is ready for retry',
      undefined,
      true,
    );
  }

  async #afterCommit(snapshot: DeltaTableSnapshot, signal?: AbortSignal): Promise<void> {
    try {
      await this.#writeCheckpointIfDue(snapshot, signal);
    } catch (cause) {
      this.#onCheckpointError?.(new DeltaCheckpointError(snapshot.version, cause));
    }
  }

  #rememberSnapshot(snapshot: DeltaTableSnapshot, bytes?: Uint8Array, history = this.#cachedCommits): void {
    // An external maintenance commit can be byte-identical in two histories.
    // Keep the creation and last Tableflow commit as well as the current tip.
    const commits = new Map<bigint, string>();
    for (const version of [0n, snapshot.materializerTxnVersion, snapshot.version]) {
      if (version === undefined) continue;
      const digest = history.get(version);
      if (digest) commits.set(version, digest);
    }
    if (bytes) commits.set(snapshot.version, hash('sha256', bytes));
    this.#cachedCommits = commits;
    this.#snapshotCache = snapshot;
  }

  async #verifyPredecessor(snapshot: DeltaTableSnapshot, signal?: AbortSignal): Promise<void> {
    const current = (await this.#verifiedCache(signal)) ?? (await this.#loadSnapshot(signal));
    if (!isDeepStrictEqual(snapshot, current)) {
      throw logError('The Delta snapshot changed before publication; reload the active checkpoint');
    }
  }

  async #readCommit(version: bigint, signal?: AbortSignal): Promise<Uint8Array | undefined> {
    try {
      return await this.#fileIO.read(tablePath(this.#location, `_delta_log/${commitName(version)}`), signal);
    } catch (cause) {
      if (!isMissingFileError(cause)) throw cause;
      signal?.throwIfAborted();
      return undefined;
    }
  }

  async #verifiedCache(signal?: AbortSignal): Promise<DeltaTableSnapshot | undefined> {
    const cached = this.#snapshotCache;
    if (!cached || !this.#cachedCommits.has(cached.version)) return;
    const verified = await Promise.all(
      [...this.#cachedCommits].map(async ([version, digest]) => {
        const bytes = await this.#readCommit(version, signal);
        // Retention can retire a commit. Rediscover from the surviving history.
        if (!bytes) return false;
        if (hash('sha256', bytes) !== digest) {
          throw logError(
            `Delta commit ${version} changed at the cached location; verify the table before restarting`,
          );
        }
        return true;
      }),
    );
    return verified.every(Boolean) ? cached : undefined;
  }

  async #loadSnapshot(
    signal?: AbortSignal,
    targetVersion?: bigint,
    restores: RestoreHistory = new Map(),
  ): Promise<DeltaTableSnapshot | undefined> {
    const sourceMarker = await this.#loadSourceMarker(signal);
    await this.#loadSourceClusterMarker(signal);
    const previous = targetVersion === undefined ? this.#snapshotCache : undefined;
    // Probe the next version while checking the cached log. Only use its
    // bytes after all retained entries have matched.
    const [cache, next] = await Promise.all([
      previous && this.#verifiedCache(signal),
      previous?.hasSourceOffsetFormatMarker && this.#cachedCommits.has(previous.version)
        ? this.#readCommit(previous.version + 1n, signal)
        : undefined,
    ]);
    if (cache?.hasSourceOffsetFormatMarker) {
      const incremental = await this.#loadCachedSnapshot(cache, next, restores, signal);
      if (incremental) return incremental;
    }
    const directory = tablePath(this.#location, '_delta_log');
    const listed: { version: bigint; path: string }[] = [];
    const checkpoints = new Map<
      bigint,
      {
        single?: string;
        multipart: Map<number, Map<number, string>>;
      }
    >();
    let lastCheckpointVersion: bigint | undefined;
    let invalidCheckpointHint: unknown;
    let latestUuidCheckpointVersion: bigint | undefined;
    try {
      for await (const file of this.#fileIO.listFiles!(directory, signal)) {
        const relative = file.path.startsWith(`${directory}/`)
          ? file.path.slice(directory.length + 1)
          : (file.path.split('/').at(-1) ?? file.path);
        if (relative === '_last_checkpoint') {
          if (targetVersion !== undefined) continue;
          let hintBytes: Uint8Array;
          try {
            hintBytes = await this.#fileIO.read(file.path, signal);
          } catch (cause) {
            if (isMissingFileError(cause)) continue;
            throw cause;
          }
          try {
            const hint = parseLosslessJson(decodeUtf8(hintBytes, 'Delta _last_checkpoint'));
            lastCheckpointVersion = transactionVersion(object(hint)?.['version']);
            if (lastCheckpointVersion === undefined) throw new Error('Invalid checkpoint version');
          } catch (cause) {
            invalidCheckpointHint = new TableflowError(
              'KAFKA_RECORD_INVALID',
              'Invalid Delta checkpoint hint',
              {
                cause,
              },
            );
            // The hint is optional; discover checkpoints from the log listing.
          }
          continue;
        }
        if (relative.includes('/')) continue;
        const match = /^(\d{20})\.json$/u.exec(relative);
        if (match && (targetVersion === undefined || BigInt(match[1]!) <= targetVersion)) {
          listed.push({ version: BigInt(match[1]!), path: file.path });
        }
        const uuidCheckpoint = /^(\d{20})\.checkpoint\.[0-9a-f-]{36}\.(?:json|parquet)$/iu.exec(relative);
        if (uuidCheckpoint) {
          const version = BigInt(uuidCheckpoint[1]!);
          if (targetVersion !== undefined && version > targetVersion) continue;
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
        if (targetVersion !== undefined && version > targetVersion) continue;
        const checkpoint = checkpoints.get(version) ?? { multipart: new Map<number, Map<number, string>>() };
        if (single) {
          checkpoint.single = file.path;
        } else if (multipart) {
          const part = Number(multipart[2]);
          const total = Number(multipart[3]);
          if (
            Number.isSafeInteger(part) &&
            Number.isSafeInteger(total) &&
            part >= 1 &&
            total > 1 &&
            part <= total
          ) {
            const parts = checkpoint.multipart.get(total) ?? new Map<number, string>();
            parts.set(part, file.path);
            checkpoint.multipart.set(total, parts);
          }
        }
        checkpoints.set(version, checkpoint);
      }
    } catch (cause) {
      if (isMissingFileError(cause)) {
        if (previous)
          throw logError('The cached Delta transaction log disappeared; verify the table before restarting');
        this.#sourceOffsetsReset = sourceMarker !== undefined || this.#sourceClusterMarker !== undefined;
        return undefined;
      }
      throw logError('Could not list the Delta transaction log', cause);
    }
    listed.sort((left, right) => (left.version < right.version ? -1 : left.version > right.version ? 1 : 0));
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
    ].reduce<bigint | undefined>(
      (highest, version) =>
        version !== undefined && (highest === undefined || version > highest) ? version : highest,
      undefined,
    );
    if (previous && (highestVisibleVersion === undefined || highestVisibleVersion < previous.version)) {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        `Delta transaction log history ends at version ${highestVisibleVersion ?? 'before version 0'}, behind the cached version ${previous.version}; restore the table checkpoint before continuing`,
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
        if (
          highestUnreadableCheckpointVersion === undefined ||
          latestCheckpoint.version > highestUnreadableCheckpointVersion
        ) {
          highestUnreadableCheckpointVersion = latestCheckpoint.version;
        }
        const index = completeCheckpoints.indexOf(latestCheckpoint);
        latestCheckpoint = index > 0 ? completeCheckpoints[index - 1] : undefined;
        if (!latestCheckpoint && listed[0]?.version !== 0n && !cache) throw cause;
      }
    }
    let mutable: MutableDeltaSnapshot;
    let lastCommit: Uint8Array | undefined;
    const history = new Map(cache ? this.#cachedCommits : undefined);
    let lastWrite: Uint8Array | undefined;
    if (cache && (!latestCheckpoint || latestCheckpoint.version <= cache.version)) {
      mutable = mutableFromSnapshot(cache);
    } else if (latestCheckpoint) {
      mutable = mutableFromSnapshot(checkpointSnapshot!);
      lastCommit = await this.#checkRestoresBeforeCheckpoint(mutable, restores, signal);
    } else {
      if (listed.length === 0) {
        if (invalidCheckpointHint !== undefined && checkpoints.size === 0) {
          throw logError(
            'Delta checkpoint hint is invalid and no log history is available',
            invalidCheckpointHint,
          );
        }
        if (
          checkpoints.size > 0 ||
          lastCheckpointVersion !== undefined ||
          latestUuidCheckpointVersion !== undefined
        ) {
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
            removedFiles: new Map(),
            transactions: new Map(),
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
        throw new TableflowError(
          'SCHEMA_UNSUPPORTED',
          'Delta transaction log has a missing commit JSON file',
        );
      }
      lastCommit = await this.#fileIO.read(item.path, signal);
      const actions = parseCommit(decodeUtf8(lastCommit, 'Delta transaction log'));
      await this.#applyLogActions(mutable, actions, item.version, restores, signal);
      if (item.version === 0n) history.set(0n, hash('sha256', lastCommit));
      if (mutable.materializerTxnVersion === item.version) lastWrite = lastCommit;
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
    if (
      highestUnreadableCheckpointVersion !== undefined &&
      mutable.version < highestUnreadableCheckpointVersion
    ) {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        `Delta checkpoint at version ${highestUnreadableCheckpointVersion} could not be read, and the available history ends at version ${mutable.version}`,
      );
    }
    const tableflowSchema = mutable.metadata?.configuration[ICEBERG_SCHEMA_PROPERTY] !== undefined;
    const needsSourceCheckpoint =
      mutable.hasMaterializerTransaction || mutable.hasSourceOffsetFormatMarker || tableflowSchema;
    const legacyCommitIsCurrent =
      mutable.materializerTxnVersion !== undefined && mutable.materializerTxnVersion === mutable.version;
    if (
      needsSourceCheckpoint &&
      !mutable.hasSourceOffsetFormatMarker &&
      !mutable.sourceOffsetsFromMetadata &&
      (!mutable.sourceOffsetsFromCommitInfo || !legacyCommitIsCurrent)
    ) {
      const checkpointTxnVersion = legacyCommitIsCurrent ? mutable.materializerTxnVersion : undefined;
      const retainedCommit =
        checkpointTxnVersion === undefined
          ? undefined
          : listed.find((item) => item.version === checkpointTxnVersion);
      if (retainedCommit) {
        const actions = parseCommit(
          decodeUtf8(await this.#fileIO.read(retainedCommit.path, signal), 'Delta transaction log'),
        );
        const transactionIsCurrent = actions.some((action) => {
          const txn = object(action['txn']);
          return (
            txn?.['appId'] === this.#appId && transactionVersion(txn['version']) === checkpointTxnVersion
          );
        });
        const commitInfo = actions
          .map((action) => object(action['commitInfo']))
          .find((action) => action !== undefined);
        if (transactionIsCurrent && typeof commitInfo?.['userMetadata'] === 'string') {
          mergeOffsetCheckpoint(mutable.sourceOffsets, commitInfo['userMetadata']);
          mutable.sourceOffsetsFromCommitInfo = true;
        }
      }
      if (
        !mutable.sourceOffsetsFromMetadata &&
        (!mutable.sourceOffsetsFromCommitInfo || !legacyCommitIsCurrent)
      ) {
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
    if (targetVersion !== undefined) {
      if (mutable.version !== targetVersion) {
        throw logError(
          `Delta restore target version ${targetVersion} is unavailable; restore its log history`,
        );
      }
      return snapshotFromMutable(mutable);
    }
    if (previous && previous.metadata.id !== mutable.metadata?.id) {
      throw logError(
        'The Delta table at the cached location was replaced; verify the table before restarting',
      );
    }
    // A restart can land exactly on a checkpoint. Pin its matching JSON
    // while retained so idle polls can read only the log tail.
    const tip = listed.at(-1);
    if (!lastCommit && cache?.version !== mutable.version && tip?.version === mutable.version) {
      try {
        lastCommit = await this.#fileIO.read(tip.path, signal);
      } catch {
        signal?.throwIfAborted();
        // The checkpoint remains usable if its optional JSON is unavailable.
      }
    }
    // Checkpoint replay may have skipped both earlier commits.
    for (const version of [0n, mutable.materializerTxnVersion]) {
      if (version === undefined || version >= mutable.version || history.has(version)) continue;
      const path = listed.find((item) => item.version === version)?.path;
      if (!path) continue;
      try {
        const bytes =
          lastWrite && version === mutable.materializerTxnVersion
            ? lastWrite
            : await this.#fileIO.read(path, signal);
        history.set(version, hash('sha256', bytes));
      } catch (cause) {
        if (!isMissingFileError(cause)) throw cause;
      }
    }
    const snapshot = await this.#applySourceMarker(snapshotFromMutable(mutable), signal);
    this.#rememberSnapshot(snapshot, lastCommit, history);
    return snapshot;
  }

  async #loadCachedSnapshot(
    cache: DeltaTableSnapshot,
    first: Uint8Array | undefined,
    restores: RestoreHistory,
    signal?: AbortSignal,
  ): Promise<DeltaTableSnapshot | undefined> {
    let mutable: MutableDeltaSnapshot | undefined;
    let version = cache.version;
    let lastCommit: Uint8Array | undefined;
    let lastWrite: Uint8Array | undefined;
    for (let bytes = first; bytes; bytes = await this.#readCommit(version + 1n, signal)) {
      const nextVersion = version + 1n;
      mutable ??= mutableFromSnapshot(cache);
      lastCommit = bytes;
      await this.#applyLogActions(
        mutable,
        parseCommit(decodeUtf8(bytes, 'Delta transaction log')),
        nextVersion,
        restores,
        signal,
      );
      mutable.version = nextVersion;
      if (mutable.materializerTxnVersion === nextVersion) lastWrite = bytes;
      version = nextVersion;
    }

    // A cleaned log can have a newer checkpoint beyond a missing commit.
    try {
      const hint = parseLosslessJson(
        decodeUtf8(
          await this.#fileIO.read(tablePath(this.#location, '_delta_log/_last_checkpoint'), signal),
          'Delta _last_checkpoint',
        ),
      );
      const hintVersion = transactionVersion(object(hint)?.['version']);
      if (hintVersion === undefined || hintVersion > version) return undefined;
    } catch (cause) {
      signal?.throwIfAborted();
      if (!isMissingFileError(cause)) return undefined;
    }
    if (!mutable) return this.#applySourceMarker(cache, signal);
    if (
      mutable.sourceOffsets.size === 0 &&
      mutable.activeFiles.size > 0 &&
      (mutable.hasMaterializerTransaction || mutable.hasSourceOffsetFormatMarker)
    ) {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        `Delta checkpoint at version ${mutable.version} has no Kafka offsets for a nonempty table`,
      );
    }
    if (cache.metadata.id !== mutable.metadata?.id) {
      throw logError(
        'The Delta table at the cached location was replaced; verify the table before restarting',
      );
    }
    const snapshot = await this.#applySourceMarker(snapshotFromMutable(mutable), signal);
    const history = new Map(this.#cachedCommits);
    if (
      lastWrite &&
      mutable.materializerTxnVersion !== undefined &&
      mutable.materializerTxnVersion !== version
    )
      history.set(mutable.materializerTxnVersion, hash('sha256', lastWrite));
    this.#rememberSnapshot(snapshot, lastCommit, history);
    return snapshot;
  }

  async #applyLogActions(
    mutable: MutableDeltaSnapshot,
    actions: readonly Record<string, unknown>[],
    version: bigint,
    restores: RestoreHistory,
    signal?: AbortSignal,
  ): Promise<void> {
    applyActions(mutable, actions, this.#appId);
    await this.#restoreOffsetsIfNeeded(mutable, actions, version, restores, signal);
  }

  async #restoreOffsetsIfNeeded(
    mutable: MutableDeltaSnapshot,
    actions: readonly Record<string, unknown>[],
    version: bigint,
    restores: RestoreHistory,
    signal?: AbortSignal,
  ): Promise<void> {
    const info = actions
      .map((action) => object(action['commitInfo']))
      .find((action) => action?.['operation'] === 'RESTORE');
    if (!info) return;
    const target = transactionVersion(object(info['operationParameters'])?.['version']);
    if (target === undefined || target >= version) {
      throw logError(
        `Delta RESTORE at version ${version} has no usable target version; recover its Kafka checkpoint before continuing`,
      );
    }
    let positions = restores.get(target);
    if (!positions) {
      const restored = await this.#loadSnapshot(signal, target, restores);
      if (
        !restored ||
        (restored.sourceOffsets.size === 0 &&
          (restored.activeFiles.length > 0 ||
            (!restored.sourceOffsetsFromMetadata &&
              !restored.hasMaterializerTransaction &&
              !restored.hasSourceOffsetFormatMarker)))
      ) {
        throw logError(
          `Delta RESTORE target version ${target} has no complete Kafka checkpoint; recover it before continuing`,
        );
      }
      positions = restored.sourceOffsets;
      restores.set(target, positions);
    }
    const previous = mutable.sourceOffsets;
    mutable.sourceOffsets = new Map(positions);
    for (const known of [previous, mutable.sourceTxnOffsets]) {
      for (const [key, offset] of known) {
        if (!mutable.sourceOffsets.has(key)) mutable.sourceOffsets.set(key, { ...offset, nextOffset: 0n });
      }
    }
    mutable.sourceOffsetsFromMetadata = true;
    mutable.sourceOffsetsFromCommitInfo = false;
  }

  async #checkRestoresBeforeCheckpoint(
    mutable: MutableDeltaSnapshot,
    restores: RestoreHistory,
    signal?: AbortSignal,
  ): Promise<Uint8Array | undefined> {
    const lastWrite = mutable.materializerTxnVersion;
    if (lastWrite === undefined || lastWrite >= mutable.version) return;
    // Checkpoint files omit commitInfo, so inspect commits since the last Tableflow write.
    for (let version = lastWrite + 1n; version <= mutable.version; version += 1n) {
      signal?.throwIfAborted();
      let bytes: Uint8Array;
      try {
        bytes = await this.#fileIO.read(
          tablePath(this.#location, `_delta_log/${commitName(version)}`),
          signal,
        );
      } catch (cause) {
        throw logError(
          `Cannot check Delta version ${version} for RESTORE; retain its commit JSON or recover the Kafka checkpoint`,
          cause,
        );
      }
      const actions = parseCommit(decodeUtf8(bytes, 'Delta transaction log'));
      // Earlier Tableflow schema commits recorded the active positions in
      // metadata while retaining older transaction rows in the checkpoint.
      const schemaUpdate = actions.some((action) => {
        const info = object(action['commitInfo']);
        return info?.['engineInfo'] === 'tableflow' && info['operation'] === 'UPDATE SCHEMA';
      });
      if (schemaUpdate && mutable.hasSourceOffsetFormatMarker) {
        const metadata = actions.find((action) => action['metaData'] !== undefined)?.['metaData'];
        if (metadata !== undefined) {
          const offsets = validateMetadata(metadata).configuration[SOURCE_OFFSET_METADATA_PROPERTY];
          if (offsets !== undefined) {
            replaceOffsetCheckpoint(mutable.sourceOffsets, offsets);
            mutable.sourceOffsetsFromMetadata = true;
            mutable.sourceOffsetsFromCommitInfo = false;
          }
        }
      }
      await this.#restoreOffsetsIfNeeded(mutable, actions, version, restores, signal);
      if (version === mutable.version) return bytes;
    }
    return undefined;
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
      removedFiles: new Map(),
      transactions: new Map(),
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
        const ranges = await deltaParquetByName(
          {
            size: bytes.byteLength,
            read: async (offset, count) => bytes.subarray(offset, offset + count),
          },
          signal,
        );
        const rows = decodeParquetFile(ranges, DELTA_CHECKPOINT_SCHEMA, {
          nameMapping: parquetNameMapping(DELTA_CHECKPOINT_SCHEMA),
          ...(signal && { parquetReadSignal: signal }),
        });
        for await (const row of rows) applyActions(mutable, checkpointActions(row), this.#appId);
      }
      mutable.version = version;
      return snapshotFromMutable(mutable);
    } catch (cause) {
      if (cause instanceof TableflowError) throw cause;
      throw logError(`Could not load Delta checkpoint at version ${version}`, cause);
    }
  }

  async #writeCheckpointIfDue(snapshot: DeltaTableSnapshot, signal?: AbortSignal): Promise<void> {
    if (snapshot.version === 0n || snapshot.version % 10n !== 0n) return;
    const rows: Record<string, unknown>[] = [
      {
        metaData: {
          ...snapshot.metadata,
          format: { ...snapshot.metadata.format, options: snapshot.metadata.format.options },
          configuration: snapshot.metadata.configuration,
        },
      },
      { protocol: snapshot.protocol },
      ...snapshot.activeFiles.map((add) => ({ add })),
      ...snapshot.removedFiles.map((remove) => ({ remove })),
      ...snapshot.transactions.map((txn) => ({ txn })),
    ];
    let bytes: Uint8Array;
    try {
      bytes = encodeParquet(DELTA_CHECKPOINT_SCHEMA, rows);
    } catch (cause) {
      throw logError(`Could not encode the Delta checkpoint at version ${snapshot.version}`, cause);
    }
    const checkpointPath = tablePath(
      this.#location,
      `_delta_log/${commitName(snapshot.version).slice(0, -5)}.checkpoint.parquet`,
    );
    await this.#fileIO.writeIfAbsent(checkpointPath, bytes, signal);
    const hintPath = tablePath(this.#location, '_delta_log/_last_checkpoint');
    const hint = new TextEncoder().encode(`{"version":${snapshot.version},"size":${rows.length}}`);
    if (this.#fileIO.replace) {
      await this.#fileIO.replace(hintPath, hint, signal);
    } else {
      await this.#fileIO.writeIfAbsent(hintPath, hint, signal);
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
    bucket?: number,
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
    const stats =
      (statsColumns && mergeStats(rows, statsColumns)) ?? JSON.stringify({ numRecords: rows.length });
    return {
      fullPath,
      add: {
        path,
        partitionValues: {},
        size: bytes.byteLength,
        modificationTime: Date.now(),
        dataChange: true,
        stats,
        ...(bucket !== undefined && { tags: { [MERGE_BUCKET_TAG]: String(bucket) } }),
      },
    };
  }

  async #openMergeFile(file: DeltaAddFile, signal?: AbortSignal): Promise<RangeFile> {
    const location = actionPathToLocation(this.#location, file.path);
    try {
      const readRange = this.#fileIO.readRange;
      const bytes = readRange ? undefined : await this.#fileIO.read(location, signal);
      if (bytes && bytes.byteLength !== file.size)
        throw logError(`Delta data file '${file.path}' has an unexpected size`);
      const ranges = {
        size: file.size,
        read: (offset: number, length: number, readSignal?: AbortSignal) =>
          readRange
            ? readRange.call(
                this.#fileIO,
                location,
                BigInt(offset),
                length,
                BigInt(file.size),
                readSignal ?? signal,
              )
            : Promise.resolve(bytes!.subarray(offset, offset + length)),
      };
      return await deltaParquetByName(ranges, signal);
    } catch (cause) {
      throw logError(`Could not read active Delta data file '${file.path}' for UPSERT`, cause);
    }
  }

  async *#readCurrentRows(
    ranges: RangeFile,
    file: DeltaAddFile,
    schema: NativeSchema,
    signal?: AbortSignal,
  ): AsyncGenerator<Record<string, unknown>> {
    try {
      for await (const row of decodeParquetFile(ranges, schema, {
        nameMapping: parquetNameMapping(schema),
        ...(signal && { parquetReadSignal: signal }),
      })) {
        yield { ...row };
      }
    } catch (cause) {
      throw logError(`Could not read active Delta data file '${file.path}' for UPSERT`, cause);
    }
  }

  async #cleanStagedFilesAfterConflict(
    stagedPaths: readonly string[],
    conflictingVersion: bigint,
    activeFiles: readonly DeltaAddFile[],
    signal?: AbortSignal,
  ): Promise<void> {
    if (stagedPaths.length === 0) return;
    let actions: Record<string, unknown>[];
    try {
      actions = parseCommit(
        decodeUtf8(
          await this.#fileIO.read(
            tablePath(this.#location, `_delta_log/${commitName(conflictingVersion)}`),
            signal,
          ),
          'Delta conflict commit',
        ),
      );
    } catch {
      return;
    }
    const committedPaths = new Set(
      actions.flatMap((action) => {
        const addPath = object(action['add'])?.['path'];
        return typeof addPath === 'string' ? [actionPathToLocation(this.#location, addPath)] : [];
      }),
    );
    if (stagedPaths.some((path) => committedPaths.has(path))) return;
    await this.#cleanOrphanFiles(stagedPaths, activeFiles);
  }

  async #cleanOrphanFiles(
    stagedPaths: readonly string[],
    activeFiles: readonly DeltaAddFile[],
  ): Promise<void> {
    const active = new Set(activeFiles.map((file) => actionPathToLocation(this.#location, file.path)));
    await Promise.all(
      stagedPaths
        .filter((path) => !active.has(path))
        .map(async (path) => {
          try {
            await this.#fileIO.delete(path);
          } catch {
            // An unreferenced data file is safe to leave for later storage cleanup.
          }
        }),
    );
  }
}
