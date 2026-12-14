import { Buffer } from 'node:buffer';
import { randomUUID } from 'node:crypto';
import type { IcebergType, RestTable, Schema } from 'iceberg-typescript';
import type { FieldDefinition } from 'iceberg-typescript';
import { RestCatalog } from 'iceberg-typescript';
import { localFileIO } from 'iceberg-typescript/storage';
import type {
  KafkaConsumer,
  KafkaConsumerOffsetCommit,
  KafkaConsumerPartition,
  KafkaConsumerRecord,
} from 'kafka-platform/client';
import { KafkaClient } from 'kafka-platform/client';
import { SchemaRegistryClient } from './schema-registry-client.js';
import type {
  LatestSchemaResponse,
  SchemaLookupResponse,
  SchemaReference,
  SchemaSubjectVersionResponse,
} from './schema-registry-client.js';
import { avroFieldsForRecord, normalizeAvroRecord } from './avro-schema.js';
import { decodeConfluentJson, parseLosslessJson } from './confluent-json.js';
import type { JsonSchemaReference, JsonSchemaValidator } from './json-schema.js';
import { validateConfig } from './config.js';
import type { TableflowMaterializerConfig } from './config.js';
import {
  confluentSchemaId,
  decodeConfluentAvro,
  hasConfluentSchemaId,
} from './confluent-avro.js';
import { TableflowError } from './errors.js';
import {
  compileJsonSchemaValidator,
  jsonSchemaForEvolution,
  normalizeJsonRecord,
  resolveJsonSchemaReferences,
} from './json-schema.js';
import { icebergSchemaForSources } from './schema-mapping.js';
import type { SourceSchema } from './schema-mapping.js';
import { SchemaEvolutionTracker } from './schema-evolution.js';
import {
  compileProtobufSchema,
  decodeConfluentProtobuf,
  protobufMessageIsRecord,
  protobufSchemaForMessage,
} from './protobuf-schema.js';
import type { CompiledProtobufSchema } from './protobuf-schema.js';
import { DeltaTableWriter } from './delta-table.js';
import type { DeltaTableSnapshot } from './delta-table.js';
import { getRecordValue, setRecordValue } from './record.js';

interface CachedSchema {
  text: string;
  schemaType: 'AVRO' | 'JSON' | 'PROTOBUF';
  schema?: Record<string, unknown>;
  protobuf?: CompiledProtobufSchema;
  validateJson?: JsonSchemaValidator;
}

interface DecodedValue {
  role: 'key' | 'value';
  subject: string;
  version: number;
  schema: Record<string, unknown>;
  text: string;
  schemaType: 'AVRO' | 'JSON' | 'PROTOBUF';
  protobufMessageName?: string;
  fields?: FieldDefinition[];
  value: unknown;
}

interface ResolvedSourceSchema {
  source: SourceSchema;
  evolutionSchema: Record<string, unknown>;
}

interface HistoricalSchemaResolution {
  targetSchema: Schema;
}

interface SourceOffset {
  topic: string;
  partition: number;
  nextOffset: bigint;
}

interface MaterializedEvent {
  record: KafkaConsumerRecord;
  value?: DecodedValue;
  key?: DecodedValue;
  row?: Record<string, unknown>;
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
  throw new TableflowError('KAFKA_RECORD_INVALID', `Value is not an exact integer for Iceberg type '${type}'`);
}

function signedInteger(value: bigint, bits: 32 | 64, type: string): bigint {
  const limit = 1n << BigInt(bits - 1);
  if (value < -limit || value >= limit) {
    throw new TableflowError('KAFKA_RECORD_INVALID', `Value is outside the Iceberg '${type}' range`);
  }
  return value;
}

function coerceDecimal(value: unknown, type: string): string {
  const match = /^decimal\((\d+),(\d+)\)$/u.exec(type);
  if (!match) throw new TableflowError('SCHEMA_UNSUPPORTED', `Invalid Iceberg decimal type '${type}'`);
  const precision = Number(match[1]);
  const scale = Number(match[2]);
  if (!Number.isSafeInteger(precision) || precision < 1 || precision > 38 ||
    !Number.isSafeInteger(scale) || scale < 0 || scale > precision) {
    throw new TableflowError('SCHEMA_UNSUPPORTED', `Invalid Iceberg decimal type '${type}'`);
  }
  const input = typeof value === 'string'
    ? value
    : typeof value === 'bigint'
      ? value.toString()
      : typeof value === 'number' && Number.isSafeInteger(value)
        ? String(value)
        : undefined;
  const decimal = input && /^(-?)(\d+)(?:\.(\d+))?$/u.exec(input);
  if (!decimal) {
    throw new TableflowError('KAFKA_RECORD_INVALID', `Value is not an exact decimal for Iceberg type '${type}'`);
  }
  const negative = decimal[1] === '-';
  let whole = decimal[2]!.replace(/^0+(?=\d)/u, '');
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

function coerceValue(value: unknown, type: IcebergType): unknown {
  if (value === null || value === undefined) return value ?? null;
  if (typeof type === 'string') {
    if (type === 'int' || type === 'date') {
      return Number(signedInteger(integerValue(value, type), 32, type));
    }
    if (type === 'long' || type === 'timestamp' || type === 'timestamptz' ||
      type === 'timestamp_ns' || type === 'timestamptz_ns') {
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
    if (type === 'binary' && !(value instanceof Uint8Array)) {
      throw new TableflowError('KAFKA_RECORD_INVALID', "Value is not binary for Iceberg type 'binary'");
    }
    const fixed = /^fixed\[(\d+)\]$/u.exec(type);
    if (fixed) {
      if (!(value instanceof Uint8Array) || value.byteLength !== Number(fixed[1])) {
        throw new TableflowError('KAFKA_RECORD_INVALID', `Value does not match Iceberg type '${type}'`);
      }
      return value;
    }
    if (type === 'unknown') {
      throw new TableflowError('KAFKA_RECORD_INVALID', "Value is not null for Iceberg type 'unknown'");
    }
    return value;
  }
  switch (type.type) {
    case 'struct': {
      if (typeof value !== 'object' || value === null || Array.isArray(value)) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Iceberg struct value did not decode to an object');
      }
      const input = value as Record<string, unknown>;
      const output: Record<string, unknown> = {};
      for (const field of type.fields) {
        const item = getRecordValue(input, field.name);
        if (item === undefined || item === null) {
          if (field.required) {
            throw new TableflowError('KAFKA_RECORD_INVALID', `Required field '${field.name}' is null`);
          }
          setRecordValue(output, field.name, null);
        } else {
          setRecordValue(output, field.name, coerceValue(item, field.type));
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
        return coerceValue(item, type.element);
      });
    case 'map': {
      const entries = value instanceof Map
        ? [...value.entries()]
        : typeof value === 'object' && value !== null && !Array.isArray(value)
          ? Object.entries(value)
          : undefined;
      if (!entries) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Iceberg map value did not decode to a map');
      }
      return new Map(entries.map(([key, item]) => {
        if (key === null || key === undefined) {
          throw new TableflowError('KAFKA_RECORD_INVALID', 'Iceberg map keys cannot be null');
        }
        if ((item === null || item === undefined) && type['value-required']) {
          throw new TableflowError('KAFKA_RECORD_INVALID', 'Required Iceberg map value is null');
        }
        return [coerceValue(key, type.key), coerceValue(item, type.value)];
      }));
    }
  }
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

function projectType(type: IcebergType): unknown {
  if (typeof type === 'string') return type;
  if (type.type === 'struct') {
    return {
      type: 'struct',
      fields: type.fields.map((field) => ({
        name: field.name,
        required: field.required,
        type: projectType(field.type),
      })).sort((left, right) => left.name.localeCompare(right.name)),
    };
  }
  if (type.type === 'list') {
    return {
      type: 'list',
      elementRequired: type['element-required'],
      element: projectType(type.element),
    };
  }
  return {
    type: 'map',
    valueRequired: type['value-required'],
    key: projectType(type.key),
    value: projectType(type.value),
  };
}

function sameSchema(left: Schema, right: Schema): boolean {
  const project = (schema: Schema) => schema.fields.map((field) => ({
    name: field.name,
    required: field.required,
    type: projectType(field.type),
  })).sort((a, b) => a.name.localeCompare(b.name));
  return JSON.stringify(project(left)) === JSON.stringify(project(right));
}

function typeAllowsHistoricalProjection(tableType: IcebergType, recordType: IcebergType): boolean {
  if (typeof tableType === 'string' || typeof recordType === 'string') {
    return tableType === recordType;
  }
  if (tableType.type !== recordType.type) return false;
  if (tableType.type === 'struct' && recordType.type === 'struct') {
    const recordFields = new Map(recordType.fields.map((field) => [field.name, field]));
    for (const tableField of tableType.fields) {
      const recordField = recordFields.get(tableField.name);
      if (!recordField) {
        if (tableField.required) return false;
        continue;
      }
      if ((tableField.required && !recordField.required) ||
        !typeAllowsHistoricalProjection(tableField.type, recordField.type)) {
        return false;
      }
    }
    return recordType.fields.every((field) =>
      tableType.fields.some((tableField) => tableField.name === field.name));
  }
  if (tableType.type === 'list' && recordType.type === 'list') {
    return (!tableType['element-required'] || recordType['element-required']) &&
      typeAllowsHistoricalProjection(tableType.element, recordType.element);
  }
  if (tableType.type === 'map' && recordType.type === 'map') {
    return (!tableType['value-required'] || recordType['value-required']) &&
      typeAllowsHistoricalProjection(tableType.key, recordType.key) &&
      typeAllowsHistoricalProjection(tableType.value, recordType.value);
  }
  return false;
}

function schemaAllowsHistoricalProjection(tableSchema: Schema, recordSchema: Schema): boolean {
  const recordFields = new Map(recordSchema.fields.map((field) => [field.name, field]));
  for (const tableField of tableSchema.fields) {
    const recordField = recordFields.get(tableField.name);
    if (!recordField) {
      if (tableField.required) return false;
      continue;
    }
    if ((tableField.required && !recordField.required) ||
      !typeAllowsHistoricalProjection(tableField.type, recordField.type)) {
      return false;
    }
  }
  return recordSchema.fields.every((field) =>
    tableSchema.fields.some((tableField) => tableField.name === field.name));
}

function typeRetainedInLatest(tableType: IcebergType, latestType: IcebergType): boolean {
  if (typeof tableType === 'string' || typeof latestType === 'string') {
    return tableType === latestType;
  }
  if (tableType.type !== latestType.type) return false;
  if (tableType.type === 'struct' && latestType.type === 'struct') {
    const latestFields = new Map(latestType.fields.map((field) => [field.name, field]));
    return tableType.fields.every((field) => {
      const latestField = latestFields.get(field.name);
      return latestField !== undefined && typeRetainedInLatest(field.type, latestField.type);
    });
  }
  if (tableType.type === 'list' && latestType.type === 'list') {
    return typeRetainedInLatest(tableType.element, latestType.element);
  }
  if (tableType.type === 'map' && latestType.type === 'map') {
    return typeRetainedInLatest(tableType.key, latestType.key) &&
      typeRetainedInLatest(tableType.value, latestType.value);
  }
  return false;
}

function schemaFieldsRetainedInLatest(tableSchema: Schema, latestSchema: Schema): boolean {
  const latestFields = new Map(latestSchema.fields.map((field) => [field.name, field]));
  return tableSchema.fields.every((field) => {
    const latestField = latestFields.get(field.name);
    return latestField !== undefined && typeRetainedInLatest(field.type, latestField.type);
  });
}

function metadataNames(
  scheme: 'PORTABLE' | 'DEFAULT',
): [string, string, string, string, string] {
  const prefix = scheme === 'PORTABLE' ? 'cflt_metadata_' : '$$';
  return [
    `${prefix}topic`,
    `${prefix}partition`,
    `${prefix}offset`,
    `${prefix}timestamp`,
    scheme === 'PORTABLE' ? 'cflt_metadata_leader_epoch' : '$$leader-epoch',
  ];
}

function recordValue(value: unknown, label: string): Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new TableflowError('KAFKA_RECORD_INVALID', `${label} must decode to a record`);
  }
  return value as Record<string, unknown>;
}

interface AvroReferenceDefinition {
  name: string;
  schema: unknown;
}

function avroDefinitionName(schema: Record<string, unknown>): string | undefined {
  if (typeof schema['name'] !== 'string' || !schema['name']) return undefined;
  const name = schema['name'];
  if (name.includes('.')) return name;
  return typeof schema['namespace'] === 'string' && schema['namespace']
    ? `${schema['namespace']}.${name}`
    : name;
}

function expandAvroReferences(
  schema: unknown,
  references: readonly AvroReferenceDefinition[],
): unknown {
  const names = new Map<string, AvroReferenceDefinition>();
  const ambiguousShortNames = new Set<string>();
  for (const reference of references) {
    names.set(reference.name, reference);
    if (typeof reference.schema === 'object' && reference.schema !== null &&
      !Array.isArray(reference.schema)) {
      const definition = reference.schema as Record<string, unknown>;
      const fullName = avroDefinitionName(definition);
      if (fullName) names.set(fullName, reference);
      const shortName = typeof definition['name'] === 'string'
        ? definition['name'].split('.').at(-1)!
        : undefined;
      if (shortName) {
        if (names.has(shortName) && names.get(shortName) !== reference) {
          ambiguousShortNames.add(shortName);
        } else {
          names.set(shortName, reference);
        }
      }
    }
  }
  for (const shortName of ambiguousShortNames) names.delete(shortName);

  const inserted = new Set<string>();
  const expand = (input: unknown, namespace = ''): unknown => {
    if (typeof input === 'string') {
      const fullName = input.includes('.') || !namespace ? input : `${namespace}.${input}`;
      const reference = names.get(input) ?? names.get(fullName);
      if (!reference) return input;
      if (inserted.has(reference.name)) return input;
      inserted.add(reference.name);
      const referenced = reference.schema as Record<string, unknown>;
      const childName = avroDefinitionName(referenced);
      const childNamespace = childName?.includes('.')
        ? childName.slice(0, childName.lastIndexOf('.'))
        : namespace;
      return expand(reference.schema, childNamespace);
    }
    if (Array.isArray(input)) return input.map((item) => expand(item, namespace));
    if (typeof input !== 'object' || input === null) return input;

    const source = input as Record<string, unknown>;
    const fullName = avroDefinitionName(source);
    const childNamespace = fullName?.includes('.')
      ? fullName.slice(0, fullName.lastIndexOf('.'))
      : typeof source['namespace'] === 'string'
        ? source['namespace']
        : namespace;
    const result: Record<string, unknown> = { ...source };
    if (Array.isArray(source['fields'])) {
      result['fields'] = source['fields'].map((rawField) => {
        if (typeof rawField !== 'object' || rawField === null || Array.isArray(rawField)) return rawField;
        const field = rawField as Record<string, unknown>;
        return { ...field, type: expand(field['type'], childNamespace) };
      });
    }
    if (source['items'] !== undefined) result['items'] = expand(source['items'], childNamespace);
    if (source['values'] !== undefined) result['values'] = expand(source['values'], childNamespace);
    if (typeof source['type'] === 'object' && source['type'] !== null) {
      result['type'] = expand(source['type'], childNamespace);
    }
    return result;
  };
  return expand(schema);
}

function schemaIsRecord(
  schemaType: 'AVRO' | 'JSON' | 'PROTOBUF',
  schema: Record<string, unknown>,
): boolean {
  return schemaType === 'AVRO'
    ? schema['type'] === 'record'
    : schemaType === 'PROTOBUF'
      ? schema['type'] === 'record'
      : typeof schema['properties'] === 'object' && schema['properties'] !== null &&
        !Array.isArray(schema['properties']) &&
        (schema['type'] === undefined || schema['type'] === 'object' ||
          (Array.isArray(schema['type']) &&
            schema['type'].filter((branch) => branch !== 'null').length === 1 &&
            schema['type'].includes('object')));
}

function normalizeSourceRecord(decoded: DecodedValue): Record<string, unknown> {
  if (decoded.schemaType === 'AVRO') return normalizeAvroRecord(decoded.value, decoded.schema);
  if (decoded.schemaType === 'JSON') return normalizeJsonRecord(decoded.value, decoded.schema);
  return recordValue(decoded.value, 'Protobuf value');
}

function offsetKey(topic: string, partition: number): string {
  return `${topic}\u0000${partition}`;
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

function offsetCommits(
  records: readonly KafkaConsumerRecord[],
  checkpoints: ReadonlyMap<string, SourceOffset>,
): KafkaConsumerOffsetCommit[] {
  const latest = new Map<string, KafkaConsumerOffsetCommit>();
  for (const record of records) {
    const key = offsetKey(record.topic, record.partition);
    const recordOffset = record.offset + 1n;
    const checkpoint = checkpoints.get(key)?.nextOffset;
    const next = checkpoint !== undefined && checkpoint > recordOffset
      ? checkpoint
      : recordOffset;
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

export interface TableflowMaterializerStatus {
  readonly state: 'starting' | 'running' | 'stopped' | 'failed';
  readonly topic: string;
  readonly table: string;
  readonly recordsRead: bigint;
  readonly recordsWritten: bigint;
  readonly recordsSkipped: bigint;
  readonly lastSkippedRecord: {
    readonly topic: string;
    readonly partition: number;
    readonly offset: bigint;
    readonly error: string;
  } | undefined;
  readonly tombstonesSkipped: bigint;
  readonly tombstonesDeleted: bigint;
  readonly lastCommittedAt: string | undefined;
  readonly lastError: string | undefined;
}

export class TableflowMaterializer {
  readonly #config: TableflowMaterializerConfig;
  readonly #kafka: KafkaClient;
  #consumer: KafkaConsumer | undefined;
  readonly #registry: SchemaRegistryClient;
  readonly #schemaCache = new Map<number, CachedSchema>();
  readonly #schemaVersionCache = new Map<string, number>();
  readonly #schemaHistoryCache = new Map<string, Map<number, ResolvedSourceSchema>>();
  readonly #schemaEvolution = new SchemaEvolutionTracker();
  readonly #catalogPromise: Promise<RestCatalog> | undefined;
  readonly #delta: DeltaTableWriter | undefined;
  #table: RestTable | undefined;
  #tableSchema: Schema | undefined;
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
  #lastCommittedAt: string | undefined;
  #lastError: string | undefined;
  #runStarted = false;
  #closePromise: Promise<void> | undefined;

  constructor(config: TableflowMaterializerConfig) {
    this.#config = validateConfig(config);
    this.#kafka = new KafkaClient(config.kafka);
    this.#registry = new SchemaRegistryClient(config.schemaRegistry);
    if ((config.table.format ?? 'ICEBERG') === 'ICEBERG') {
      const catalog = config.catalog!;
      const { url, token, oauth2, ...catalogOptions } = catalog;
      const authOptions = oauth2
        ? { oauth2 }
        : token
          ? { token }
          : {};
      this.#catalogPromise = RestCatalog.connect(url, {
        ...catalogOptions,
        ...authOptions,
      });
      this.#delta = undefined;
    } else {
      const delta = config.delta!;
      const fileIO = delta.fileIO ?? (delta.allowLocalFileIO ? localFileIO : undefined);
      if (!fileIO) {
        throw new TableflowError('INVALID_CONFIG', 'Delta storage needs a WritableFileIO adapter');
      }
      this.#delta = new DeltaTableWriter({
        location: delta.location,
        fileIO,
        appId: `tableflow:${config.kafka.topic}:${config.kafka.groupId}`,
        sourceTopic: config.kafka.topic,
        ...(config.table.allowUncheckpointedExistingTable !== undefined && {
          allowUncheckpointedExistingTable: config.table.allowUncheckpointedExistingTable,
        }),
      });
      this.#catalogPromise = undefined;
    }
  }

  get status(): TableflowMaterializerStatus {
    return {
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
      lastError: this.#lastError,
    };
  }

  async run(options: { signal?: AbortSignal } = {}): Promise<void> {
    const { signal } = options;
    if (this.#runStarted) {
      throw new TableflowError('INVALID_CONFIG', 'A materializer instance can only be run once');
    }
    this.#runStarted = true;
    let runFailure: unknown;
    let hasRunFailure = false;
    try {
      signal?.throwIfAborted();
      await this.#identifyKafkaCluster(signal);
      await this.#loadExistingTable(signal);
      const consumer = this.#createConsumer();
      this.#consumer = consumer;
      consumer.subscribe([this.#config.kafka.topic]);
      this.#state = 'running';
      while (!signal?.aborted) {
        const records = await consumer.poll(signal ? { signal } : {});
        if (records.length === 0) continue;
        this.#recordsRead += BigInt(records.length);
        if (!await this.#materialize(records, signal)) continue;
        await consumer.commit(offsetCommits(records, this.#sourceOffsets));
        this.#lastCommittedAt = new Date().toISOString();
      }
      this.#state = 'stopped';
    } catch (cause) {
      runFailure = cause;
      hasRunFailure = true;
      if (signal?.aborted) {
        this.#state = 'stopped';
        return;
      }
      this.#state = 'failed';
      this.#lastError = cause instanceof Error ? cause.message : String(cause);
      throw cause;
    } finally {
      try {
        await this.close();
      } catch (closeFailure) {
        if (!hasRunFailure) {
          this.#state = 'failed';
          this.#lastError = closeFailure instanceof Error ? closeFailure.message : String(closeFailure);
          throw closeFailure;
        }
        if (runFailure instanceof Error) {
          try {
            Object.defineProperty(runFailure, 'closeError', {
              value: closeFailure,
              configurable: true,
            });
          } catch {
            // Keep the materialization error as the primary failure.
          }
        }
      }
    }
  }

  async #identifyKafkaCluster(signal?: AbortSignal): Promise<void> {
    signal?.throwIfAborted();
    let clusterId: string;
    try {
      clusterId = (await raceWithSignal(
        this.#kafka.admin.cluster.describeCluster(),
        signal,
      )).clusterId;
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

  #createConsumer(): KafkaConsumer {
    const configuredListener = this.#config.consumer?.rebalanceListener;
    const rebalanceListener = {
      ...(configuredListener?.onPartitionsRevoked && {
        onPartitionsRevoked: (partitions: readonly KafkaConsumerPartition[]) =>
          configuredListener.onPartitionsRevoked?.call(configuredListener, partitions),
      }),
      ...(configuredListener?.onPartitionsLost && {
        onPartitionsLost: (partitions: readonly KafkaConsumerPartition[]) =>
          configuredListener.onPartitionsLost?.call(configuredListener, partitions),
      }),
      onPartitionsAssigned: async (partitions: readonly KafkaConsumerPartition[]) => {
        await configuredListener?.onPartitionsAssigned?.call(configuredListener, partitions);
        await this.#restoreAssignedPartitions(partitions);
      },
    };
    return this.#kafka.consumer({
      ...this.#config.consumer,
      groupId: this.#config.kafka.groupId,
      autoOffsetReset: this.#hasSourceCheckpoint
        ? 'earliest'
        : this.#config.kafka.autoOffsetReset ?? 'earliest',
      isolationLevel: this.#config.consumer?.isolationLevel ?? 'read_committed',
      rebalanceListener,
    });
  }

  async #restoreAssignedPartitions(
    partitions: readonly KafkaConsumerPartition[],
  ): Promise<void> {
    const consumer = this.#consumer;
    if (!consumer) return;
    for (const partition of partitions) {
      if (partition.topic !== this.#config.kafka.topic) continue;
      const checkpoint = this.#sourceOffsets.get(offsetKey(partition.topic, partition.partition));
      if (checkpoint) {
        await consumer.seek(partition, checkpoint.nextOffset);
      } else if (this.#sourceOffsetsReset) {
        await consumer.seek(partition, 0n);
      }
    }
  }

  async #loadExistingTable(signal?: AbortSignal): Promise<void> {
    if (this.#delta) {
      const snapshot = await this.#delta.load(signal);
      this.#sourceCheckpointLoaded = true;
      if (snapshot) {
        this.#assertSourceTopic(snapshot.sourceOffsets.values());
        this.#tableSchema = snapshot.schema;
        this.#sourceOffsets = new Map(snapshot.sourceOffsets);
        this.#hasSourceCheckpoint = snapshot.hasMaterializerTransaction ||
          snapshot.hasSourceOffsetFormatMarker || snapshot.sourceOffsets.size > 0 ||
          snapshot.sourceOffsetsReset;
        this.#sourceOffsetsReset = snapshot.sourceOffsetsReset;
      }
      this.#sourceOffsetsReset = this.#delta.sourceOffsetsReset;
      this.#hasSourceCheckpoint ||= this.#sourceOffsetsReset;
      return;
    }
    if (!this.#catalogPromise) {
      throw new TableflowError('INVALID_CONFIG', 'Iceberg output needs a REST catalog');
    }
    const catalog = await this.#catalogPromise;
    const namespace = this.#config.table.namespace;
    if (!await catalog.namespaceExists(namespace)) return;
    const identifier = {
      namespace,
      name: this.#config.table.name ?? this.#config.kafka.topic,
    };
    if (!await catalog.tableExists(identifier)) return;
    this.#table = await catalog.loadTable(identifier, { signal });
    this.#tableSchema = this.#table.schema as Schema;
    await this.#loadSourceCheckpoint(signal);
    await this.#ensureSourceTopicMarker(signal);
  }

  async #loadSourceCheckpoint(signal?: AbortSignal): Promise<void> {
    if (this.#sourceCheckpointLoaded || !this.#table) return;
    this.#sourceCheckpointLoaded = true;
    const snapshots = this.#table.metadata.snapshots ?? [];
    const currentSnapshotId = this.#table.metadata['current-snapshot-id'];
    const snapshotLog = this.#table.metadata['snapshot-log'] ?? [];
    const resolvedSnapshotId = currentSnapshotId !== undefined
      ? currentSnapshotId
      : snapshotLog.at(-1)?.['snapshot-id'];
    if (currentSnapshotId === undefined && resolvedSnapshotId === undefined && snapshots.length > 0) {
      throw new TableflowError(
        'MATERIALIZATION_FAILED',
        'Cannot determine the active Iceberg snapshot for Kafka offset recovery',
      );
    }
    const currentSnapshot = resolvedSnapshotId === undefined || resolvedSnapshotId === null ||
      resolvedSnapshotId === -1n
      ? undefined
      : snapshots.find((snapshot) => snapshot['snapshot-id'] === resolvedSnapshotId);
    if (resolvedSnapshotId !== undefined && resolvedSnapshotId !== null && resolvedSnapshotId !== -1n &&
      !currentSnapshot) {
      throw new TableflowError(
        'MATERIALIZATION_FAILED',
        'The active Iceberg snapshot is missing from table metadata; Kafka offsets cannot be recovered safely',
      );
    }
    const activeSnapshotIsEmpty = async (): Promise<boolean> => {
      if (!currentSnapshot) return true;
      const totalRecords = currentSnapshot.summary?.['total-records'];
      if (typeof totalRecords === 'string' && /^\d+$/u.test(totalRecords)) {
        return BigInt(totalRecords) === 0n;
      }
      try {
        return await this.#table!.countRows(signal ? { signal } : {}) === 0n;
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
    const encoded = currentSnapshot?.summary?.[SOURCE_OFFSET_SUMMARY];
    if (encoded === undefined) {
      const hasRetainedCheckpoint = snapshots.some(
        (snapshot) => snapshot.summary?.[SOURCE_OFFSET_SUMMARY] !== undefined,
      );
      const legacyCheckpoint = this.#table.properties()[SOURCE_OFFSET_SUMMARY];
      const activeTableIsEmpty = await activeSnapshotIsEmpty();
      if (hasRetainedCheckpoint || legacyCheckpoint !== undefined || markedTopic !== undefined) {
        if (activeTableIsEmpty) {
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
      checkpoint = JSON.parse(encoded) as unknown;
    } catch (cause) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Iceberg source offset checkpoint is invalid JSON', { cause });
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
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Iceberg source offset checkpoint has an invalid entry');
      }
      const item = value as Record<string, unknown>;
      if (typeof item['topic'] !== 'string' || !item['topic'] ||
        !Number.isSafeInteger(item['partition']) ||
        (item['partition'] as number) < 0 || typeof item['nextOffset'] !== 'string' ||
        !/^\d+$/u.test(item['nextOffset'])) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Iceberg source offset checkpoint has invalid coordinates');
      }
      const sourceOffset: SourceOffset = {
        topic: item['topic'],
        partition: item['partition'] as number,
        nextOffset: BigInt(item['nextOffset']),
      };
      this.#assertSourceTopic([sourceOffset]);
      const key = offsetKey(sourceOffset.topic, sourceOffset.partition);
      if (seenOffsets.has(key)) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Iceberg source offset checkpoint contains duplicate partitions');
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
    signal?: AbortSignal,
  ): Promise<boolean> {
    const mode = this.#config.table.writeMode ?? 'APPEND';
    let deltaSnapshot: DeltaTableSnapshot | undefined;
    if (this.#delta && this.#tableSchema) {
      deltaSnapshot = await this.#delta.load(signal);
      if (deltaSnapshot) {
        this.#assertSourceTopic(deltaSnapshot.sourceOffsets.values());
        const checkpointRewound = this.#sourceOffsetsReset !== deltaSnapshot.sourceOffsetsReset ||
          (!deltaSnapshot.sourceOffsetsReset && [...this.#sourceOffsets].some(([key, offset]) => {
            const active = deltaSnapshot!.sourceOffsets.get(key);
            return !active || active.nextOffset < offset.nextOffset;
          }));
        this.#tableSchema = deltaSnapshot.schema;
        this.#sourceOffsets = new Map(deltaSnapshot.sourceOffsets);
        this.#hasSourceCheckpoint = deltaSnapshot.hasMaterializerTransaction ||
          deltaSnapshot.hasSourceOffsetFormatMarker || deltaSnapshot.sourceOffsets.size > 0 ||
          deltaSnapshot.sourceOffsetsReset;
        this.#sourceOffsetsReset = deltaSnapshot.sourceOffsetsReset;
        if (checkpointRewound && this.#consumer) {
          await this.#restoreAssignedPartitions(this.#consumer.assignment);
          return false;
        }
      }
    }
    const staleRecord = records.find((record) => {
      const checkpoint = this.#sourceOffsets.get(offsetKey(record.topic, record.partition));
      return checkpoint !== undefined && record.offset < checkpoint.nextOffset;
    });
    if (staleRecord) {
      const checkpoint = this.#sourceOffsets.get(offsetKey(staleRecord.topic, staleRecord.partition))!;
      throw new TableflowError(
        'MATERIALIZATION_FAILED',
        `Kafka resumed ${staleRecord.topic} partition ${staleRecord.partition} at offset ${staleRecord.offset}, before the table checkpoint ${checkpoint.nextOffset}`,
      );
    }
    const pending = records.filter((record) => {
      const checkpoint = this.#sourceOffsets.get(offsetKey(record.topic, record.partition));
      return !checkpoint || record.offset >= checkpoint.nextOffset;
    });
    if (pending.length === 0) return true;

    const latestSchemas = new Map<string, LatestSchemaResponse>();
    const subjectVersions = new Map<string, number[]>();
    const schemaHistory = new Map<string, Map<number, ResolvedSourceSchema>>();

    const appendRows: Record<string, unknown>[] = [];
    const latestUpsertEvents = new Map<string, MaterializedEvent>();
    const skippedRecords: { record: KafkaConsumerRecord; error: string }[] = [];
    let skippedTombstones = 0n;
    const skipInvalidRecord = (record: KafkaConsumerRecord, cause: unknown): boolean => {
      if (this.#config.table.recordFailureStrategy !== 'SKIP' ||
        !(cause instanceof TableflowError) || cause.code !== 'KAFKA_RECORD_INVALID') {
        return false;
      }
      skippedRecords.push({ record, error: cause.message });
      return true;
    };
    const metadataNamesForTable = metadataNames(
      this.#config.table.metadataColumnNamingScheme ?? 'PORTABLE',
    );
    const tableRow = ({ record, key, value }: MaterializedEvent): Record<string, unknown> => {
      if (!value) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Kafka tombstone has no table row');
      }
      const row: Record<string, unknown> = {
        ...(key && schemaIsRecord(key.schemaType, key.schema)
          ? normalizeSourceRecord(key)
          : {}),
        ...normalizeSourceRecord(value),
      };
      row['cflt_key'] = record.key === null
        ? null
        : Buffer.from(record.key).toString('base64');
      row[metadataNamesForTable[0]] = record.topic;
      row[metadataNamesForTable[1]] = record.partition;
      row[metadataNamesForTable[2]] = record.offset;
      row[metadataNamesForTable[3]] = record.timestamp < 0n
        ? null
        : record.timestamp * 1_000n;
      row[metadataNamesForTable[4]] = record.leaderEpoch ?? null;
      return rowForTable(row, this.#tableSchema!);
    };

    for (const record of pending) {
      signal?.throwIfAborted();
      if (record.value === null) {
        if (mode === 'APPEND') {
          skippedTombstones += 1n;
          continue;
        }
        let key: DecodedValue | undefined;
        let identity: string;
        try {
          if (record.key === null) {
            throw new TableflowError('KAFKA_RECORD_INVALID', 'UPSERT tombstones require a Kafka key');
          }
          key = record.key.byteLength > 0
            ? await this.#tryDecode(record.key, 'key', latestSchemas, signal)
            : undefined;
          identity = this.#upsertIdentity(record);
        } catch (cause) {
          if (skipInvalidRecord(record, cause)) continue;
          throw cause;
        }
        latestUpsertEvents.set(identity, {
          record,
          ...(key && { key }),
        });
        continue;
      }

      let value: DecodedValue;
      let key: DecodedValue | undefined;
      try {
        if (mode === 'UPSERT' && record.key === null) {
          throw new TableflowError('KAFKA_RECORD_INVALID', 'UPSERT records require a Kafka key');
        }
        const decodedValue = await this.#decode(record.value, 'value', latestSchemas, signal);
        if (!decodedValue) {
          throw new TableflowError('SCHEMA_UNSUPPORTED', 'Kafka value schema cannot be materialized');
        }
        value = decodedValue;
        key = record.key !== null && record.key.byteLength > 0
          ? await this.#tryDecode(record.key, 'key', latestSchemas, signal)
          : undefined;
      } catch (cause) {
        if (skipInvalidRecord(record, cause)) continue;
        throw cause;
      }
      const schema = icebergSchemaForSources(
        key ? {
          format: key.schemaType,
          schema: key.schema,
          ...(key.fields && { fields: key.fields }),
        } : undefined,
        {
          format: value.schemaType,
          schema: value.schema,
          ...(value.fields && { fields: value.fields }),
        },
        metadataNamesForTable,
        mode === 'APPEND',
      );
      const schemaSources = key ? [value, key] : [value];
      const historicalResolution = await this.#historicalTargetSchema(
        schema,
        schemaSources,
        latestSchemas,
        subjectVersions,
        schemaHistory,
        signal,
      );
      const targetSchema = historicalResolution?.targetSchema ?? schema;
      const ensuredDeltaSnapshot = await this.#ensureTable(
        targetSchema,
        false,
        signal,
        deltaSnapshot,
      );
      if (ensuredDeltaSnapshot) deltaSnapshot = ensuredDeltaSnapshot;
      if (!this.#tableSchema || (!sameSchema(this.#tableSchema, schema) &&
        !(historicalResolution && schemaAllowsHistoricalProjection(this.#tableSchema, schema)))) {
        throw new TableflowError(
          'SCHEMA_EVOLUTION_REQUIRED',
          `Kafka topic '${record.topic}' changed its table schema; update the table schema before continuing`,
        );
      }
      const event = { record, value, ...(key && { key }) };
      let row: Record<string, unknown>;
      try {
        row = tableRow(event);
      } catch (cause) {
        if (skipInvalidRecord(record, cause)) continue;
        throw cause;
      }
      if (mode === 'APPEND') {
        appendRows.push(row);
      } else {
        latestUpsertEvents.set(this.#upsertIdentity(record), { ...event, row });
      }
    }

    if (mode === 'APPEND') {
      const checkpoint = nextSourceOffsets(this.#sourceOffsets, pending);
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
          this.#table = await this.#table!.append(appendRows, {
            signal,
            snapshotSummary: snapshotOffsetSummary(checkpoint),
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
    for (const event of latestUpsertEvents.values()) {
      if (event.value) {
        if (!event.row) {
          throw new TableflowError('KAFKA_RECORD_INVALID', 'UPSERT record has no materialized row');
        }
        upsertRows.push(event.row);
      } else {
        tombstoneRows.push({
          cflt_key: Buffer.from(event.record.key!).toString('base64'),
          [metadataNamesForTable[1]]: event.record.partition,
        });
      }
    }

    const hasTable = this.#delta ? this.#tableSchema !== undefined : this.#table !== undefined;
    const checkpoint = nextSourceOffsets(this.#sourceOffsets, pending);
    if ((upsertRows.length === 0 && tombstoneRows.length === 0) ||
      (upsertRows.length === 0 && !hasTable)) {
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
        this.#table = await this.#table!.mergeInto(mergeRows, {
          keys: mergeColumns,
          signal,
          snapshotSummary: snapshotOffsetSummary(checkpoint),
          whenMatched: (_target, source) =>
            (source as Record<string, unknown>)[tombstoneMarker] === true
              ? { action: 'delete' }
              : { action: 'update', values: source },
          whenNotMatched: (source) =>
            (source as Record<string, unknown>)[tombstoneMarker] === true
              ? undefined
              : source,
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

  #upsertIdentity(record: KafkaConsumerRecord): string {
    if (record.key === null) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'UPSERT records require a Kafka key');
    }
    return `${record.topic}\u0000${record.partition}\u0000${Buffer.from(record.key).toString('base64')}`;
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
        this.#table = await this.#table.append([], {
          signal,
          commitEmpty: true,
          snapshotSummary: snapshotOffsetSummary(checkpoint),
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
    }
    this.#sourceOffsets = new Map(checkpoint);
  }

  #recordSkippedRecords(
    skipped: readonly { record: KafkaConsumerRecord; error: string }[],
  ): void {
    for (const { record, error } of skipped) {
      this.#recordsSkipped += 1n;
      this.#lastSkippedRecord = {
        topic: record.topic,
        partition: record.partition,
        offset: record.offset,
        error,
      };
    }
  }

  async #decode(
    input: Uint8Array,
    role: 'key' | 'value',
    latestSchemas: Map<string, LatestSchemaResponse>,
    signal?: AbortSignal,
  ): Promise<DecodedValue | undefined> {
    const subject = this.#config.schemaSubjects?.[role] ??
      `${this.#config.kafka.topic}-${role}`;
    const wireFormat = this.#config.wireFormat?.[role] ?? 'AUTO';
    const framed = wireFormat === 'CONFLUENT' ||
      (wireFormat === 'AUTO' && hasConfluentSchemaId(input));
    if (wireFormat === 'AUTO' && framed) {
      await this.#schemaVersion(confluentSchemaId(input), subject, signal);
    }
    const latest = framed ? undefined : await this.#latestSchemaForSubject(subject, latestSchemas, signal);
    const schemaId = framed ? confluentSchemaId(input) : latest!.id;
    const cached = framed
      ? await this.#loadSchema(schemaId, signal)
      : await this.#loadSchemaResponse(schemaId, latest!, signal);
    const version = latest?.version ?? await this.#schemaVersion(schemaId, subject, signal);
    if (role === 'value' && cached.schemaType === 'AVRO' && cached.schema?.['type'] !== 'record') {
      throw new TableflowError('SCHEMA_UNSUPPORTED', 'Kafka value schema must be an Avro record');
    }
    const cachedSchema = cached.schema;
    if (role === 'key' && cachedSchema && !schemaIsRecord(cached.schemaType, cachedSchema)) {
      return undefined;
    }
    if (role === 'key' && !cachedSchema && cached.schemaType === 'AVRO') return undefined;
    if (role === 'key' && cached.schemaType === 'PROTOBUF' && cached.protobuf &&
      !protobufMessageIsRecord(input, cached.protobuf, framed)) {
      return undefined;
    }
    const evolutionSchema = cached.schemaType === 'JSON' && cachedSchema &&
      (role === 'value' || schemaIsRecord('JSON', cachedSchema))
      ? jsonSchemaForEvolution(cachedSchema)
      : cachedSchema;
    let schema: Record<string, unknown>;
    let value: unknown;
    let fields: FieldDefinition[] | undefined;
    let protobufMessageName: string | undefined;
    if (cached.schemaType === 'PROTOBUF') {
      if (!cached.protobuf) {
        throw new TableflowError('SCHEMA_UNSUPPORTED', 'Protobuf schema was not compiled');
      }
      const decoded = decodeConfluentProtobuf(input, cached.protobuf, framed);
      schema = decoded.schema;
      fields = decoded.fields;
      protobufMessageName = decoded.messageType.fullName;
      value = decoded.value;
    } else {
      if (!cachedSchema) {
        throw new TableflowError('SCHEMA_UNSUPPORTED', 'Schema Registry schema was not parsed');
      }
      const decoded = cached.schemaType === 'AVRO'
        ? decodeConfluentAvro(input, { schema: cached.text, schemaType: 'AVRO' }, framed)
        : decodeConfluentJson(input, cached.text, framed, {
            ...(cached.schema && { schema: cached.schema }),
            ...(cached.validateJson && { validate: cached.validateJson }),
          });
      schema = cachedSchema;
      value = decoded.value;
    }
    this.#schemaEvolution.observe(role, subject, version, evolutionSchema ?? schema, protobufMessageName);
    return {
      role,
      subject,
      version,
      schema,
      text: cached.text,
      schemaType: cached.schemaType,
      ...(protobufMessageName && { protobufMessageName }),
      ...(fields && { fields }),
      value: role === 'value' ? recordValue(value, 'Kafka value') : value,
    };
  }

  async #tryDecode(
    input: Uint8Array,
    role: 'key' | 'value',
    latestSchemas: Map<string, LatestSchemaResponse>,
    signal?: AbortSignal,
  ): Promise<DecodedValue | undefined> {
    const wireFormat = this.#config.wireFormat?.[role] ?? 'AUTO';
    if (wireFormat === 'RAW' || wireFormat === 'CONFLUENT') {
      return this.#decode(input, role, latestSchemas, signal);
    }
    if (!hasConfluentSchemaId(input)) return undefined;
    return this.#decode(input, role, latestSchemas, signal);
  }

  async #latestSchemaForSubject(
    subject: string,
    cache: Map<string, LatestSchemaResponse>,
    signal?: AbortSignal,
  ): Promise<LatestSchemaResponse> {
    const cached = cache.get(subject);
    if (cached) return cached;
    const latest = await this.#registry.getLatestSchemaBySubject(subject, signal);
    cache.set(subject, latest);
    return latest;
  }

  #resolvedSchemaForDecoded(source: DecodedValue): ResolvedSourceSchema {
    const sourceSchema: SourceSchema = {
      format: source.schemaType,
      schema: source.schema,
      ...(source.fields && { fields: source.fields }),
    };
    return {
      source: sourceSchema,
      evolutionSchema: source.schemaType === 'JSON' &&
        (source.role === 'value' || schemaIsRecord('JSON', source.schema))
        ? jsonSchemaForEvolution(source.schema)
        : source.schema,
    };
  }

  #resolvedSchemaFromCache(
    role: 'key' | 'value',
    cached: CachedSchema,
    protobufMessageName: string | undefined,
  ): ResolvedSourceSchema {
    if (cached.schemaType === 'PROTOBUF') {
      if (!cached.protobuf || !protobufMessageName) {
        throw new TableflowError(
          'SCHEMA_UNSUPPORTED',
          'Historical Protobuf schema needs the message type selected by the Kafka record',
        );
      }
      const message = protobufSchemaForMessage(cached.protobuf, protobufMessageName);
      return {
        source: {
          format: 'PROTOBUF',
          schema: message.schema,
          fields: message.fields,
        },
        evolutionSchema: message.schema,
      };
    }
    if (!cached.schema) {
      throw new TableflowError('SCHEMA_UNSUPPORTED', 'Schema Registry schema was not parsed');
    }
    return {
      source: { format: cached.schemaType, schema: cached.schema },
      evolutionSchema: cached.schemaType === 'JSON' &&
        (role === 'value' || schemaIsRecord('JSON', cached.schema))
        ? jsonSchemaForEvolution(cached.schema)
        : cached.schema,
    };
  }

  async #historicalTargetSchema(
    schema: Schema,
    sources: readonly DecodedValue[],
    latestSchemas: Map<string, LatestSchemaResponse>,
    subjectVersions: Map<string, number[]>,
    schemaHistory: Map<string, Map<number, ResolvedSourceSchema>>,
    signal?: AbortSignal,
  ): Promise<HistoricalSchemaResolution | undefined> {
    let hasOlderSource = false;
    let hasFutureIncompatibility = false;
    let latestKey: SourceSchema | undefined;
    let latestValue: SourceSchema | undefined;
    for (const source of sources) {
      const latest = await this.#latestSchemaForSubject(source.subject, latestSchemas, signal);
      if (source.version > latest.version) {
        throw new TableflowError(
          'SCHEMA_EVOLUTION_REQUIRED',
          `Record schema version ${source.version} is newer than subject '${source.subject}' latest version ${latest.version}`,
        );
      }
      let latestSource = this.#resolvedSchemaForDecoded(source);
      const historyKey = `${source.role}\u0000${source.subject}\u0000${source.protobufMessageName ?? ''}`;
      let history = schemaHistory.get(historyKey);
      if (!history) {
        history = new Map(this.#schemaHistoryCache.get(historyKey));
        schemaHistory.set(historyKey, history);
        this.#schemaHistoryCache.set(historyKey, history);
      }
      history.set(source.version, latestSource);
      if (source.version === latest.version && source.version > 1) {
        const previousVersion = source.version - 1;
        let previous = history.get(previousVersion);
        if (!previous) {
          const response = await this.#registry.getSchemaBySubjectVersion(
            source.subject,
            previousVersion,
            signal,
          );
          const cached = await this.#loadSchemaResponse(response.id, response, signal);
          previous = this.#resolvedSchemaFromCache(source.role, cached, source.protobufMessageName);
          history.set(previousVersion, previous);
        }
        if (previous.source.format !== source.schemaType) {
          throw new TableflowError(
            'SCHEMA_EVOLUTION_REQUIRED',
            `Schema Registry subject '${source.subject}' changed schema format`,
          );
        }
        const evolution = new SchemaEvolutionTracker();
        evolution.observe(
          source.role,
          source.subject,
          previousVersion,
          previous.evolutionSchema,
          source.protobufMessageName,
        );
        evolution.observe(
          source.role,
          source.subject,
          source.version,
          latestSource.evolutionSchema,
          source.protobufMessageName,
        );
      }
      if (source.version < latest.version) {
        hasOlderSource = true;
        const versions = subjectVersions.get(source.subject) ??
          await this.#registry.getVersionsBySubject(source.subject, signal);
        subjectVersions.set(source.subject, versions);
        const historyStart = Math.max(1, source.version - 1);
        const expectedCount = latest.version - historyStart + 1;
        const subjectRange = versions.filter((version) =>
          version >= historyStart && version <= latest.version);
        if (subjectRange.length !== expectedCount || subjectRange.some((version, index) =>
          version !== historyStart + index)) {
          throw new TableflowError(
            'SCHEMA_EVOLUTION_REQUIRED',
            `Cannot verify every schema version for subject '${source.subject}'`,
          );
        }

        const currentSource = latestSource;
        const evolution = new SchemaEvolutionTracker();
        for (const version of subjectRange) {
          let resolved = history.get(version);
          if (!resolved) {
            try {
              const response: SchemaSubjectVersionResponse = version === latest.version
                ? latest
                : await this.#registry.getSchemaBySubjectVersion(source.subject, version, signal);
              const cached = await this.#loadSchemaResponse(response.id, response, signal);
              resolved = this.#resolvedSchemaFromCache(source.role, cached, source.protobufMessageName);
            } catch (cause) {
              if (version <= source.version || signal?.aborted ||
                !(cause instanceof TableflowError) || cause.code !== 'SCHEMA_UNSUPPORTED') {
                throw cause;
              }
              hasFutureIncompatibility = true;
              break;
            }
            if (resolved.source.format !== source.schemaType) {
              if (version <= source.version) {
                throw new TableflowError(
                  'SCHEMA_EVOLUTION_REQUIRED',
                  `Schema Registry subject '${source.subject}' changed schema format`,
                );
              }
              hasFutureIncompatibility = true;
              break;
            }
            history.set(version, resolved);
          }
          try {
            evolution.observe(
              source.role,
              source.subject,
              version,
              resolved.evolutionSchema,
              source.protobufMessageName,
            );
          } catch (cause) {
            if (version <= source.version || !(cause instanceof TableflowError) ||
              (cause.code !== 'SCHEMA_UNSUPPORTED' && cause.code !== 'SCHEMA_EVOLUTION_REQUIRED')) {
              throw cause;
            }
            hasFutureIncompatibility = true;
            break;
          }
          latestSource = resolved;
        }
      }
      if (source.role === 'key') latestKey = latestSource.source;
      else latestValue = latestSource.source;
    }
    if (!hasOlderSource || !latestValue) return undefined;
    if (hasFutureIncompatibility) {
      if (this.#tableSchema && !schemaAllowsHistoricalProjection(this.#tableSchema, schema)) {
        throw new TableflowError(
          'SCHEMA_EVOLUTION_REQUIRED',
          `Kafka record schema cannot be projected into the current table for topic '${this.#config.kafka.topic}'`,
        );
      }
      return { targetSchema: this.#tableSchema ?? schema };
    }
    const latestSchema = icebergSchemaForSources(
      latestKey,
      latestValue,
      metadataNames(this.#config.table.metadataColumnNamingScheme ?? 'PORTABLE'),
      (this.#config.table.writeMode ?? 'APPEND') === 'APPEND',
    );
    if (!schemaAllowsHistoricalProjection(latestSchema, schema) ||
      (this.#tableSchema && !schemaFieldsRetainedInLatest(this.#tableSchema, latestSchema))) {
      return undefined;
    }
    return { targetSchema: latestSchema };
  }

  async #schemaVersion(schemaId: number, subject: string, signal?: AbortSignal): Promise<number> {
    const cacheKey = `${subject}\u0000${schemaId}`;
    const cached = this.#schemaVersionCache.get(cacheKey);
    if (cached !== undefined) return cached;
    let versions: Awaited<ReturnType<SchemaRegistryClient['getVersionsById']>>;
    try {
      versions = await this.#registry.getVersionsById(schemaId, signal);
    } catch (cause) {
      if (cause instanceof TableflowError && cause.code === 'SCHEMA_UNSUPPORTED') {
        throw new TableflowError(
          'KAFKA_RECORD_INVALID',
          `Kafka record references unknown Schema Registry ID ${schemaId}`,
          { cause },
        );
      }
      throw cause;
    }
    const matches = versions.filter((entry) => entry.subject === subject);
    const version = matches.reduce<number | undefined>(
      (latest, entry) => latest === undefined || entry.version > latest
        ? entry.version
        : latest,
      undefined,
    );
    if (version === undefined) {
      throw new TableflowError(
        'KAFKA_RECORD_INVALID',
        `Kafka record references Schema Registry ID ${schemaId}, which is not registered under subject '${subject}'`,
      );
    }
    this.#schemaVersionCache.set(cacheKey, version);
    return version;
  }

  async #loadSchema(schemaId: number, signal?: AbortSignal): Promise<CachedSchema> {
    const cached = this.#schemaCache.get(schemaId);
    if (cached) return cached;
    let response: SchemaLookupResponse;
    try {
      response = await this.#registry.getSchemaById(schemaId, signal);
    } catch (cause) {
      if (cause instanceof TableflowError && cause.code === 'SCHEMA_UNSUPPORTED') {
        throw new TableflowError(
          'KAFKA_RECORD_INVALID',
          `Kafka record references unknown Schema Registry ID ${schemaId}`,
          { cause },
        );
      }
      throw cause;
    }
    return this.#loadSchemaResponse(schemaId, response, signal);
  }

  async #loadSchemaResponse(
    schemaId: number,
    response: SchemaLookupResponse,
    signal?: AbortSignal,
  ): Promise<CachedSchema> {
    const cached = this.#schemaCache.get(schemaId);
    if (cached) return cached;
    const schemaType = response.schemaType ?? 'AVRO';
    if (schemaType === 'PROTOBUF') {
      const sources: { schema: string }[] = [{ schema: response.schema }];
      const schemaIds = new Set([schemaId]);
      const referencesSeen = new Set<string>();
      const loadReferences = async (references: readonly SchemaReference[]): Promise<void> => {
        for (const reference of references) {
          const referenceKey = `${reference.subject}\u0000${reference.version}`;
          if (referencesSeen.has(referenceKey)) continue;
          referencesSeen.add(referenceKey);
          const referenced = await this.#registry.getSchemaBySubjectVersion(
            reference.subject,
            reference.version,
            signal,
          );
          if (referenced.schemaType !== undefined && referenced.schemaType !== 'PROTOBUF') {
            throw new TableflowError(
              'SCHEMA_UNSUPPORTED',
              `Protobuf reference '${reference.name}' is registered as ${referenced.schemaType}`,
            );
          }
          if (!schemaIds.has(referenced.id)) {
            schemaIds.add(referenced.id);
            sources.push({ schema: referenced.schema });
            await loadReferences(referenced.references ?? []);
          }
        }
      };
      await loadReferences(response.references ?? []);
      const result: CachedSchema = {
        text: response.schema,
        schemaType,
        protobuf: compileProtobufSchema(sources),
      };
      this.#schemaCache.set(schemaId, result);
      return result;
    }
    let schemaText = response.schema;
    if (schemaType === 'AVRO' && response.references?.length) {
      const definitions: AvroReferenceDefinition[] = [];
      const referencesSeen = new Set<string>();
      const loadReferences = async (references: readonly SchemaReference[]): Promise<void> => {
        for (const reference of references) {
          const referenceKey = `${reference.subject}\u0000${reference.version}`;
          if (referencesSeen.has(referenceKey)) continue;
          referencesSeen.add(referenceKey);
          const referenced = await this.#registry.getSchemaBySubjectVersion(
            reference.subject,
            reference.version,
            signal,
          );
          if (referenced.schemaType !== undefined && referenced.schemaType !== 'AVRO') {
            throw new TableflowError(
              'SCHEMA_UNSUPPORTED',
              `Avro reference '${reference.name}' is registered as ${referenced.schemaType}`,
            );
          }
          let referenceSchema: unknown;
          try {
            referenceSchema = JSON.parse(referenced.schema) as unknown;
          } catch (cause) {
            throw new TableflowError('SCHEMA_REGISTRY_INVALID', 'Schema Registry returned invalid Avro reference JSON', { cause });
          }
          if (typeof referenceSchema !== 'object' || referenceSchema === null || Array.isArray(referenceSchema)) {
            throw new TableflowError('SCHEMA_UNSUPPORTED', `Avro reference '${reference.name}' must define a named type`);
          }
          definitions.push({ name: reference.name, schema: referenceSchema });
          await loadReferences(referenced.references ?? []);
        }
      };
      await loadReferences(response.references);
      let rootSchema: unknown;
      try {
        rootSchema = JSON.parse(response.schema) as unknown;
      } catch (cause) {
        throw new TableflowError('SCHEMA_REGISTRY_INVALID', 'Schema Registry returned invalid Avro schema JSON', { cause });
      }
      schemaText = JSON.stringify(expandAvroReferences(rootSchema, definitions));
    }

    let parsed: unknown;
    try {
      parsed = schemaType === 'JSON'
        ? parseLosslessJson(schemaText, { preserveNumberLexemes: true })
        : JSON.parse(schemaText) as unknown;
    } catch (cause) {
      throw new TableflowError('SCHEMA_REGISTRY_INVALID', 'Schema Registry returned invalid schema text', { cause });
    }
    if (schemaType === 'AVRO' && (typeof parsed === 'string' || Array.isArray(parsed))) {
      parsed = { type: parsed };
    }
    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
      throw new TableflowError('SCHEMA_UNSUPPORTED', 'Registry schemas must have an object root');
    }
    const parsedRecord = parsed as Record<string, unknown>;
    if (schemaType === 'AVRO' && parsedRecord['type'] === 'record') {
      avroFieldsForRecord(parsedRecord);
    }
    let materializationSchema = parsedRecord;
    let validateJson: JsonSchemaValidator | undefined;
    if (schemaType === 'JSON') {
      const references = await this.#loadJsonSchemaReferences(response.references ?? [], signal);
      validateJson = compileJsonSchemaValidator(parsedRecord, references);
      materializationSchema = resolveJsonSchemaReferences(parsedRecord, references);
    }
    const result: CachedSchema = {
      schema: materializationSchema,
      text: schemaText,
      schemaType,
      ...(validateJson && { validateJson }),
    };
    this.#schemaCache.set(schemaId, result);
    return result;
  }

  async #loadJsonSchemaReferences(
    references: readonly SchemaReference[],
    signal?: AbortSignal,
  ): Promise<JsonSchemaReference[]> {
    const result: JsonSchemaReference[] = [];
    const queued = [...references];
    const seenNames = new Set<string>();
    const loadedSchemas = new Map<string, Awaited<ReturnType<SchemaRegistryClient['getSchemaBySubjectVersion']>>>();
    for (let index = 0; index < queued.length; index += 1) {
      signal?.throwIfAborted();
      const reference = queued[index]!;
      const referenceKey = `${reference.subject}\u0000${reference.version}\u0000${reference.name}`;
      if (seenNames.has(referenceKey)) continue;
      seenNames.add(referenceKey);
      const schemaKey = `${reference.subject}\u0000${reference.version}`;
      let referenced = loadedSchemas.get(schemaKey);
      if (!referenced) {
        referenced = await this.#registry.getSchemaBySubjectVersion(
          reference.subject,
          reference.version,
          signal,
        );
        loadedSchemas.set(schemaKey, referenced);
      }
      if (referenced.schemaType !== 'JSON') {
        throw new TableflowError(
          'SCHEMA_UNSUPPORTED',
          `JSON Schema reference '${reference.name}' must use JSON Schema format`,
        );
      }
      let parsed: unknown;
      try {
        parsed = parseLosslessJson(referenced.schema, { preserveNumberLexemes: true });
      } catch (cause) {
        throw new TableflowError(
          'SCHEMA_REGISTRY_INVALID',
          `Schema Registry returned invalid JSON Schema reference '${reference.name}'`,
          { cause },
        );
      }
      if (typeof parsed !== 'boolean' &&
        (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed))) {
        throw new TableflowError(
          'SCHEMA_REGISTRY_INVALID',
          `Schema Registry JSON Schema reference '${reference.name}' must be an object or boolean`,
        );
      }
      result.push({ name: reference.name, schema: parsed as JsonSchemaReference['schema'] });
      queued.push(...referenced.references ?? []);
    }
    return result;
  }

  async #ensureTable(
    schema: Schema,
    historicalSchema: boolean,
    signal?: AbortSignal,
    deltaSnapshot?: DeltaTableSnapshot,
  ): Promise<DeltaTableSnapshot | undefined> {
    if (this.#delta) {
      if (this.#tableSchema && (sameSchema(this.#tableSchema, schema) ||
        (historicalSchema && schemaAllowsHistoricalProjection(this.#tableSchema, schema)))) {
        return;
      }
      const snapshot = await this.#delta.ensureSchema(schema, signal, deltaSnapshot);
      this.#assertSourceTopic(snapshot.sourceOffsets.values());
      this.#tableSchema = snapshot.schema;
      this.#sourceOffsets = new Map(snapshot.sourceOffsets);
      this.#sourceCheckpointLoaded = true;
      this.#hasSourceCheckpoint = snapshot.hasMaterializerTransaction ||
        snapshot.hasSourceOffsetFormatMarker || snapshot.sourceOffsets.size > 0 ||
        snapshot.sourceOffsetsReset;
      this.#sourceOffsetsReset = snapshot.sourceOffsetsReset;
      return snapshot;
    }
    if (!this.#table) {
      if (!this.#catalogPromise) {
        throw new TableflowError('INVALID_CONFIG', 'Iceberg output needs a REST catalog');
      }
      const catalog = await this.#catalogPromise;
      const namespace = this.#config.table.namespace;
      const identifier = {
        namespace,
        name: this.#config.table.name ?? this.#config.kafka.topic,
      };
      if (!await catalog.namespaceExists(namespace)) {
        try {
          await catalog.createNamespace(namespace, {}, { signal });
        } catch (cause) {
          if (!await catalog.namespaceExists(namespace)) throw cause;
        }
      }
      if (await catalog.tableExists(identifier)) {
        this.#table = await catalog.loadTable(identifier, { signal });
      } else {
        try {
          this.#table = await catalog.createTable(identifier, schema, { signal });
        } catch (cause) {
          if (!await catalog.tableExists(identifier)) throw cause;
          this.#table = await catalog.loadTable(identifier, { signal });
        }
      }
      this.#tableSchema = this.#table.schema as Schema;
    }
    await this.#loadSourceCheckpoint(signal);
    await this.#ensureSourceTopicMarker(signal);
    if (!this.#tableSchema) {
      this.#tableSchema = this.#table.schema as Schema;
    }
    if (sameSchema(this.#tableSchema, schema) ||
      (historicalSchema && schemaAllowsHistoricalProjection(this.#tableSchema, schema))) {
      return;
    }
    if (!sameSchema(this.#tableSchema, schema)) {
      try {
        this.#table = await this.#table.updateSchema(
          (update) => update.unionByNameWith(schema),
          { signal },
        );
        this.#tableSchema = this.#table.schema as Schema;
      } catch (cause) {
        throw new TableflowError(
          'SCHEMA_EVOLUTION_REQUIRED',
          `Iceberg table schema cannot evolve to match Kafka topic '${this.#config.kafka.topic}'`,
          { cause },
        );
      }
    }
  }
}
