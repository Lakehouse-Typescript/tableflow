import { Buffer } from 'node:buffer';
import type { IcebergType, RestTable, Schema } from 'iceberg-typescript';
import type { FieldDefinition } from 'iceberg-typescript';
import { RestCatalog } from 'iceberg-typescript';
import { localFileIO } from 'iceberg-typescript/storage';
import type { KafkaConsumer, KafkaConsumerOffsetCommit, KafkaConsumerRecord } from 'kafka-platform/client';
import { KafkaClient } from 'kafka-platform/client';
import { SchemaRegistryClient } from './schema-registry-client.js';
import type { SchemaLookupResponse, SchemaReference } from './schema-registry-client.js';
import { normalizeAvroRecord } from './avro-schema.js';
import { decodeConfluentJson } from './confluent-json.js';
import { validateConfig } from './config.js';
import type { TableflowMaterializerConfig } from './config.js';
import {
  confluentSchemaId,
  decodeConfluentAvro,
  hasConfluentSchemaId,
} from './confluent-avro.js';
import { TableflowError } from './errors.js';
import { jsonSchemaForEvolution, normalizeJsonRecord } from './json-schema.js';
import { icebergSchemaForSources } from './schema-mapping.js';
import { SchemaEvolutionTracker } from './schema-evolution.js';
import { compileProtobufSchema, decodeConfluentProtobuf } from './protobuf-schema.js';
import type { CompiledProtobufSchema } from './protobuf-schema.js';
import { DeltaTableWriter } from './delta-table.js';

interface CachedSchema {
  text: string;
  schemaType: 'AVRO' | 'JSON' | 'PROTOBUF';
  schema?: Record<string, unknown>;
  protobuf?: CompiledProtobufSchema;
}

interface DecodedValue {
  schema: Record<string, unknown>;
  text: string;
  schemaType: 'AVRO' | 'JSON' | 'PROTOBUF';
  fields?: FieldDefinition[];
  value: unknown;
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
}

const SOURCE_OFFSET_SUMMARY = 'tableflow.kafka.offsets';

function coerceValue(value: unknown, type: IcebergType): unknown {
  if (value === null || value === undefined) return value ?? null;
  if (typeof type === 'string') {
    if (
      (type === 'long' || type === 'time' || type === 'timestamp' ||
        type === 'timestamptz' || type === 'timestamp_ns' ||
        type === 'timestamptz_ns') && typeof value === 'number'
    ) {
      return BigInt(value);
    }
    if (type.startsWith('decimal(') && typeof value !== 'string') {
      return String(value);
    }
    return value;
  }
  switch (type.type) {
    case 'struct': {
      if (typeof value !== 'object' || value === null || Array.isArray(value)) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Avro struct did not decode to an object');
      }
      const input = value as Record<string, unknown>;
      const output: Record<string, unknown> = {};
      for (const field of type.fields) {
        const item = input[field.name];
        if (item === undefined || item === null) {
          if (field.required) {
            throw new TableflowError('KAFKA_RECORD_INVALID', `Required field '${field.name}' is null`);
          }
          output[field.name] = null;
        } else {
          output[field.name] = coerceValue(item, field.type);
        }
      }
      return output;
    }
    case 'list':
      if (!Array.isArray(value)) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Avro list did not decode to an array');
      }
      return value.map((item) => coerceValue(item, type.element));
    case 'map': {
      const entries = value instanceof Map
        ? [...value.entries()]
        : typeof value === 'object' && value !== null && !Array.isArray(value)
          ? Object.entries(value)
          : undefined;
      if (!entries) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Avro map did not decode to a map');
      }
      return new Map(entries.map(([key, item]) => [
        coerceValue(key, type.key),
        coerceValue(item, type.value),
      ]));
    }
  }
}

function rowForTable(row: Record<string, unknown>, schema: Schema): Record<string, unknown> {
  const output: Record<string, unknown> = {};
  for (const field of schema.fields) {
    const value = row[field.name];
    if (value === undefined || value === null) {
      if (field.required) {
        throw new TableflowError('KAFKA_RECORD_INVALID', `Required field '${field.name}' is null`);
      }
      output[field.name] = null;
    } else {
      output[field.name] = coerceValue(value, field.type);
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

function schemaIsRecord(
  schemaType: 'AVRO' | 'JSON' | 'PROTOBUF',
  schema: Record<string, unknown>,
): boolean {
  return schemaType === 'AVRO'
    ? schema['type'] === 'record'
    : schemaType === 'PROTOBUF'
      ? schema['type'] === 'record'
      : schema['type'] === 'object' || schema['properties'] !== undefined;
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
  readonly tombstonesSkipped: bigint;
  readonly tombstonesDeleted: bigint;
  readonly lastCommittedAt: string | undefined;
  readonly lastError: string | undefined;
}

export class TableflowMaterializer {
  readonly #config: TableflowMaterializerConfig;
  readonly #kafka: KafkaClient;
  readonly #consumer: KafkaConsumer;
  readonly #registry: SchemaRegistryClient;
  readonly #schemaCache = new Map<number, CachedSchema>();
  readonly #schemaVersionCache = new Map<string, number>();
  readonly #schemaEvolution = new SchemaEvolutionTracker();
  readonly #catalogPromise: Promise<RestCatalog> | undefined;
  readonly #delta: DeltaTableWriter | undefined;
  #table: RestTable | undefined;
  #tableSchema: Schema | undefined;
  #state: TableflowMaterializerStatus['state'] = 'starting';
  #recordsRead = 0n;
  #recordsWritten = 0n;
  #tombstonesSkipped = 0n;
  #tombstonesDeleted = 0n;
  #sourceOffsets = new Map<string, SourceOffset>();
  #sourceCheckpointLoaded = false;
  #lastCommittedAt: string | undefined;
  #lastError: string | undefined;
  #runStarted = false;
  #closePromise: Promise<void> | undefined;

  constructor(config: TableflowMaterializerConfig) {
    this.#config = validateConfig(config);
    this.#kafka = new KafkaClient(config.kafka);
    this.#consumer = this.#kafka.consumer({
      groupId: config.kafka.groupId,
      autoOffsetReset: config.kafka.autoOffsetReset ?? 'earliest',
      ...config.consumer,
    });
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
    try {
      signal?.throwIfAborted();
      await this.#loadExistingTable(signal);
      this.#consumer.subscribe([this.#config.kafka.topic]);
      this.#state = 'running';
      while (!signal?.aborted) {
        const records = await this.#consumer.poll(signal ? { signal } : {});
        if (records.length === 0) continue;
        this.#recordsRead += BigInt(records.length);
        await this.#materialize(records, signal);
        await this.#consumer.commit(offsetCommits(records, this.#sourceOffsets));
        this.#lastCommittedAt = new Date().toISOString();
      }
      this.#state = 'stopped';
    } catch (cause) {
      if (signal?.aborted) {
        this.#state = 'stopped';
        return;
      }
      this.#state = 'failed';
      this.#lastError = cause instanceof Error ? cause.message : String(cause);
      throw cause;
    } finally {
      await this.close();
    }
  }

  close(): Promise<void> {
    if (this.#closePromise) return this.#closePromise;
    this.#closePromise = Promise.resolve().then(async () => {
      try {
        await this.#consumer.close();
      } finally {
        this.#kafka.disconnect();
      }
    });
    return this.#closePromise;
  }

  async #loadExistingTable(signal?: AbortSignal): Promise<void> {
    if (this.#delta) {
      const snapshot = await this.#delta.load(signal);
      this.#sourceCheckpointLoaded = true;
      if (snapshot) {
        this.#tableSchema = snapshot.schema;
        this.#sourceOffsets = new Map(snapshot.sourceOffsets);
      }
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
    this.#loadSourceCheckpoint();
  }

  #loadSourceCheckpoint(): void {
    if (this.#sourceCheckpointLoaded || !this.#table) return;
    this.#sourceCheckpointLoaded = true;
    const encodedValues = new Set([
      this.#table.properties()[SOURCE_OFFSET_SUMMARY],
      ...(this.#table.metadata.snapshots ?? []).map((snapshot) =>
        snapshot.summary?.[SOURCE_OFFSET_SUMMARY]),
    ].filter((value): value is string => value !== undefined));
    for (const encoded of encodedValues) {
      let checkpoint: unknown;
      try {
        checkpoint = JSON.parse(encoded) as unknown;
      } catch (cause) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Iceberg source offset checkpoint is invalid JSON', { cause });
      }
      if (!Array.isArray(checkpoint)) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Iceberg source offset checkpoint must be an array');
      }
      for (const value of checkpoint) {
        if (typeof value !== 'object' || value === null || Array.isArray(value)) {
          throw new TableflowError('KAFKA_RECORD_INVALID', 'Iceberg source offset checkpoint has an invalid entry');
        }
        const item = value as Record<string, unknown>;
        if (typeof item['topic'] !== 'string' || !Number.isSafeInteger(item['partition']) ||
          (item['partition'] as number) < 0 || typeof item['nextOffset'] !== 'string' ||
          !/^\d+$/u.test(item['nextOffset'])) {
          throw new TableflowError('KAFKA_RECORD_INVALID', 'Iceberg source offset checkpoint has invalid coordinates');
        }
        const sourceOffset: SourceOffset = {
          topic: item['topic'],
          partition: item['partition'] as number,
          nextOffset: BigInt(item['nextOffset']),
        };
        const key = offsetKey(sourceOffset.topic, sourceOffset.partition);
        const previous = this.#sourceOffsets.get(key);
        if (!previous || sourceOffset.nextOffset > previous.nextOffset) {
          this.#sourceOffsets.set(key, sourceOffset);
        }
      }
    }
  }

  async #materialize(
    records: readonly KafkaConsumerRecord[],
    signal?: AbortSignal,
  ): Promise<void> {
    const mode = this.#config.table.writeMode ?? 'APPEND';
    const pending = records.filter((record) => {
      const checkpoint = this.#sourceOffsets.get(offsetKey(record.topic, record.partition));
      return !checkpoint || record.offset >= checkpoint.nextOffset;
    });
    if (pending.length === 0) return;

    const appendEvents: MaterializedEvent[] = [];
    const latestUpsertEvents = new Map<string, MaterializedEvent>();
    const metadataNamesForTable = metadataNames(
      this.#config.table.metadataColumnNamingScheme ?? 'PORTABLE',
    );
    for (const record of pending) {
      signal?.throwIfAborted();
      if (record.value === null) {
        if (mode === 'APPEND') {
          this.#tombstonesSkipped += 1n;
          continue;
        }
        if (record.key === null) {
          throw new TableflowError('KAFKA_RECORD_INVALID', 'UPSERT tombstones require a Kafka key');
        }
        const key = record.key.byteLength > 0
          ? await this.#tryDecode(record.key, 'key')
          : undefined;
        latestUpsertEvents.set(this.#upsertIdentity(record), {
          record,
          ...(key && { key }),
        });
        continue;
      }
      const value = await this.#decode(record.value, 'value');
      const key = record.key !== null && record.key.byteLength > 0
        ? await this.#tryDecode(record.key, 'key')
        : undefined;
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
      );
      await this.#ensureTable(schema, signal);
      if (!this.#tableSchema || !sameSchema(this.#tableSchema, schema)) {
        throw new TableflowError(
          'SCHEMA_EVOLUTION_REQUIRED',
          `Kafka topic '${record.topic}' changed its table schema; apply the Iceberg schema update before continuing`,
        );
      }
      if (mode === 'UPSERT' && record.key === null) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'UPSERT records require a Kafka key');
      }
      const event = { record, value, ...(key && { key }) };
      if (mode === 'APPEND') {
        appendEvents.push(event);
      } else {
        latestUpsertEvents.set(this.#upsertIdentity(record), event);
      }
    }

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

    if (mode === 'APPEND') {
      if (appendEvents.length === 0) return;
      const rows = appendEvents.map(tableRow);
      const checkpoint = nextSourceOffsets(this.#sourceOffsets, pending);
      try {
        if (this.#delta) {
          await this.#delta.append(rows, checkpoint, signal);
          this.#sourceOffsets = new Map(checkpoint);
        } else {
          this.#table = await this.#table!.append(rows, {
            signal,
            snapshotSummary: snapshotOffsetSummary(checkpoint),
          });
          await this.#persistSourceCheckpoint(checkpoint, signal);
        }
      } catch (cause) {
        throw new TableflowError(
          'MATERIALIZATION_FAILED',
          `Iceberg append failed for Kafka topic '${this.#config.kafka.topic}'`,
          { cause },
        );
      }
      this.#recordsWritten += BigInt(rows.length);
      return;
    }

    const upsertRows: Record<string, unknown>[] = [];
    const tombstoneRows: Record<string, unknown>[] = [];
    for (const event of latestUpsertEvents.values()) {
      if (event.value) {
        upsertRows.push(tableRow(event));
      } else {
        tombstoneRows.push({
          cflt_key: Buffer.from(event.record.key!).toString('base64'),
          [metadataNamesForTable[1]]: event.record.partition,
        });
      }
    }

    const hasTable = this.#delta ? this.#tableSchema !== undefined : this.#table !== undefined;
    if (upsertRows.length === 0 && (tombstoneRows.length === 0 || !hasTable)) return;
    if (!this.#table && !this.#delta) {
      throw new TableflowError('MATERIALIZATION_FAILED', 'Iceberg table is unavailable for UPSERT writes');
    }
    const checkpoint = nextSourceOffsets(this.#sourceOffsets, pending);
    const mergeColumns: [string, string] = ['cflt_key', metadataNamesForTable[1]];
    try {
      if (this.#delta) {
        await this.#delta.upsert(upsertRows, tombstoneRows, mergeColumns, checkpoint, signal);
        this.#sourceOffsets = new Map(checkpoint);
      } else {
        if (upsertRows.length > 0) {
          const options = {
            keys: mergeColumns,
            signal,
          };
          this.#table = await this.#table!.mergeInto(upsertRows, tombstoneRows.length > 0
            ? options
            : { ...options, snapshotSummary: snapshotOffsetSummary(checkpoint) });
        }
        if (tombstoneRows.length > 0) {
          this.#table = await this.#table!.deleteEqual(
            mergeColumns,
            tombstoneRows,
            { signal, snapshotSummary: snapshotOffsetSummary(checkpoint) },
          );
        }
        await this.#persistSourceCheckpoint(checkpoint, signal);
      }
    } catch (cause) {
      throw new TableflowError(
        'MATERIALIZATION_FAILED',
        `Iceberg UPSERT failed for Kafka topic '${this.#config.kafka.topic}'`,
        { cause },
      );
    }
    this.#recordsWritten += BigInt(upsertRows.length);
    this.#tombstonesDeleted += BigInt(tombstoneRows.length);
  }

  async #persistSourceCheckpoint(
    checkpoint: ReadonlyMap<string, SourceOffset>,
    signal?: AbortSignal,
  ): Promise<void> {
    const encoded = snapshotOffsetSummary(checkpoint)[SOURCE_OFFSET_SUMMARY]!;
    this.#table = await this.#table!.updateProperties(
      { [SOURCE_OFFSET_SUMMARY]: encoded },
      undefined,
      { signal },
    );
    this.#sourceOffsets = new Map(checkpoint);
  }

  #upsertIdentity(record: KafkaConsumerRecord): string {
    if (record.key === null) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'UPSERT records require a Kafka key');
    }
    return `${record.topic}\u0000${record.partition}\u0000${Buffer.from(record.key).toString('base64')}`;
  }

  async #decode(input: Uint8Array, role: 'key' | 'value'): Promise<DecodedValue> {
    const subject = this.#config.schemaSubjects?.[role] ??
      `${this.#config.kafka.topic}-${role}`;
    const wireFormat = this.#config.wireFormat?.[role] ?? 'AUTO';
    const framed = wireFormat === 'CONFLUENT' ||
      (wireFormat === 'AUTO' && hasConfluentSchemaId(input));
    const latest = framed ? undefined : await this.#registry.getLatestSchemaBySubject(subject);
    const schemaId = framed ? confluentSchemaId(input) : latest!.id;
    const cached = framed
      ? await this.#loadSchema(schemaId)
      : await this.#loadSchemaResponse(schemaId, latest!);
    const version = latest?.version ?? await this.#schemaVersion(schemaId, subject);
    let schema: Record<string, unknown>;
    let value: unknown;
    let fields: FieldDefinition[] | undefined;
    if (cached.schemaType === 'PROTOBUF') {
      if (!cached.protobuf) {
        throw new TableflowError('SCHEMA_UNSUPPORTED', 'Protobuf schema was not compiled');
      }
      const decoded = decodeConfluentProtobuf(input, cached.protobuf, framed);
      schema = decoded.schema;
      fields = decoded.fields;
      value = decoded.value;
    } else {
      const cachedSchema = cached.schema;
      if (!cachedSchema) {
        throw new TableflowError('SCHEMA_UNSUPPORTED', 'Schema Registry schema was not parsed');
      }
      const decoded = cached.schemaType === 'AVRO'
        ? decodeConfluentAvro(input, { schema: cached.text, schemaType: 'AVRO' }, framed)
        : decodeConfluentJson(input, cached.text, framed);
      schema = cachedSchema;
      value = decoded.value;
    }
    const evolutionSchema = cached.schemaType === 'JSON' &&
      (role === 'value' || schemaIsRecord('JSON', schema))
      ? jsonSchemaForEvolution(schema)
      : schema;
    this.#schemaEvolution.observe(role, subject, version, evolutionSchema);
    return {
      schema,
      text: cached.text,
      schemaType: cached.schemaType,
      ...(fields && { fields }),
      value: role === 'value' ? recordValue(value, 'Kafka value') : value,
    };
  }

  async #tryDecode(input: Uint8Array, role: 'key' | 'value'): Promise<DecodedValue | undefined> {
    const wireFormat = this.#config.wireFormat?.[role] ?? 'AUTO';
    if (wireFormat === 'RAW' || wireFormat === 'CONFLUENT') {
      return this.#decode(input, role);
    }
    return hasConfluentSchemaId(input) ? this.#decode(input, role) : undefined;
  }

  async #schemaVersion(schemaId: number, subject: string): Promise<number> {
    const cacheKey = `${subject}\u0000${schemaId}`;
    const cached = this.#schemaVersionCache.get(cacheKey);
    if (cached !== undefined) return cached;
    const matches = (await this.#registry.getVersionsById(schemaId))
      .filter((entry) => entry.subject === subject);
    const version = matches.reduce<number | undefined>(
      (latest, entry) => latest === undefined || entry.version > latest
        ? entry.version
        : latest,
      undefined,
    );
    if (version === undefined) {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        `Schema ID ${schemaId} is not registered under subject '${subject}'`,
      );
    }
    this.#schemaVersionCache.set(cacheKey, version);
    return version;
  }

  async #loadSchema(schemaId: number): Promise<CachedSchema> {
    const cached = this.#schemaCache.get(schemaId);
    if (cached) return cached;
    const response = await this.#registry.getSchemaById(schemaId);
    return this.#loadSchemaResponse(schemaId, response);
  }

  async #loadSchemaResponse(
    schemaId: number,
    response: SchemaLookupResponse,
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
    let parsed: unknown;
    try {
      parsed = JSON.parse(response.schema) as unknown;
    } catch (cause) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Schema Registry returned invalid schema text', { cause });
    }
    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
      throw new TableflowError('SCHEMA_UNSUPPORTED', 'Registry schemas must have an object root');
    }
    const result: CachedSchema = {
      schema: parsed as Record<string, unknown>,
      text: response.schema,
      schemaType,
    };
    this.#schemaCache.set(schemaId, result);
    return result;
  }

  async #ensureTable(schema: Schema, signal?: AbortSignal): Promise<void> {
    if (this.#delta) {
      this.#tableSchema = await this.#delta.ensureSchema(schema, signal);
      const snapshot = await this.#delta.load(signal);
      this.#sourceOffsets = new Map(snapshot?.sourceOffsets ?? []);
      this.#sourceCheckpointLoaded = true;
      return;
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
    this.#loadSourceCheckpoint();
    if (!this.#tableSchema) {
      this.#tableSchema = this.#table.schema as Schema;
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
