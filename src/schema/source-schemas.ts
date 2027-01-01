import type { FieldDefinition } from 'iceberg-typescript';
import { expandAvroReferences, type AvroReferenceDefinition } from './avro-references.js';
import type { Schema } from './schema-types.js';
import type { TableflowMaterializerConfig } from '../config.js';
import {
  SchemaRegistryClient,
  SchemaRegistrySchemaNotFoundError,
} from '../confluent/schema-registry-client.js';
import type {
  LatestSchemaResponse,
  SchemaLookupResponse,
  SchemaReference,
  SchemaSubjectVersionResponse,
} from '../confluent/schema-registry-client.js';
import { avroFieldsForRecord, debeziumImageSchema, normalizeAvroRecord } from './avro-schema.js';
import { decodeConfluentJson, decodeJsonPayload, parseLosslessJson } from '../confluent/confluent-json.js';
import type { JsonSchemaReference, JsonSchemaValidator } from './json-schema.js';
import {
  avroRootForMapping,
  confluentSchemaId,
  decodeConfluentAvro,
  hasConfluentSchemaId,
} from '../confluent/confluent-avro.js';
import { TableflowError } from '../errors.js';
import { inferJsonSchema } from './json-inference.js';
import { LosslessJsonNumber } from '../json-number.js';
import { BoundedMap } from '../bounded-map.js';
import { getRecordValue } from '../record.js';
import {
  compileJsonSchemaValidator,
  jsonSchemaForEvolution,
  normalizeJsonRecord,
  normalizeJsonValue,
  resolveJsonSchemaReferences,
} from './json-schema.js';
import { icebergSchemaForSources } from './schema-mapping.js';
import type { SourceSchema } from './schema-mapping.js';
import { SchemaEvolutionTracker } from './schema-evolution.js';
import {
  compileProtobufSchema,
  decodeConfluentProtobuf,
  defaultProtobufRecord,
  protobufMessageIsRecord,
  protobufSchemaForMessage,
} from './protobuf-schema.js';
import type { CompiledProtobufSchema } from './protobuf-schema.js';
import {
  metadataNames,
  sameSchema,
  schemaAllowsHistoricalProjection,
  schemaFieldsRetainedInLatest,
} from './table-schema.js';

interface CachedSchema {
  text: string;
  schemaType: 'AVRO' | 'JSON' | 'PROTOBUF';
  schema?: Record<string, unknown>;
  evolutionSchema?: Record<string, unknown>;
  protobuf?: CompiledProtobufSchema;
  validateJson?: JsonSchemaValidator;
  afterSchema?: Record<string, unknown>;
  beforeSchema?: Record<string, unknown>;
}

export interface DecodedSchema {
  role: 'key' | 'value';
  subject: string;
  schemaId: number;
  version: number;
  schema: Record<string, unknown>;
  evolutionSchema: Record<string, unknown>;
  text: string;
  schemaType: 'AVRO' | 'JSON' | 'PROTOBUF';
  protobufMessageName?: string;
  fields?: FieldDefinition[];
}

export interface DecodedValue extends DecodedSchema {
  value: unknown;
  deleteBefore?: Record<string, unknown>;
}

function schemaOnly({ value: _value, deleteBefore: _before, ...schema }: DecodedValue): DecodedSchema {
  return schema;
}

interface InlineSchema extends CachedSchema {
  descriptor?: DecodedSchema;
}

interface ResolvedSourceSchema {
  source: SourceSchema;
  evolutionSchema: Record<string, unknown>;
}

interface BatchSchemaHistory {
  versions: Map<number, ResolvedSourceSchema>;
  verified?: {
    latest: LatestSchemaResponse;
    start: number;
    first: ResolvedSourceSchema;
    target: ResolvedSourceSchema;
  };
}

/** A consistent view of registry versions and their projections for one write attempt. */
export class SchemaBatch {
  readonly latest = new Map<string, LatestSchemaResponse>();
  readonly versionCounts = new Map<string, Map<number, number>>();
  readonly history = new Map<string, BatchSchemaHistory>();
  projection?: {
    key: Record<string, unknown> | undefined;
    value: Record<string, unknown>;
    table: Schema | undefined;
    target: Schema;
  };
}

interface HistoricalSchemaResolution {
  targetSchema: Schema;
}

function recordValue(value: unknown, label: string): Record<string, unknown> {
  if (
    typeof value !== 'object' ||
    value === null ||
    Array.isArray(value) ||
    value instanceof LosslessJsonNumber
  ) {
    throw new TableflowError('KAFKA_RECORD_INVALID', `${label} must decode to a record`);
  }
  return value as Record<string, unknown>;
}

function debeziumImage(input: unknown): {
  value: Record<string, unknown> | null;
  deleteBefore?: Record<string, unknown>;
} {
  const outer = recordValue(input, 'Debezium envelope');
  const change = Object.hasOwn(outer, 'payload') ? recordValue(outer['payload'], 'Debezium payload') : outer;
  const op = change['op'];
  const after = change['after'];
  if (op === 'd') {
    if (after != null)
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Debezium delete expects a null after image');
    const before = change['before'];
    return before == null
      ? { value: null }
      : { value: null, deleteBefore: recordValue(before, 'Debezium before image') };
  }
  if (op !== 'r' && op !== 'c' && op !== 'u') {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Expected Debezium operation r, c, u or d');
  }
  return { value: recordValue(after, 'Debezium after image') };
}

function rethrowSchemaIdFailure(cause: unknown, schemaId: number): never {
  if (cause instanceof SchemaRegistrySchemaNotFoundError) {
    throw new TableflowError(
      'KAFKA_RECORD_INVALID',
      `Kafka record references unregistered Schema Registry ID ${schemaId}`,
      { cause },
    );
  }
  throw cause;
}

export function schemaIsRecord(
  schemaType: 'AVRO' | 'JSON' | 'PROTOBUF',
  schema: Record<string, unknown>,
): boolean {
  return schemaType === 'AVRO'
    ? schema['type'] === 'record'
    : schemaType === 'PROTOBUF'
      ? schema['type'] === 'record'
      : typeof schema['properties'] === 'object' &&
        schema['properties'] !== null &&
        !Array.isArray(schema['properties']) &&
        (schema['type'] === undefined ||
          schema['type'] === 'object' ||
          (Array.isArray(schema['type']) &&
            schema['type'].filter((branch) => branch !== 'null').length === 1 &&
            schema['type'].includes('object')));
}

export function normalizeSourceRecord(decoded: DecodedValue): Record<string, unknown> {
  if (decoded.schemaType === 'AVRO') return normalizeAvroRecord(decoded.value, decoded.schema);
  // Project missing fields to null after comparing and combining the two
  // records. Either side can supply a column omitted by the other.
  if (decoded.schemaType === 'JSON') return normalizeJsonRecord(decoded.value, decoded.schema, true);
  return recordValue(decoded.value, 'Protobuf value');
}

// A delete can contain only the old key. Keep omitted fields distinct from explicit nulls.
export function normalizeDeleteKeys(
  decoded: DecodedValue,
  before: Record<string, unknown>,
  keys: Record<string, unknown>,
  key: DecodedValue,
): Record<string, unknown> {
  const names = Object.keys(keys).filter((name) => Object.hasOwn(before, name));
  if (names.length === 0) return {};
  if (decoded.schemaType === 'AVRO') {
    return normalizeAvroRecord(before, decoded.schema, names);
  }
  const properties = decoded.schema['properties'] as Record<string, unknown> | undefined;
  // A key column can be absent from the projected row schema.
  const keyProperties =
    key.schemaType === 'JSON' ? (key.schema['properties'] as Record<string, unknown>) : undefined;
  return Object.fromEntries(
    names.map((name) => {
      const type =
        (properties && getRecordValue(properties, name)) ??
        (keyProperties && getRecordValue(keyProperties, name));
      return [
        name,
        type === undefined ? before[name] : normalizeJsonValue(before[name], type, true, keys[name]),
      ];
    }),
  );
}

function evolutionSchemaFor(
  cached: CachedSchema,
  role: 'key' | 'value',
): Record<string, unknown> | undefined {
  if (
    cached.schemaType === 'JSON' &&
    cached.schema &&
    (role === 'value' || schemaIsRecord('JSON', cached.schema))
  ) {
    return (cached.evolutionSchema ??= jsonSchemaForEvolution(cached.schema));
  }
  return cached.schema;
}

export class SourceSchemas {
  readonly #inline = new Map<'key' | 'value', InlineSchema>();
  #appendKey: DecodedSchema | undefined;
  readonly #schemaCache = new BoundedMap<number, CachedSchema>(256);
  readonly #schemaVersionCache = new BoundedMap<string, number>(1024);
  readonly #schemaHistoryCache = new BoundedMap<string, BoundedMap<number, ResolvedSourceSchema>>(64);
  readonly #compatibilityChecks = new BoundedMap<string, number>(256);
  readonly #schemaEvolution = new SchemaEvolutionTracker();

  constructor(
    readonly config: TableflowMaterializerConfig,
    readonly registry: SchemaRegistryClient | undefined,
  ) {
    for (const role of ['key', 'value'] as const) {
      const source = config.sourceSchemas?.[role];
      if (!source) continue;
      const input = source.type === 'JSON' ? source.schema : inferJsonSchema(source.samples);
      let text: string;
      let parsed: unknown;
      try {
        text = JSON.stringify(input);
        parsed = parseLosslessJson(text, { preserveNumberLexemes: true });
      } catch (cause) {
        throw new TableflowError('INVALID_CONFIG', `sourceSchemas.${role} must contain a JSON Schema`, {
          cause,
        });
      }
      if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
        throw new TableflowError(
          'SCHEMA_UNSUPPORTED',
          `sourceSchemas.${role} must describe a JSON object with properties`,
        );
      }
      const schemaRecord = parsed as Record<string, unknown>;
      const validateJson = compileJsonSchemaValidator(schemaRecord);
      const schema = resolveJsonSchemaReferences(schemaRecord);
      if (!schemaIsRecord('JSON', schema)) {
        throw new TableflowError(
          'SCHEMA_UNSUPPORTED',
          `sourceSchemas.${role} must describe a JSON object with properties`,
        );
      }
      const inline: InlineSchema = { text, schemaType: 'JSON', schema, validateJson };
      this.#inline.set(role, inline);
      if (role === 'key' && config.table?.writeMode !== 'UPSERT') {
        this.#appendKey = this.#inlineSchema(role, inline);
      }
    }
  }

  get #registry(): SchemaRegistryClient {
    if (!this.registry) throw new TableflowError('INVALID_CONFIG', 'Configure a Schema Registry URL');
    return this.registry;
  }

  decodeAvailable(
    input: Uint8Array,
    role: 'key' | 'value',
    latestSchemas: Map<string, LatestSchemaResponse>,
    signal?: AbortSignal,
  ): DecodedValue | undefined | Promise<DecodedValue | undefined> {
    const subject = this.config.schemaSubjects?.[role] ?? `${this.config.kafka.topic}-${role}`;
    const inline = this.#inline.get(role);
    if (inline) return this.#decodeInline(input, role, inline);

    const wireFormat = this.config.wireFormat?.[role] ?? 'AUTO';
    const framed = wireFormat === 'CONFLUENT' || (wireFormat === 'AUTO' && hasConfluentSchemaId(input));
    const latest = framed ? undefined : latestSchemas.get(subject);
    const schemaId = framed ? confluentSchemaId(input) : latest?.id;
    if (schemaId !== undefined) {
      const cached = this.#schemaCache.get(schemaId);
      const version = latest?.version ?? this.#schemaVersionCache.get(`${subject}\u0000${schemaId}`);
      if (cached && version !== undefined) {
        return this.#decodeSchema(input, role, subject, schemaId, version, cached, framed);
      }
    }
    return this.decode(input, role, latestSchemas, signal);
  }

  tryDecodeAvailable(
    input: Uint8Array,
    role: 'key' | 'value',
    latestSchemas: Map<string, LatestSchemaResponse>,
    signal?: AbortSignal,
  ): DecodedValue | undefined | Promise<DecodedValue | undefined> {
    const wireFormat = this.config.wireFormat?.[role] ?? 'AUTO';
    if (this.#inline.has(role) || wireFormat === 'RAW' || wireFormat === 'CONFLUENT') {
      return this.decodeAvailable(input, role, latestSchemas, signal);
    }
    if (!this.registry || !hasConfluentSchemaId(input)) return undefined;
    return this.decodeAvailable(input, role, latestSchemas, signal);
  }

  #inlineSchema(role: 'key' | 'value', inline: InlineSchema): DecodedSchema {
    if (inline.descriptor) return inline.descriptor;
    const subject = this.config.schemaSubjects?.[role] ?? `${this.config.kafka.topic}-${role}`;
    inline.descriptor = {
      role,
      subject: `inline:${subject}`,
      schemaId: role === 'key' ? -1 : -2,
      version: 1,
      schema: inline.schema!,
      evolutionSchema: evolutionSchemaFor(inline, role)!,
      text: inline.text,
      schemaType: 'JSON',
    };
    return inline.descriptor;
  }

  #decodeInline(input: Uint8Array, role: 'key' | 'value', inline: InlineSchema): DecodedValue {
    const cdc = role === 'value' && this.config.table?.valueEnvelope === 'DEBEZIUM';
    const payload = decodeJsonPayload(input);
    const { value, deleteBefore } = cdc ? debeziumImage(payload) : { value: payload };
    if (!cdc || value !== null) inline.validateJson!(value);
    const descriptor = this.#inlineSchema(role, inline);
    this.#schemaEvolution.observe(role, descriptor.subject, 1, descriptor.evolutionSchema);
    return {
      ...descriptor,
      ...(deleteBefore && { deleteBefore }),
      value: cdc && value === null ? null : recordValue(value, `Kafka ${role}`),
    };
  }

  async decode(
    input: Uint8Array,
    role: 'key' | 'value',
    latestSchemas: Map<string, LatestSchemaResponse>,
    signal?: AbortSignal,
  ): Promise<DecodedValue | undefined> {
    const subject = this.config.schemaSubjects?.[role] ?? `${this.config.kafka.topic}-${role}`;
    const inline = this.#inline.get(role);
    if (inline) return this.#decodeInline(input, role, inline);
    const wireFormat = this.config.wireFormat?.[role] ?? 'AUTO';
    const framed = wireFormat === 'CONFLUENT' || (wireFormat === 'AUTO' && hasConfluentSchemaId(input));
    if (wireFormat === 'AUTO' && framed) {
      await this.#schemaVersion(confluentSchemaId(input), subject, signal);
    }
    const latest = framed ? undefined : await this.#latestSchemaForSubject(subject, latestSchemas, signal);
    const schemaId = framed ? confluentSchemaId(input) : latest!.id;
    const cached = framed
      ? await this.#loadSchema(schemaId, signal)
      : await this.#loadSchemaResponse(schemaId, latest!, signal);
    const version = latest?.version ?? (await this.#schemaVersion(schemaId, subject, signal));
    return this.#decodeSchema(input, role, subject, schemaId, version, cached, framed);
  }

  #afterSchema(role: 'key' | 'value', cached: CachedSchema) {
    if (role !== 'value' || this.config.table?.valueEnvelope !== 'DEBEZIUM') return;
    if (cached.schemaType !== 'AVRO' || !cached.schema)
      throw new TableflowError('SCHEMA_UNSUPPORTED', 'Registered Debezium values require Avro envelopes');
    return (cached.afterSchema ??= debeziumImageSchema(cached.schema, 'after'));
  }

  #decodeSchema(
    input: Uint8Array,
    role: 'key' | 'value',
    subject: string,
    schemaId: number,
    version: number,
    cached: CachedSchema,
    framed: boolean,
  ): DecodedValue | undefined {
    if (role === 'value' && cached.schemaType === 'AVRO' && cached.schema?.['type'] !== 'record') {
      throw new TableflowError('SCHEMA_UNSUPPORTED', 'Kafka value schema must be an Avro record');
    }
    const cachedSchema = cached.schema;
    if (role === 'key' && cachedSchema && !schemaIsRecord(cached.schemaType, cachedSchema)) {
      return undefined;
    }
    if (role === 'key' && !cachedSchema && cached.schemaType === 'AVRO') return undefined;
    if (
      role === 'key' &&
      cached.schemaType === 'PROTOBUF' &&
      cached.protobuf &&
      !protobufMessageIsRecord(input, cached.protobuf, framed)
    ) {
      return undefined;
    }
    const afterSchema = this.#afterSchema(role, cached);
    const evolutionSchema = afterSchema ?? evolutionSchemaFor(cached, role);
    let schema: Record<string, unknown>;
    let value: unknown;
    let deleteBefore: Record<string, unknown> | undefined;
    let fields: FieldDefinition[] | undefined;
    let protobufMessageName: string | undefined;
    if (cached.schemaType === 'PROTOBUF') {
      if (!cached.protobuf) {
        throw new TableflowError('SCHEMA_UNSUPPORTED', 'Protobuf schema was not compiled');
      }
      const decoded = decodeConfluentProtobuf(input, cached.protobuf, framed, true);
      schema = decoded.schema;
      fields = decoded.fields;
      protobufMessageName = decoded.messageType.fullName;
      value = decoded.value;
    } else {
      if (!cachedSchema) {
        throw new TableflowError('SCHEMA_UNSUPPORTED', 'Schema Registry schema was not parsed');
      }
      const decoded =
        cached.schemaType === 'AVRO'
          ? decodeConfluentAvro(input, { schema: cached.text, schemaType: 'AVRO' }, framed)
          : decodeConfluentJson(input, cached.text, framed, {
              ...(cached.schema && { schema: cached.schema }),
              ...(cached.validateJson && { validate: cached.validateJson }),
            });
      if (afterSchema) {
        ({ value, deleteBefore } = debeziumImage(decoded.value));
        // A connector may encode the previous key with a different logical type or precision.
        schema = deleteBefore
          ? (cached.beforeSchema ??= debeziumImageSchema(cachedSchema, 'before'))
          : afterSchema;
      } else {
        schema = cachedSchema;
        value = decoded.value;
      }
    }
    this.#schemaEvolution.observe(role, subject, version, evolutionSchema ?? schema, protobufMessageName);
    const result: DecodedValue = {
      role,
      subject,
      schemaId,
      version,
      schema,
      evolutionSchema: evolutionSchema ?? schema,
      text: cached.text,
      schemaType: cached.schemaType,
      ...(protobufMessageName && { protobufMessageName }),
      ...(fields && { fields }),
      ...(deleteBefore && { deleteBefore }),
      value: role === 'value' && !(afterSchema && value === null) ? recordValue(value, 'Kafka value') : value,
    };
    if (
      role === 'key' &&
      this.config.table?.writeMode !== 'UPSERT' &&
      (this.#appendKey?.schema !== schema || this.#appendKey.version !== version)
    ) {
      // The schema can outlive the poll, but key payloads belong to one row.
      this.#appendKey = schemaOnly(result);
    }
    return result;
  }

  async tryDecode(
    input: Uint8Array,
    role: 'key' | 'value',
    latestSchemas: Map<string, LatestSchemaResponse>,
    signal?: AbortSignal,
  ): Promise<DecodedValue | undefined> {
    const wireFormat = this.config.wireFormat?.[role] ?? 'AUTO';
    if (this.#inline.has(role) || wireFormat === 'RAW' || wireFormat === 'CONFLUENT') {
      return this.decode(input, role, latestSchemas, signal);
    }
    if (!this.registry) return undefined;
    if (!hasConfluentSchemaId(input)) return undefined;
    return this.decode(input, role, latestSchemas, signal);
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

  get appendKey(): DecodedSchema | undefined {
    return this.#appendKey;
  }

  // A worker can restart on a null key. Only recover a registered key projection
  // that accounts for optional columns already present in the table.
  async recoverAppendKey(
    table: Schema,
    proposed: Schema,
    latestSchemas: Map<string, LatestSchemaResponse>,
    signal?: AbortSignal,
  ): Promise<DecodedSchema | undefined> {
    if (!this.registry) return undefined;
    const columns = new Map(proposed.fields.map((field) => [field.name, field]));
    const missing = table.fields.filter(
      (field) => !field.required && columns.get(field.name)?.required !== false,
    );
    if (missing.length === 0) return undefined;
    const subject = this.config.schemaSubjects?.key ?? `${this.config.kafka.topic}-key`;
    let latest: LatestSchemaResponse;
    try {
      latest = await this.#latestSchemaForSubject(subject, latestSchemas, signal);
    } catch (cause) {
      if (cause instanceof TableflowError && cause.code === 'SCHEMA_REGISTRY_NOT_FOUND') return undefined;
      throw cause;
    }
    const cached = await this.#loadSchemaResponse(latest.id, latest, signal);
    const message = cached.protobuf && defaultProtobufRecord(cached.protobuf);
    const schema = message?.schema ?? cached.schema;
    if (!schema || !schemaIsRecord(cached.schemaType, schema)) return undefined;
    const projection = icebergSchemaForSources(
      undefined,
      {
        format: cached.schemaType,
        schema,
        ...(message && { fields: message.fields }),
      },
      metadataNames(this.config.table.metadataColumnNamingScheme ?? 'PORTABLE'),
    );
    const names = new Set(projection.fields.map((field) => field.name));
    // An older value can also be missing later additions. The combined schema
    // goes through the full history and table checks before any row is written.
    if (!missing.some((field) => names.has(field.name)) || !schemaFieldsRetainedInLatest(projection, table))
      return undefined;
    return (this.#appendKey = {
      role: 'key',
      subject,
      schemaId: latest.id,
      version: latest.version,
      schema,
      evolutionSchema: evolutionSchemaFor(cached, 'key') ?? schema,
      text: cached.text,
      schemaType: cached.schemaType,
      ...(message && { protobufMessageName: message.messageType.fullName, fields: message.fields }),
    });
  }

  #resolvedSchemaForDecoded(source: DecodedSchema): ResolvedSourceSchema {
    const sourceSchema: SourceSchema = {
      format: source.schemaType,
      schema: source.schema,
      ...(source.fields && { fields: source.fields }),
    };
    return {
      source: sourceSchema,
      evolutionSchema: source.evolutionSchema,
    };
  }

  #resolvedSchemaFromCache(
    role: 'key' | 'value',
    cached: CachedSchema,
    protobufMessageName: string | undefined,
  ): ResolvedSourceSchema {
    const after = this.#afterSchema(role, cached);
    if (after) return { source: { format: 'AVRO', schema: after }, evolutionSchema: after };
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
      evolutionSchema: evolutionSchemaFor(cached, role) ?? cached.schema,
    };
  }

  async historicalTargetSchema(
    schema: Schema,
    sources: readonly DecodedSchema[],
    batch: SchemaBatch,
    tableSchema: Schema | undefined,
    signal?: AbortSignal,
  ): Promise<HistoricalSchemaResolution | undefined> {
    let hasOlderSource = false;
    let hasFutureIncompatibility = false;
    let latestKey: SourceSchema | undefined;
    let latestValue: SourceSchema | undefined;
    for (const source of sources) {
      if (this.#inline.has(source.role)) {
        const resolved = this.#resolvedSchemaForDecoded(source).source;
        if (source.role === 'key') latestKey = resolved;
        else latestValue = resolved;
        continue;
      }
      let latest = await this.#latestSchemaForSubject(source.subject, batch.latest, signal);
      if (source.version > latest.version) {
        latest = await this.#registry.getLatestSchemaBySubject(source.subject, signal, { refresh: true });
        batch.latest.set(source.subject, latest);
        batch.versionCounts.delete(source.subject);
      }
      if (source.version > latest.version) {
        throw new TableflowError(
          'SCHEMA_EVOLUTION_REQUIRED',
          `Record schema version ${source.version} is newer than subject '${source.subject}' latest version ${latest.version}`,
        );
      }
      let latestSource = this.#resolvedSchemaForDecoded(source);
      const historyKey = `${source.role}\u0000${source.subject}\u0000${source.protobufMessageName ?? ''}`;
      let entry = batch.history.get(historyKey);
      if (!entry) {
        const cachedHistory =
          this.#schemaHistoryCache.get(historyKey) ?? new BoundedMap<number, ResolvedSourceSchema>(256);
        entry = { versions: cachedHistory };
        batch.history.set(historyKey, entry);
        this.#schemaHistoryCache.set(historyKey, cachedHistory);
      }
      const history = entry.versions;
      const known = history.get(source.version);
      const historyStart = Math.max(1, source.version - 1);
      const verified = entry.verified?.latest === latest ? entry.verified : undefined;
      // A proof belongs to this batch, subject, role and Protobuf message. Only
      // reuse it for the exact parsed schema that passed every transition.
      if (
        verified &&
        historyStart >= verified.start &&
        known?.source.schema === source.schema &&
        known.evolutionSchema === source.evolutionSchema
      ) {
        hasOlderSource ||= source.version < latest.version;
        if (source.role === 'key') latestKey = verified.target.source;
        else latestValue = verified.target.source;
        continue;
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
        await this.#assertRegistryCompatibility(source.subject, source.version, latest, signal);
      }
      if (source.version < latest.version) {
        hasOlderSource = true;
        let versions = batch.versionCounts.get(source.subject);
        if (!versions) {
          versions = new Map();
          for (const version of await this.#registry.getVersionsBySubject(source.subject, signal)) {
            versions.set(version, (versions.get(version) ?? 0) + 1);
          }
          batch.versionCounts.set(source.subject, versions);
        }
        // Descending replay extends the range by checking the new prefix and
        // the transition into the first schema of the previously verified suffix.
        const suffix =
          verified &&
          historyStart < verified.start &&
          history.get(verified.start)?.evolutionSchema === verified.first.evolutionSchema
            ? verified
            : undefined;
        const end = suffix?.start ?? latest.version;
        for (let version = historyStart; version <= end; version++) {
          if (versions.get(version) !== 1) {
            throw new TableflowError(
              'SCHEMA_EVOLUTION_REQUIRED',
              `Cannot verify every schema version for subject '${source.subject}'`,
            );
          }
        }

        const evolution = new SchemaEvolutionTracker();
        let first: ResolvedSourceSchema | undefined;
        for (let version = historyStart; version <= end; version++) {
          let resolved = history.get(version);
          let response: SchemaSubjectVersionResponse | undefined;
          if (!resolved) {
            try {
              response =
                version === latest.version
                  ? latest
                  : await this.#registry.getSchemaBySubjectVersion(source.subject, version, signal);
              const cached = await this.#loadSchemaResponse(response.id, response, signal);
              resolved = this.#resolvedSchemaFromCache(source.role, cached, source.protobufMessageName);
            } catch (cause) {
              if (
                version <= source.version ||
                signal?.aborted ||
                !(cause instanceof TableflowError) ||
                cause.code !== 'SCHEMA_UNSUPPORTED'
              ) {
                throw cause;
              }
              hasFutureIncompatibility = true;
              break;
            }
            history.set(version, resolved);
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
          first ??= resolved;
          try {
            evolution.observe(
              source.role,
              source.subject,
              version,
              resolved.evolutionSchema,
              source.protobufMessageName,
            );
            if (version > historyStart) {
              await this.#assertRegistryCompatibility(
                source.subject,
                version,
                version === latest.version ? latest : response,
                signal,
              );
            }
          } catch (cause) {
            if (
              version <= source.version ||
              !(cause instanceof TableflowError) ||
              (cause.code !== 'SCHEMA_UNSUPPORTED' && cause.code !== 'SCHEMA_EVOLUTION_REQUIRED')
            ) {
              throw cause;
            }
            hasFutureIncompatibility = true;
            break;
          }
          latestSource = resolved;
        }
        if (!hasFutureIncompatibility && first) {
          latestSource = suffix?.target ?? latestSource;
          entry.verified = { latest, start: historyStart, first, target: latestSource };
        }
      }
      if (source.role === 'key') latestKey = latestSource.source;
      else latestValue = latestSource.source;
    }
    if (!hasOlderSource || !latestValue) return undefined;
    if (hasFutureIncompatibility) {
      if (tableSchema && !schemaAllowsHistoricalProjection(tableSchema, schema)) {
        throw new TableflowError(
          'SCHEMA_EVOLUTION_REQUIRED',
          `Kafka record schema cannot be projected into the current table for topic '${this.config.kafka.topic}'`,
        );
      }
      return { targetSchema: tableSchema ?? schema };
    }
    let projection = batch.projection;
    if (
      !projection ||
      projection.key !== latestKey?.schema ||
      projection.value !== latestValue.schema ||
      projection.table !== tableSchema
    ) {
      const mapped = icebergSchemaForSources(
        latestKey,
        latestValue,
        metadataNames(this.config.table.metadataColumnNamingScheme ?? 'PORTABLE'),
        (this.config.table.writeMode ?? 'APPEND') === 'APPEND',
      );
      const target = tableSchema && sameSchema(tableSchema, mapped) ? tableSchema : mapped;
      if (tableSchema && tableSchema !== target && !schemaFieldsRetainedInLatest(tableSchema, target)) {
        return undefined;
      }
      projection = { key: latestKey?.schema, value: latestValue.schema, table: tableSchema, target };
      batch.projection = projection;
    }
    if (!schemaAllowsHistoricalProjection(projection.target, schema)) return undefined;
    return { targetSchema: projection.target };
  }

  async #assertRegistryCompatibility(
    subject: string,
    version: number,
    candidate: SchemaLookupResponse | undefined,
    signal?: AbortSignal,
  ): Promise<void> {
    const key = JSON.stringify([subject, version]);
    if ((this.#compatibilityChecks.get(key) ?? 0) > Date.now()) return;
    const schema = candidate ?? (await this.#registry.getSchemaBySubjectVersion(subject, version, signal));
    const compatible = await this.#registry.checkCompatibility(subject, version - 1, schema, signal);
    if (!compatible) {
      throw new TableflowError(
        'SCHEMA_EVOLUTION_REQUIRED',
        `Schema Registry rejected version ${version} of subject '${subject}' against version ${version - 1}`,
      );
    }
    this.#compatibilityChecks.set(key, Date.now() + 30_000);
  }

  async #schemaVersion(schemaId: number, subject: string, signal?: AbortSignal): Promise<number> {
    const cacheKey = `${subject}\u0000${schemaId}`;
    const cached = this.#schemaVersionCache.get(cacheKey);
    if (cached !== undefined) return cached;
    const versions = await this.#registry
      .getVersionsById(schemaId, signal)
      .catch((cause: unknown) => rethrowSchemaIdFailure(cause, schemaId));
    const matches = versions.filter((entry) => entry.subject === subject);
    const version = matches.reduce<number | undefined>(
      (latest, entry) => (latest === undefined || entry.version > latest ? entry.version : latest),
      undefined,
    );
    if (version === undefined) {
      throw new TableflowError(
        'SCHEMA_REGISTRY_INVALID',
        `Kafka record references Schema Registry ID ${schemaId}, which is not registered under subject '${subject}'`,
      );
    }
    this.#schemaVersionCache.set(cacheKey, version);
    return version;
  }

  async #loadSchema(schemaId: number, signal?: AbortSignal): Promise<CachedSchema> {
    const cached = this.#schemaCache.get(schemaId);
    if (cached) return cached;
    const response: SchemaLookupResponse = await this.#registry
      .getSchemaById(schemaId, signal)
      .catch((cause: unknown) => rethrowSchemaIdFailure(cause, schemaId));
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
            throw new TableflowError(
              'SCHEMA_REGISTRY_INVALID',
              'Schema Registry returned invalid Avro reference JSON',
              { cause },
            );
          }
          if (
            typeof referenceSchema !== 'object' ||
            referenceSchema === null ||
            Array.isArray(referenceSchema)
          ) {
            throw new TableflowError(
              'SCHEMA_UNSUPPORTED',
              `Avro reference '${reference.name}' must define a named type`,
            );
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
        throw new TableflowError(
          'SCHEMA_REGISTRY_INVALID',
          'Schema Registry returned invalid Avro schema JSON',
          { cause },
        );
      }
      schemaText = JSON.stringify(expandAvroReferences(rootSchema, definitions));
    }

    let parsed: unknown;
    try {
      parsed =
        schemaType === 'JSON'
          ? parseLosslessJson(schemaText, { preserveNumberLexemes: true })
          : avroRootForMapping(JSON.parse(schemaText));
    } catch (cause) {
      throw new TableflowError('SCHEMA_REGISTRY_INVALID', 'Schema Registry returned invalid schema text', {
        cause,
      });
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
    const loadedSchemas = new Map<
      string,
      Awaited<ReturnType<SchemaRegistryClient['getSchemaBySubjectVersion']>>
    >();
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
        // Aliases share the same dependencies. Queue each version's children once.
        for (const child of referenced.references ?? []) queued.push(child);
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
      if (
        typeof parsed !== 'boolean' &&
        (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed))
      ) {
        throw new TableflowError(
          'SCHEMA_REGISTRY_INVALID',
          `Schema Registry JSON Schema reference '${reference.name}' must be an object or boolean`,
        );
      }
      result.push({ name: reference.name, schema: parsed as JsonSchemaReference['schema'] });
    }
    return result;
  }
}
