import type { FieldDefinition, Schema } from 'iceberg-typescript';
import type { TableflowMaterializerConfig } from './config.js';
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
import { confluentSchemaId, decodeConfluentAvro, hasConfluentSchemaId } from './confluent-avro.js';
import { TableflowError } from './errors.js';
import { BoundedMap } from './bounded-map.js';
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
import {
  metadataNames,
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
}

export interface DecodedValue {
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
  value: unknown;
}

export interface ResolvedSourceSchema {
  source: SourceSchema;
  evolutionSchema: Record<string, unknown>;
}

interface HistoricalSchemaResolution {
  targetSchema: Schema;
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

function expandAvroReferences(schema: unknown, references: readonly AvroReferenceDefinition[]): unknown {
  const names = new Map<string, AvroReferenceDefinition>();
  const ambiguousShortNames = new Set<string>();
  for (const reference of references) {
    names.set(reference.name, reference);
    if (
      typeof reference.schema === 'object' &&
      reference.schema !== null &&
      !Array.isArray(reference.schema)
    ) {
      const definition = reference.schema as Record<string, unknown>;
      const fullName = avroDefinitionName(definition);
      if (fullName) names.set(fullName, reference);
      const shortName =
        typeof definition['name'] === 'string' ? definition['name'].split('.').at(-1)! : undefined;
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
      const reference = names.get(fullName) ?? (fullName === input ? names.get(input) : undefined);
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
  if (decoded.schemaType === 'JSON') return normalizeJsonRecord(decoded.value, decoded.schema);
  return recordValue(decoded.value, 'Protobuf value');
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
  readonly #schemaCache = new BoundedMap<number, CachedSchema>(256);
  readonly #schemaVersionCache = new BoundedMap<string, number>(1024);
  readonly #schemaHistoryCache = new BoundedMap<string, BoundedMap<number, ResolvedSourceSchema>>(64);
  readonly #schemaEvolution = new SchemaEvolutionTracker();

  constructor(
    readonly config: TableflowMaterializerConfig,
    readonly registry: SchemaRegistryClient,
  ) {}

  async decode(
    input: Uint8Array,
    role: 'key' | 'value',
    latestSchemas: Map<string, LatestSchemaResponse>,
    signal?: AbortSignal,
  ): Promise<DecodedValue | undefined> {
    const subject = this.config.schemaSubjects?.[role] ?? `${this.config.kafka.topic}-${role}`;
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
    const evolutionSchema = evolutionSchemaFor(cached, role);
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
      const decoded =
        cached.schemaType === 'AVRO'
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
      schemaId,
      version,
      schema,
      evolutionSchema: evolutionSchema ?? schema,
      text: cached.text,
      schemaType: cached.schemaType,
      ...(protobufMessageName && { protobufMessageName }),
      ...(fields && { fields }),
      value: role === 'value' ? recordValue(value, 'Kafka value') : value,
    };
  }

  async tryDecode(
    input: Uint8Array,
    role: 'key' | 'value',
    latestSchemas: Map<string, LatestSchemaResponse>,
    signal?: AbortSignal,
  ): Promise<DecodedValue | undefined> {
    const wireFormat = this.config.wireFormat?.[role] ?? 'AUTO';
    if (wireFormat === 'RAW' || wireFormat === 'CONFLUENT') {
      return this.decode(input, role, latestSchemas, signal);
    }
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
    const latest = await this.registry.getLatestSchemaBySubject(subject, signal);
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
      evolutionSchema: source.evolutionSchema,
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
      evolutionSchema: evolutionSchemaFor(cached, role) ?? cached.schema,
    };
  }

  async historicalTargetSchema(
    schema: Schema,
    sources: readonly DecodedValue[],
    latestSchemas: Map<string, LatestSchemaResponse>,
    subjectVersions: Map<string, number[]>,
    schemaHistory: Map<string, Map<number, ResolvedSourceSchema>>,
    tableSchema: Schema | undefined,
    signal?: AbortSignal,
  ): Promise<HistoricalSchemaResolution | undefined> {
    let hasOlderSource = false;
    let hasFutureIncompatibility = false;
    let latestKey: SourceSchema | undefined;
    let latestValue: SourceSchema | undefined;
    for (const source of sources) {
      let latest = await this.#latestSchemaForSubject(source.subject, latestSchemas, signal);
      if (source.version > latest.version) {
        latest = await this.registry.getLatestSchemaBySubject(source.subject, signal, { refresh: true });
        latestSchemas.set(source.subject, latest);
      }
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
        const cachedHistory =
          this.#schemaHistoryCache.get(historyKey) ?? new BoundedMap<number, ResolvedSourceSchema>(256);
        history = cachedHistory;
        schemaHistory.set(historyKey, history);
        this.#schemaHistoryCache.set(historyKey, cachedHistory);
      }
      history.set(source.version, latestSource);
      if (source.version === latest.version && source.version > 1) {
        const previousVersion = source.version - 1;
        let previous = history.get(previousVersion);
        if (!previous) {
          const response = await this.registry.getSchemaBySubjectVersion(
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
        const versions =
          subjectVersions.get(source.subject) ??
          (await this.registry.getVersionsBySubject(source.subject, signal));
        subjectVersions.set(source.subject, versions);
        const historyStart = Math.max(1, source.version - 1);
        const expectedCount = latest.version - historyStart + 1;
        const subjectRange = versions.filter(
          (version) => version >= historyStart && version <= latest.version,
        );
        if (
          subjectRange.length !== expectedCount ||
          subjectRange.some((version, index) => version !== historyStart + index)
        ) {
          throw new TableflowError(
            'SCHEMA_EVOLUTION_REQUIRED',
            `Cannot verify every schema version for subject '${source.subject}'`,
          );
        }

        const evolution = new SchemaEvolutionTracker();
        for (const version of subjectRange) {
          let resolved = history.get(version);
          if (!resolved) {
            try {
              const response: SchemaSubjectVersionResponse =
                version === latest.version
                  ? latest
                  : await this.registry.getSchemaBySubjectVersion(source.subject, version, signal);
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
    const latestSchema = icebergSchemaForSources(
      latestKey,
      latestValue,
      metadataNames(this.config.table.metadataColumnNamingScheme ?? 'PORTABLE'),
      (this.config.table.writeMode ?? 'APPEND') === 'APPEND',
    );
    if (
      !schemaAllowsHistoricalProjection(latestSchema, schema) ||
      (tableSchema && !schemaFieldsRetainedInLatest(tableSchema, latestSchema))
    ) {
      return undefined;
    }
    return { targetSchema: latestSchema };
  }

  async #schemaVersion(schemaId: number, subject: string, signal?: AbortSignal): Promise<number> {
    const cacheKey = `${subject}\u0000${schemaId}`;
    const cached = this.#schemaVersionCache.get(cacheKey);
    if (cached !== undefined) return cached;
    const versions = await this.registry.getVersionsById(schemaId, signal);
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
    const response: SchemaLookupResponse = await this.registry.getSchemaById(schemaId, signal);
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
          const referenced = await this.registry.getSchemaBySubjectVersion(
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
          const referenced = await this.registry.getSchemaBySubjectVersion(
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
          : (JSON.parse(schemaText) as unknown);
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
        referenced = await this.registry.getSchemaBySubjectVersion(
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
      queued.push(...(referenced.references ?? []));
    }
    return result;
  }
}
