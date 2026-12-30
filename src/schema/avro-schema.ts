import { defineSchema } from 'iceberg-typescript';
import type { FieldDefinition, TypeDefinition } from 'iceberg-typescript';
import type { Schema } from './schema-types.js';
import { TableflowError } from '../errors.js';
import { getRecordValue, setRecordValue } from '../record.js';

interface AvroField {
  name: string;
  type: unknown;
  doc?: string;
}

interface AvroObject extends Record<string, unknown> {
  name?: unknown;
  type?: unknown;
  doc?: unknown;
  logicalType?: unknown;
  fields?: unknown;
  items?: unknown;
  values?: unknown;
  size?: unknown;
  precision?: unknown;
  scale?: unknown;
}

interface MappedType {
  type: TypeDefinition;
  nullable: boolean;
}

interface AvroTypeContext {
  namespace: string;
  namedTypes: Map<string, TypeDefinition>;
  resolving: Set<string>;
}

function avroTypeName(
  schema: AvroObject,
  namespace: string,
): { fullName: string; namespace: string } | undefined {
  if (typeof schema.name !== 'string' || !schema.name) return undefined;
  const name = schema.name;
  if (name.includes('.')) {
    const separator = name.lastIndexOf('.');
    return { fullName: name, namespace: name.slice(0, separator) };
  }
  const resolvedNamespace = typeof schema['namespace'] === 'string' ? schema['namespace'] : namespace;
  return {
    fullName: resolvedNamespace ? `${resolvedNamespace}.${name}` : name,
    namespace: resolvedNamespace,
  };
}

function contextForRecord(schema: Record<string, unknown>): AvroTypeContext {
  const root = schema as AvroObject;
  const name = avroTypeName(root, '');
  return {
    namespace: name?.namespace ?? (typeof root['namespace'] === 'string' ? root['namespace'] : ''),
    namedTypes: new Map(),
    resolving: new Set(name ? [name.fullName] : []),
  };
}

function fixedDecimalMaximumPrecision(size: number): number {
  if (size <= 0 || !Number.isSafeInteger(size)) return -1;
  if (size <= 128) {
    const limit = 1n << (BigInt(size) * 8n - 1n);
    return (limit - 1n).toString().length - 1;
  }
  const estimate = (size * 8 - 1) * Math.LOG10E * Math.LN2;
  return Number.isSafeInteger(estimate) ? Math.floor(estimate) : Number.POSITIVE_INFINITY;
}

function effectiveLogicalType(schema: AvroObject): string | undefined {
  const logicalType = schema.logicalType;
  const type = schema.type;
  if (logicalType === 'date' && type === 'int') return logicalType;
  if (logicalType === 'time-millis' && type === 'int') return logicalType;
  if (logicalType === 'time-micros' && type === 'long') return logicalType;
  if (
    (logicalType === 'timestamp-millis' ||
      logicalType === 'timestamp-micros' ||
      logicalType === 'local-timestamp-millis' ||
      logicalType === 'local-timestamp-micros') &&
    type === 'long'
  )
    return logicalType;
  if (logicalType === 'uuid' && (type === 'string' || (type === 'fixed' && schema.size === 16)))
    return logicalType;
  if (logicalType === 'decimal' && (type === 'bytes' || type === 'fixed')) {
    const precision = schema.precision;
    const scale = schema.scale ?? 0;
    if (
      typeof precision !== 'number' ||
      !Number.isSafeInteger(precision) ||
      precision <= 0 ||
      typeof scale !== 'number' ||
      !Number.isSafeInteger(scale) ||
      scale < 0 ||
      scale > precision
    ) {
      return undefined;
    }
    if (
      type === 'fixed' &&
      (typeof schema.size !== 'number' || precision > fixedDecimalMaximumPrecision(schema.size))
    )
      return undefined;
    return logicalType;
  }
  return undefined;
}

function object(value: unknown, label: string): AvroObject {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new TableflowError('SCHEMA_UNSUPPORTED', `${label} must be an object`);
  }
  return value as AvroObject;
}

function nullableType(input: unknown, context: AvroTypeContext): MappedType {
  if (Array.isArray(input)) {
    const branches = input.filter((item) => item !== 'null');
    const nullable = branches.length !== input.length;
    if (branches.length !== 1) {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        'Avro unions must contain one data type and may include null',
      );
    }
    const mapped = nullableType(branches[0], context);
    return { type: mapped.type, nullable: nullable || mapped.nullable };
  }
  if (input === 'null') return { type: 'unknown', nullable: true };
  return { type: avroType(input, context), nullable: false };
}

function avroFieldsWithContext(input: unknown, context: AvroTypeContext): FieldDefinition[] {
  if (!Array.isArray(input)) {
    throw new TableflowError('SCHEMA_UNSUPPORTED', 'Avro record fields must be an array');
  }
  const names = new Set<string>();
  return input.map((raw): FieldDefinition => {
    const field = object(raw, 'Avro field') as AvroObject & AvroField;
    if (typeof field.name !== 'string' || !field.name) {
      throw new TableflowError('SCHEMA_UNSUPPORTED', 'Avro fields require a name');
    }
    if (names.has(field.name)) {
      throw new TableflowError('SCHEMA_UNSUPPORTED', `Duplicate Avro field '${field.name}'`);
    }
    names.add(field.name);
    const mapped = nullableType(field.type, context);
    return {
      name: field.name,
      type: mapped.type,
      required: !mapped.nullable,
      ...(typeof field.doc === 'string' && { doc: field.doc }),
    };
  });
}

function avroType(input: unknown, context: AvroTypeContext): TypeDefinition {
  if (typeof input === 'string') {
    switch (input) {
      case 'null':
        return 'unknown';
      case 'boolean':
      case 'int':
      case 'long':
      case 'float':
      case 'double':
      case 'string':
      case 'bytes':
        return input === 'bytes' ? 'binary' : input;
      default: {
        const fullName = input.includes('.') || !context.namespace ? input : `${context.namespace}.${input}`;
        const named = context.namedTypes.get(fullName) ?? context.namedTypes.get(input);
        if (named) return named;
        if (context.resolving.has(fullName)) {
          throw new TableflowError('SCHEMA_UNSUPPORTED', `Recursive Avro type '${input}' is unsupported`);
        }
        throw new TableflowError('SCHEMA_UNSUPPORTED', `Avro named type '${input}' has no definition`);
      }
    }
  }
  if (Array.isArray(input)) {
    return nullableType(input, context).type;
  }
  const schema = object(input, 'Avro type');
  const type = schema.type;
  const logicalType = effectiveLogicalType(schema);
  const name = avroTypeName(schema, context.namespace);
  const registerNamed = (mapped: TypeDefinition): TypeDefinition => {
    if (name) {
      context.namedTypes.set(name.fullName, mapped);
      context.namedTypes.set(schema.name as string, mapped);
    }
    return mapped;
  };
  if (logicalType === 'date') return registerNamed('date');
  if (logicalType === 'time-millis' || logicalType === 'time-micros') return registerNamed('time');
  if (logicalType === 'timestamp-millis' || logicalType === 'timestamp-micros') {
    return registerNamed('timestamptz');
  }
  if (logicalType === 'local-timestamp-millis' || logicalType === 'local-timestamp-micros') {
    return registerNamed('timestamp');
  }
  if (logicalType === 'uuid') return registerNamed('string');
  if (logicalType === 'decimal') {
    const precision = schema.precision;
    const scale = schema.scale ?? 0;
    if (typeof precision !== 'number' || typeof scale !== 'number' || precision > 38) {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        'Avro decimal precision cannot be represented by Iceberg',
      );
    }
    return registerNamed(`decimal(${precision},${scale})`);
  }
  if (
    type === 'long' &&
    (schema.logicalType === 'time-nanos' ||
      schema.logicalType === 'timestamp-nanos' ||
      schema.logicalType === 'local-timestamp-nanos')
  ) {
    throw new TableflowError(
      'SCHEMA_UNSUPPORTED',
      `Avro logical type '${String(schema.logicalType)}' cannot be represented without losing precision`,
    );
  }
  switch (type) {
    case 'record': {
      if (name && context.resolving.has(name.fullName)) {
        throw new TableflowError(
          'SCHEMA_UNSUPPORTED',
          `Recursive Avro type '${name.fullName}' is unsupported`,
        );
      }
      if (name) context.resolving.add(name.fullName);
      const childContext = { ...context, namespace: name?.namespace ?? context.namespace };
      const result: TypeDefinition = {
        type: 'struct',
        fields: avroFieldsWithContext(schema.fields, childContext),
      };
      if (name) {
        context.resolving.delete(name.fullName);
      }
      return registerNamed(result);
    }
    case 'array': {
      const element = nullableType(schema.items, context);
      return { type: 'list', element: element.type, elementRequired: !element.nullable };
    }
    case 'map': {
      const value = nullableType(schema.values, context);
      return { type: 'map', key: 'string', value: value.type, valueRequired: !value.nullable };
    }
    case 'enum':
      return registerNamed('string');
    case 'fixed': {
      if (
        typeof schema.size !== 'number' ||
        !Number.isSafeInteger(schema.size) ||
        schema.size <= 0 ||
        schema.size > 0x7fff_ffff
      ) {
        throw new TableflowError('SCHEMA_UNSUPPORTED', 'Avro fixed type requires a positive size');
      }
      return registerNamed('binary');
    }
    default:
      return registerNamed(avroType(type, context));
  }
}

export function avroFieldsForRecord(schema: Record<string, unknown>): FieldDefinition[] {
  return avroFieldsWithContext(schema['fields'], contextForRecord(schema));
}

export function avroFields(input: unknown): FieldDefinition[] {
  return avroFieldsWithContext(input, {
    namespace: '',
    namedTypes: new Map(),
    resolving: new Set(),
  });
}

export function icebergSchemaForAvroRecords(
  keySchema: Record<string, unknown> | undefined,
  valueSchema: Record<string, unknown>,
  metadataNames: readonly [string, string, string, string, string],
  includeRawKey = false,
): Schema {
  if (valueSchema['type'] !== 'record') {
    throw new TableflowError('SCHEMA_UNSUPPORTED', 'Kafka value schema must be an Avro record');
  }
  return icebergSchemaFromFields(
    keySchema?.['type'] === 'record' ? avroFieldsForRecord(keySchema) : [],
    avroFieldsForRecord(valueSchema),
    metadataNames,
    includeRawKey,
  );
}

export function icebergSchemaFromFields(
  keyFields: readonly FieldDefinition[],
  valueFields: readonly FieldDefinition[],
  metadataNames: readonly [string, string, string, string, string],
  includeRawKey = false,
): Schema {
  const fields = new Map<string, FieldDefinition>();
  for (const field of keyFields) fields.set(field.name, field);
  for (const field of valueFields) {
    const keyField = fields.get(field.name);
    if (
      keyField &&
      JSON.stringify(canonicalType(keyField.type)) !== JSON.stringify(canonicalType(field.type))
    ) {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        `Kafka key and value fields named '${field.name}' have incompatible types`,
      );
    }
    fields.set(field.name, keyField ? { ...field, required: keyField.required && field.required } : field);
  }
  if (includeRawKey) {
    if (fields.has('cflt_key')) {
      throw new TableflowError('SCHEMA_UNSUPPORTED', "Source schema uses the reserved column 'cflt_key'");
    }
    fields.set('cflt_key', { name: 'cflt_key', type: 'string', required: false });
  }
  for (const name of metadataNames) {
    if (fields.has(name)) {
      throw new TableflowError('SCHEMA_UNSUPPORTED', `Source schema collides with metadata column '${name}'`);
    }
  }
  const definitions = [
    ...fields.values(),
    { name: metadataNames[0], type: 'string', required: true },
    { name: metadataNames[1], type: 'int', required: true },
    { name: metadataNames[2], type: 'long', required: true },
    { name: metadataNames[3], type: 'timestamptz', required: false },
    { name: metadataNames[4], type: 'int', required: false },
  ] satisfies FieldDefinition[];
  return defineSchema(definitions);
}

function decimalString(bytes: Uint8Array, scale: number): string {
  if (bytes.byteLength === 0) return '0';
  let value = 0n;
  for (const byte of bytes) value = (value << 8n) | BigInt(byte);
  if ((bytes[0]! & 0x80) !== 0) value -= 1n << BigInt(bytes.byteLength * 8);
  const negative = value < 0n;
  const digits = (negative ? -value : value).toString().padStart(scale + 1, '0');
  const rendered = scale === 0 ? digits : `${digits.slice(0, -scale)}.${digits.slice(-scale)}`;
  return negative ? `-${rendered}` : rendered;
}

function canonicalType(type: TypeDefinition): unknown {
  if (typeof type === 'string') return type;
  if (type.type === 'struct') {
    return {
      type: 'struct',
      fields: type.fields
        .map((field) => ({
          name: field.name,
          required: field.required,
          type: canonicalType(field.type),
        }))
        .sort((left, right) => left.name.localeCompare(right.name)),
    };
  }
  if (type.type === 'list') {
    return {
      type: 'list',
      elementRequired: type.elementRequired,
      element: canonicalType(type.element),
    };
  }
  return {
    type: 'map',
    valueRequired: type.valueRequired,
    key: canonicalType(type.key),
    value: canonicalType(type.value),
  };
}

interface AvroNormalizationContext {
  namespace: string;
  namedSchemas: Map<string, AvroObject>;
  preserveMaps?: boolean;
}

// Registry schemas are reused for a batch and replaced on evolution. Keep
// their resolved names and delete projections only as long as the schema.
const normalizationContexts = new WeakMap<
  Record<string, unknown>,
  AvroNormalizationContext & { fields?: Map<string, unknown> }
>();

function collectNamedSchemas(input: unknown, namespace: string, namedSchemas: Map<string, AvroObject>): void {
  if (Array.isArray(input)) {
    for (const branch of input) collectNamedSchemas(branch, namespace, namedSchemas);
    return;
  }
  if (typeof input !== 'object' || input === null) return;
  const schema = input as AvroObject;
  const type = schema.type;
  const name =
    type === 'record' || type === 'enum' || type === 'fixed' ? avroTypeName(schema, namespace) : undefined;
  if (name) {
    namedSchemas.set(name.fullName, schema);
    namedSchemas.set(schema.name as string, schema);
  }
  const childNamespace = name?.namespace ?? namespace;
  if (Array.isArray(schema.fields)) {
    for (const rawField of schema.fields) {
      if (typeof rawField === 'object' && rawField !== null && !Array.isArray(rawField)) {
        collectNamedSchemas((rawField as Record<string, unknown>)['type'], childNamespace, namedSchemas);
      }
    }
  }
  if (schema.items !== undefined) collectNamedSchemas(schema.items, childNamespace, namedSchemas);
  if (schema.values !== undefined) collectNamedSchemas(schema.values, childNamespace, namedSchemas);
  if (typeof type === 'object' && type !== null) collectNamedSchemas(type, childNamespace, namedSchemas);
}

// Debezium commonly defines Value on "before", then references it by name on "after".
// Keep the original envelope for the wire decoder and map just the row schema to the table.
export function debeziumImageSchema(
  envelope: Record<string, unknown>,
  name: 'before' | 'after',
): Record<string, unknown> {
  const fields = envelope['fields'];
  if (!Array.isArray(fields) || !fields.some((field) => field?.name === 'op'))
    throw new TableflowError('SCHEMA_UNSUPPORTED', 'Debezium Avro requires an op field');
  const type = fields.find((field) => field?.name === name)?.type;
  const branches = Array.isArray(type) ? type.filter((branch) => branch !== 'null') : [type];
  const namespace = contextForRecord(envelope).namespace;
  const definitions = new Map<string, AvroObject>();
  collectNamedSchemas(envelope, namespace, definitions);
  let image = branches[0];
  if (typeof image === 'string') {
    const fullName = image.includes('.') || !namespace ? image : namespace + '.' + image;
    image = definitions.get(fullName);
  }
  if (branches.length !== 1 || image?.type !== 'record')
    throw new TableflowError('SCHEMA_UNSUPPORTED', `Debezium Avro requires a single ${name} record type`);
  const schema = { namespace, ...image } as Record<string, unknown>;
  avroFieldsForRecord(schema);
  return schema;
}

function normalizeValue(value: unknown, input: unknown, context: AvroNormalizationContext): unknown {
  if (value === null || value === undefined) return value ?? null;
  if (Array.isArray(input)) {
    const branch = input.find((item) => item !== 'null');
    return normalizeValue(value, branch, context);
  }
  if (
    typeof input === 'string' &&
    !['null', 'boolean', 'int', 'long', 'float', 'double', 'string', 'bytes'].includes(input)
  ) {
    const fullName = input.includes('.') || !context.namespace ? input : `${context.namespace}.${input}`;
    const named = context.namedSchemas.get(fullName) ?? context.namedSchemas.get(input);
    if (named) {
      const name = avroTypeName(named, context.namespace);
      return normalizeValue(value, named, {
        ...context,
        namespace: name?.namespace ?? context.namespace,
      });
    }
  }
  const schema =
    typeof input === 'object' && input !== null && !Array.isArray(input) ? (input as AvroObject) : undefined;
  const type = schema?.type ?? input;
  const name =
    schema && (type === 'record' || type === 'enum' || type === 'fixed')
      ? avroTypeName(schema, context.namespace)
      : undefined;
  const childContext = name ? { ...context, namespace: name.namespace } : context;
  const logicalType = schema ? effectiveLogicalType(schema) : undefined;
  if (logicalType === 'decimal') {
    return decimalString(value as Uint8Array, Number(schema?.scale ?? 0));
  }
  if (
    logicalType === 'timestamp-millis' ||
    logicalType === 'local-timestamp-millis' ||
    logicalType === 'time-millis'
  ) {
    return BigInt(value as number | bigint) * 1_000n;
  }
  if (
    logicalType === 'timestamp-micros' ||
    logicalType === 'local-timestamp-micros' ||
    logicalType === 'time-micros'
  ) {
    return BigInt(value as number | bigint);
  }
  if (logicalType === 'uuid') {
    if (typeof value === 'string') {
      if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/iu.test(value)) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Avro UUID value is invalid');
      }
      return value.toLowerCase();
    }
    if (value instanceof Uint8Array && value.byteLength === 16) {
      const hex = Array.from(value, (byte) => byte.toString(16).padStart(2, '0')).join('');
      return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
    }
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Avro UUID value is invalid');
  }
  if (type === 'record' && schema && typeof value === 'object' && value !== null) {
    const row = value as Record<string, unknown>;
    const result: Record<string, unknown> = {};
    for (const raw of schema.fields as unknown[]) {
      const field = object(raw, 'Avro field') as AvroObject & AvroField;
      const name = field.name as string;
      setRecordValue(result, name, normalizeValue(getRecordValue(row, name), field.type, childContext));
    }
    return result;
  }
  if (type === 'array' && schema && Array.isArray(value)) {
    return value.map((item) => normalizeValue(item, schema.items, childContext));
  }
  if (type === 'map' && schema && typeof value === 'object') {
    const entries = value instanceof Map ? [...value.entries()] : Object.entries(value);
    const normalized = entries.map(
      ([key, item]) => [key, normalizeValue(item, schema.values, childContext)] as const,
    );
    return context.preserveMaps ? new Map(normalized) : Object.fromEntries(normalized);
  }
  return value;
}

export function normalizeAvroRecord(
  value: unknown,
  schema: Record<string, unknown>,
  selected?: readonly string[],
): Record<string, unknown> {
  let context = normalizationContexts.get(schema);
  if (!context) {
    const name = avroTypeName(schema as AvroObject, '');
    context = {
      namespace: name?.namespace ?? (typeof schema['namespace'] === 'string' ? schema['namespace'] : ''),
      namedSchemas: new Map(),
    };
    collectNamedSchemas(schema, context.namespace, context.namedSchemas);
    normalizationContexts.set(schema, context);
  }
  if (selected && typeof value === 'object' && value !== null && !Array.isArray(value)) {
    const types = (context.fields ??= new Map(
      (schema['fields'] as AvroField[]).map((field) => [field.name, field.type]),
    ));
    const projection = { ...context, preserveMaps: true };
    const result: Record<string, unknown> = {};
    for (const name of selected) {
      const item = getRecordValue(value as Record<string, unknown>, name);
      setRecordValue(result, name, normalizeValue(item, types.get(name), projection));
    }
    return result;
  }
  const normalized = normalizeValue(value, schema, context);
  if (typeof normalized !== 'object' || normalized === null || Array.isArray(normalized)) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Avro record value must be an object');
  }
  return normalized as Record<string, unknown>;
}
