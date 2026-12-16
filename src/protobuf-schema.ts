import type { FieldDefinition, TypeDefinition } from 'iceberg-typescript';
import protobuf from 'protobufjs';
import type { Field, FieldBase, MapField } from 'protobufjs';
import { TableflowError } from './errors.js';
import { getRecordValue, setRecordValue } from './record.js';

export interface ProtobufSchemaSource {
  schema: string;
}

export interface CompiledProtobufSchema {
  root: protobuf.Root;
  packageName: string | undefined;
  topLevelMessageCount: number;
}

export interface DecodedProtobufRecord {
  messageType: protobuf.Type;
  schema: Record<string, unknown>;
  fields: FieldDefinition[];
  value: Record<string, unknown>;
}

export interface ProtobufMessageSchema {
  messageType: protobuf.Type;
  schema: Record<string, unknown>;
  fields: FieldDefinition[];
}

const IMPORT_LINE =
  /^\s*import\s+(?:(?:public|weak)\s+)?(["'])[^"'\r\n]+\1\s*;\s*(?:(?:\/\/[^\r\n]*)|(?:\/\*[\s\S]*?\*\/))?\s*$/gmu;
const MAX_MESSAGE_INDEX_DEPTH = 128;
const messageSchemas = new WeakMap<protobuf.Type, ProtobufMessageSchema>();

function schemaError(message: string, cause?: unknown): TableflowError {
  return new TableflowError('SCHEMA_UNSUPPORTED', message, cause instanceof Error ? { cause } : undefined);
}

function namespaceAt(root: protobuf.Root, packageName: string | undefined): protobuf.NamespaceBase {
  if (!packageName) return root;
  const namespace = root.lookup(packageName, protobuf.Namespace);
  if (!namespace) {
    throw schemaError(`Protobuf package '${packageName}' was not found after parsing`);
  }
  return namespace as protobuf.Namespace;
}

function addWellKnownTypes(root: protobuf.Root): void {
  const common = protobuf.common as unknown as Record<string, unknown>;
  const definitions = [
    'google/protobuf/any.proto',
    'google/protobuf/duration.proto',
    'google/protobuf/timestamp.proto',
    'google/protobuf/empty.proto',
    'google/protobuf/struct.proto',
    'google/protobuf/wrappers.proto',
    'google/protobuf/field_mask.proto',
  ];
  for (const path of definitions) {
    const descriptor = common[path];
    if (typeof descriptor !== 'object' || descriptor === null || Array.isArray(descriptor)) continue;
    const google = (descriptor as Record<string, unknown>)['nested'] as Record<string, unknown> | undefined;
    const protobufNamespace = (google?.['google'] as Record<string, unknown> | undefined)?.['nested'];
    const types = (protobufNamespace as Record<string, unknown> | undefined)?.['protobuf'];
    const nested = (types as Record<string, unknown> | undefined)?.['nested'];
    if (typeof nested !== 'object' || nested === null || Array.isArray(nested)) continue;
    const additions: Record<string, unknown> = {};
    for (const [name, value] of Object.entries(nested as Record<string, unknown>)) {
      if (!root.lookup(`google.protobuf.${name}`, [protobuf.Type, protobuf.Enum])) {
        additions[name] = value;
      }
    }
    if (Object.keys(additions).length > 0) {
      const commonNamespace = {
        google: { nested: { protobuf: { nested: additions } } },
      };
      root.addJSON(commonNamespace as Parameters<typeof root.addJSON>[0]);
    }
  }
}

export function compileProtobufSchema(sources: readonly ProtobufSchemaSource[]): CompiledProtobufSchema {
  if (sources.length === 0) {
    throw schemaError('Schema Registry returned no Protobuf schemas');
  }
  const root = new protobuf.Root();
  let packageName: string | undefined;
  let topLevelMessageCount = 0;

  for (let index = 0; index < sources.length; index += 1) {
    const source = sources[index]!;
    try {
      const parsed = protobuf.parse(source.schema.replace(IMPORT_LINE, ''), root, { keepCase: true });
      if (index === 0) {
        packageName = parsed.package;
        topLevelMessageCount = namespaceAt(root, packageName).nestedArray.filter(
          (item): item is protobuf.Type => item instanceof protobuf.Type,
        ).length;
      }
    } catch (cause) {
      throw schemaError(`Could not parse Protobuf schema ${index === 0 ? 'from Kafka' : 'reference'}`, cause);
    }
  }

  try {
    addWellKnownTypes(root);
    root.resolveAll();
  } catch (cause) {
    throw schemaError('Protobuf schema references could not be resolved', cause);
  }
  if (topLevelMessageCount === 0) {
    throw schemaError('Protobuf value schema must declare at least one top-level message');
  }
  return { root, packageName, topLevelMessageCount };
}

function readVarint(input: Uint8Array, start: number): { value: bigint; next: number } {
  let value = 0n;
  let shift = 0n;
  let offset = start;
  for (let count = 0; count < 10; count += 1) {
    if (offset >= input.byteLength) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Confluent Protobuf message index is truncated');
    }
    const byte = input[offset++]!;
    value |= BigInt(byte & 0x7f) << shift;
    if ((byte & 0x80) === 0) return { value, next: offset };
    shift += 7n;
  }
  throw new TableflowError('KAFKA_RECORD_INVALID', 'Confluent Protobuf message index varint is too large');
}

function decodeZigZag(value: bigint): bigint {
  return (value >> 1n) ^ -(value & 1n);
}

function readMessageIndexes(input: Uint8Array): { indexes: number[]; bodyOffset: number } {
  if (input.byteLength === 0) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Confluent Protobuf value has no message indexes');
  }
  if (input[0] === 0) return { indexes: [0], bodyOffset: 1 };

  const encodedLength = readVarint(input, 0);
  const length = decodeZigZag(encodedLength.value);
  if (length < 1n || length > BigInt(MAX_MESSAGE_INDEX_DEPTH)) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Confluent Protobuf message index depth is invalid');
  }
  const indexes: number[] = [];
  let offset = encodedLength.next;
  for (let index = 0; index < Number(length); index += 1) {
    const encodedIndex = readVarint(input, offset);
    const decodedIndex = decodeZigZag(encodedIndex.value);
    if (decodedIndex < 0n || decodedIndex > 0x7fffffffn) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Confluent Protobuf message index is invalid');
    }
    indexes.push(Number(decodedIndex));
    offset = encodedIndex.next;
  }
  return { indexes, bodyOffset: offset };
}

function messageTypeAt(schema: CompiledProtobufSchema, indexes: readonly number[]): protobuf.Type {
  if (indexes.length === 0 || indexes[0]! >= schema.topLevelMessageCount) {
    throw new TableflowError(
      'KAFKA_RECORD_INVALID',
      'Confluent Protobuf top-level message index is out of range',
    );
  }
  const messages = namespaceAt(schema.root, schema.packageName).nestedArray.filter(
    (item): item is protobuf.Type => item instanceof protobuf.Type,
  );
  const firstMessage = messages[indexes[0]!];
  if (!firstMessage) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Confluent Protobuf message index was not found');
  }
  let message: protobuf.Type = firstMessage;
  for (const nestedIndex of indexes.slice(1)) {
    const nestedMessages: protobuf.Type[] = message.nestedArray.filter(
      (item): item is protobuf.Type => item instanceof protobuf.Type,
    );
    const nested: protobuf.Type | undefined = nestedMessages[nestedIndex];
    if (!nested) {
      throw new TableflowError(
        'KAFKA_RECORD_INVALID',
        'Confluent Protobuf nested message index was not found',
      );
    }
    message = nested;
  }
  return message;
}

function selectProtobufMessage(
  input: Uint8Array,
  schema: CompiledProtobufSchema,
  framed: boolean,
): { messageType: protobuf.Type; payload: Uint8Array } {
  if (framed) {
    if (input.byteLength < 6 || input[0] !== 0) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Kafka value has an invalid Confluent Protobuf frame');
    }
    const indexed = readMessageIndexes(input.subarray(5));
    return {
      messageType: messageTypeAt(schema, indexed.indexes),
      payload: input.subarray(5 + indexed.bodyOffset),
    };
  }
  const messageTypes = namespaceAt(schema.root, schema.packageName)
    .nestedArray.filter((item): item is protobuf.Type => item instanceof protobuf.Type)
    .slice(0, schema.topLevelMessageCount);
  if (messageTypes.length !== 1) {
    throw schemaError('Unframed Protobuf data needs a schema with exactly one top-level message');
  }
  return { messageType: messageTypes[0]!, payload: input };
}

export function protobufMessageIsRecord(
  input: Uint8Array,
  schema: CompiledProtobufSchema,
  framed: boolean,
): boolean {
  const { messageType } = selectProtobufMessage(input, schema, framed);
  return wellKnownScalarType(wellKnownType(messageType)) === undefined;
}

function primitiveType(type: string): TypeDefinition {
  switch (type) {
    case 'double':
      return 'double';
    case 'float':
      return 'float';
    case 'int32':
    case 'sint32':
    case 'sfixed32':
      return 'int';
    case 'uint32':
    case 'fixed32':
      return 'long';
    case 'int64':
    case 'sint64':
    case 'sfixed64':
      return 'long';
    case 'uint64':
    case 'fixed64':
      return 'decimal(20,0)';
    case 'bool':
      return 'boolean';
    case 'string':
      return 'string';
    case 'bytes':
      return 'binary';
    default:
      throw schemaError(`Protobuf scalar '${type}' cannot be mapped to Iceberg`);
  }
}

function wellKnownType(type: protobuf.Type): string | undefined {
  const name = type.fullName;
  return name.startsWith('.google.protobuf.') ? name.slice('.google.protobuf.'.length) : undefined;
}

function wellKnownScalarType(name: string | undefined): TypeDefinition | undefined {
  switch (name) {
    case 'Timestamp':
      return 'timestamptz';
    case 'Duration':
      return 'long';
    case 'DoubleValue':
      return 'double';
    case 'FloatValue':
      return 'float';
    case 'Int32Value':
      return 'int';
    case 'UInt32Value':
    case 'Int64Value':
      return 'long';
    case 'UInt64Value':
    case 'Fixed64Value':
      return 'decimal(20,0)';
    case 'BoolValue':
      return 'boolean';
    case 'StringValue':
      return 'string';
    case 'BytesValue':
      return 'binary';
    case 'Struct':
    case 'Value':
    case 'ListValue':
      return 'string';
    default:
      return undefined;
  }
}

function scalarType(field: FieldBase, stack: ReadonlySet<string>): TypeDefinition {
  const resolved = field.resolvedType;
  if (resolved instanceof protobuf.Enum) return 'string';
  if (resolved instanceof protobuf.Type) return messageTypeDefinition(resolved, stack);
  return primitiveType(field.type);
}

function messageTypeDefinition(type: protobuf.Type, stack: ReadonlySet<string>): TypeDefinition {
  const scalar = wellKnownScalarType(wellKnownType(type));
  if (scalar !== undefined) return scalar;
  if (stack.has(type.fullName)) {
    throw schemaError(
      `Recursive Protobuf message '${type.fullName}' cannot be represented as an Iceberg struct`,
    );
  }
  const nextStack = new Set(stack).add(type.fullName);
  return {
    type: 'struct',
    fields: type.fieldsArray.map((field) => protobufFieldDefinition(field, nextStack)),
  };
}

function protobufFieldDefinition(field: Field, stack: ReadonlySet<string>): FieldDefinition {
  const value = scalarType(field, stack);
  const type: TypeDefinition = field.map
    ? {
        type: 'map',
        key: primitiveType((field as unknown as MapField).keyType),
        value,
        valueRequired: true,
      }
    : field.repeated
      ? { type: 'list', element: value, elementRequired: true }
      : value;
  return {
    name: field.name,
    type,
    required: field.required || field.repeated || field.map,
    ...(field.comment ? { doc: field.comment } : {}),
  };
}

export function protobufFieldDefinitions(type: protobuf.Type): FieldDefinition[] {
  const stack = new Set([type.fullName]);
  return type.fieldsArray.map((field) => protobufFieldDefinition(field, stack));
}

function evolutionScalar(field: Field, stack: ReadonlySet<string>): unknown {
  const resolved = field.resolvedType;
  if (resolved instanceof protobuf.Enum) {
    return {
      type: 'enum',
      name: resolved.fullName,
      values: { ...resolved.values },
      symbols: Object.entries(resolved.values)
        .sort((left, right) => left[1] - right[1])
        .map(([name]) => name),
    };
  }
  if (resolved instanceof protobuf.Type) return evolutionMessage(resolved, stack);
  return primitiveType(field.type);
}

function evolutionMessage(type: protobuf.Type, stack: ReadonlySet<string>): unknown {
  const wellKnown = wellKnownType(type);
  const scalar = wellKnownScalarType(wellKnown);
  if (scalar !== undefined) return scalar;
  if (stack.has(type.fullName)) {
    throw schemaError(
      `Recursive Protobuf message '${type.fullName}' cannot be represented as an Iceberg struct`,
    );
  }
  const nextStack = new Set(stack).add(type.fullName);
  return {
    type: 'record',
    name: type.fullName,
    fields: type.fieldsArray.map((field) => {
      const value = field.map
        ? {
            type: 'map',
            keys: primitiveType((field as unknown as MapField).keyType),
            values: evolutionScalar(field, nextStack),
          }
        : field.repeated
          ? { type: 'array', items: evolutionScalar(field, nextStack) }
          : evolutionScalar(field, nextStack);
      const nullable = !field.required && !field.repeated && !field.map;
      return {
        name: field.name,
        protobufId: field.id,
        type: nullable ? ['null', value] : value,
        ...(nullable && { default: null }),
      };
    }),
  };
}

export function protobufEvolutionSchema(type: protobuf.Type): Record<string, unknown> {
  const schema = evolutionMessage(type, new Set());
  if (typeof schema !== 'object' || schema === null || Array.isArray(schema)) {
    throw schemaError(`Protobuf message '${type.fullName}' has an unsupported root type`);
  }
  return schema as Record<string, unknown>;
}

export function protobufSchemaForMessage(
  schema: CompiledProtobufSchema,
  messageName: string,
): ProtobufMessageSchema {
  let messageType: protobuf.Type;
  try {
    messageType = schema.root.lookupType(messageName.replace(/^\./u, ''));
  } catch (cause) {
    throw schemaError(`Protobuf message '${messageName}' was not found in the registered schema`, cause);
  }
  return describeProtobufMessage(messageType);
}

function describeProtobufMessage(messageType: protobuf.Type): ProtobufMessageSchema {
  const cached = messageSchemas.get(messageType);
  if (cached) return cached;
  const description = {
    messageType,
    schema: protobufEvolutionSchema(messageType),
    fields: protobufFieldDefinitions(messageType),
  };
  messageSchemas.set(messageType, description);
  return description;
}

function enumName(field: FieldBase, value: unknown): unknown {
  if (!(field.resolvedType instanceof protobuf.Enum) || typeof value !== 'number') return value;
  const name = Object.entries(field.resolvedType.values).find(([, id]) => id === value)?.[0];
  return name ?? String(value);
}

function defaultValue(field: Field): unknown {
  if (field.resolvedType instanceof protobuf.Enum) return enumName(field, field.defaultValue);
  if (field.type === 'bytes' && Array.isArray(field.defaultValue)) {
    return Uint8Array.from(field.defaultValue as number[]);
  }
  if (field.long && field.defaultValue !== undefined && field.defaultValue !== null) {
    return BigInt(String(field.defaultValue));
  }
  return field.defaultValue;
}

function jsonValue(value: unknown, kind: 'struct' | 'value' | 'list' = 'value'): unknown {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new TableflowError('KAFKA_RECORD_INVALID', `Protobuf JSON ${kind} value is invalid`);
  }
  const record = value as Record<string, unknown>;
  if (kind === 'value') {
    if ('nullValue' in record) {
      const nullValue = record['nullValue'];
      if (nullValue !== 'NULL_VALUE' && nullValue !== 0 && nullValue !== '0') {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Protobuf JSON Value has an invalid null variant');
      }
      return null;
    }
    if ('numberValue' in record) {
      const number = record['numberValue'];
      if (typeof number !== 'number' || !Number.isFinite(number)) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Protobuf JSON Value has an invalid number variant');
      }
      return number;
    }
    if ('stringValue' in record) return record['stringValue'];
    if ('boolValue' in record) return record['boolValue'];
    if ('structValue' in record) return jsonValue(record['structValue'], 'struct');
    if ('listValue' in record) return jsonValue(record['listValue'], 'list');
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Protobuf JSON Value has no selected variant');
  }
  if (kind === 'struct') {
    const fields = record['fields'] ?? {};
    if (typeof fields !== 'object' || fields === null || Array.isArray(fields)) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Protobuf JSON Struct fields are invalid');
    }
    return Object.fromEntries(
      Object.entries(fields as Record<string, unknown>).map(([key, item]) => [key, jsonValue(item, 'value')]),
    );
  }
  const values = record['values'] ?? [];
  if (!Array.isArray(values)) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Protobuf JSON ListValue values are invalid');
  }
  return values.map((item) => jsonValue(item, 'value'));
}

function normalizeWellKnown(type: protobuf.Type, value: unknown): unknown {
  const name = wellKnownType(type);
  if (name === 'Struct') return JSON.stringify(jsonValue(value, 'struct'));
  if (name === 'Value') return JSON.stringify(jsonValue(value, 'value'));
  if (name === 'ListValue') return JSON.stringify(jsonValue(value, 'list'));
  if (name === 'Timestamp' || name === 'Duration') {
    if (typeof value !== 'object' || value === null || Array.isArray(value)) return value;
    const record = value as Record<string, unknown>;
    const seconds = BigInt(String(record['seconds'] ?? 0));
    const nanos = BigInt(Number(record['nanos'] ?? 0));
    if (name === 'Timestamp') {
      if (
        seconds < -62_135_596_800n ||
        seconds > 253_402_300_799n ||
        nanos < 0n ||
        nanos > 999_999_999n ||
        nanos % 1_000n !== 0n
      ) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Protobuf Timestamp is outside its valid range');
      }
    } else if (
      seconds < -315_576_000_000n ||
      seconds > 315_576_000_000n ||
      nanos < -999_999_999n ||
      nanos > 999_999_999n ||
      nanos % 1_000n !== 0n ||
      (seconds > 0n && nanos < 0n) ||
      (seconds < 0n && nanos > 0n) ||
      (seconds === 315_576_000_000n && nanos > 0n) ||
      (seconds === -315_576_000_000n && nanos < 0n)
    ) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Protobuf Duration is outside its valid range');
    }
    const micros = seconds * 1_000_000n + nanos / 1_000n;
    return micros;
  }
  if (name?.endsWith('Value')) {
    if (typeof value !== 'object' || value === null || Array.isArray(value)) return value;
    const record = value as Record<string, unknown>;
    if (record['value'] !== undefined) return record['value'];
    const valueField = type.fields['value'];
    if (!valueField) return null;
    const fallback = defaultValue(valueField);
    return valueField.bytes && Array.isArray(fallback) ? Uint8Array.from(fallback) : fallback;
  }
  if (name === 'NullValue') return 'NULL_VALUE';
  return undefined;
}

function normalizedMapKey(key: string, field: MapField): unknown {
  if (field.keyType === 'bool') return key === 'true';
  if (
    field.keyType === 'int64' ||
    field.keyType === 'uint64' ||
    field.keyType === 'sint64' ||
    field.keyType === 'fixed64' ||
    field.keyType === 'sfixed64'
  )
    return BigInt(key);
  if (field.keyType === 'string') return key;
  const numeric = Number(key);
  if (!Number.isFinite(numeric)) {
    throw new TableflowError('KAFKA_RECORD_INVALID', `Protobuf map key '${key}' is invalid`);
  }
  return numeric;
}

function normalizeMessage(type: protobuf.Type, value: unknown): Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new TableflowError(
      'KAFKA_RECORD_INVALID',
      `Protobuf message '${type.fullName}' did not decode to an object`,
    );
  }
  const special = normalizeWellKnown(type, value);
  if (special !== undefined) return special as Record<string, unknown>;

  const input = value as Record<string, unknown>;
  const output: Record<string, unknown> = {};
  for (const field of type.fieldsArray) {
    let fieldValue = getRecordValue(input, field.name);
    if (field.map) {
      if (fieldValue === undefined || fieldValue === null) fieldValue = {};
      if (typeof fieldValue !== 'object' || Array.isArray(fieldValue)) {
        throw new TableflowError('KAFKA_RECORD_INVALID', `Protobuf map field '${field.name}' is invalid`);
      }
      const mapField = field as unknown as MapField;
      const entries = Object.entries(fieldValue as Record<string, unknown>).map(
        ([key, item]) => [normalizedMapKey(key, mapField), normalizeFieldValue(mapField, item)] as const,
      );
      setRecordValue(output, field.name, new Map(entries));
    } else if (field.repeated) {
      if (fieldValue === undefined || fieldValue === null) fieldValue = [];
      if (!Array.isArray(fieldValue)) {
        throw new TableflowError(
          'KAFKA_RECORD_INVALID',
          `Protobuf repeated field '${field.name}' is invalid`,
        );
      }
      setRecordValue(
        output,
        field.name,
        fieldValue.map((item) => normalizeFieldValue(field, item)),
      );
    } else {
      if (fieldValue === undefined) {
        if (field.required) {
          throw new TableflowError(
            'KAFKA_RECORD_INVALID',
            `Required Protobuf field '${field.name}' is missing`,
          );
        }
        fieldValue = field.hasPresence ? null : defaultValue(field);
      }
      setRecordValue(output, field.name, fieldValue === null ? null : normalizeFieldValue(field, fieldValue));
    }
  }
  return output;
}

function normalizeFieldValue(field: FieldBase, value: unknown): unknown {
  if (value === null || value === undefined) return value ?? null;
  const resolved = field.resolvedType;
  if (resolved instanceof protobuf.Enum) return enumName(field, value);
  if (resolved instanceof protobuf.Type) {
    const special = normalizeWellKnown(resolved, value);
    return special === undefined ? normalizeMessage(resolved, value) : special;
  }
  if (field.type === 'uint64' || field.type === 'fixed64') return String(value);
  if (field.long) return BigInt(String(value));
  return value;
}

export function decodeConfluentProtobuf(
  input: Uint8Array,
  schema: CompiledProtobufSchema,
  framed: boolean,
): DecodedProtobufRecord {
  const { messageType, payload } = selectProtobufMessage(input, schema, framed);

  try {
    const decoded = messageType.decode(payload);
    const value = messageType.toObject(decoded, {
      longs: BigInt,
      enums: String,
      bytes: Uint8Array,
      arrays: true,
      objects: true,
      oneofs: true,
    });
    return {
      ...describeProtobufMessage(messageType),
      value: normalizeMessage(messageType, value),
    };
  } catch (cause) {
    if (cause instanceof TableflowError) throw cause;
    throw new TableflowError(
      'KAFKA_RECORD_INVALID',
      `Kafka bytes are not a valid Protobuf '${messageType.fullName}' message`,
      { cause: cause instanceof Error ? cause : undefined },
    );
  }
}
