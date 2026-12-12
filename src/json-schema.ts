import { Buffer } from 'node:buffer';
import type { FieldDefinition, TypeDefinition } from 'iceberg-typescript';
import { TableflowError } from './errors.js';

interface JsonType {
  type: TypeDefinition;
  nullable: boolean;
}

function object(value: unknown, label: string): Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new TableflowError('SCHEMA_UNSUPPORTED', `${label} must be a JSON object`);
  }
  return value as Record<string, unknown>;
}

function connectParameters(schema: Record<string, unknown>): Record<string, unknown> {
  const parameters = schema['connect.parameters'];
  return typeof parameters === 'object' && parameters !== null && !Array.isArray(parameters)
    ? parameters as Record<string, unknown>
    : {};
}

function jsonType(input: unknown): JsonType {
  const schema = typeof input === 'string' ? { type: input } : object(input, 'JSON Schema type');
  if (schema['$ref'] !== undefined) {
    throw new TableflowError('SCHEMA_UNSUPPORTED', 'JSON Schema references are not supported in this materializer slice');
  }
  if (schema['oneOf'] !== undefined || schema['anyOf'] !== undefined ||
    schema['allOf'] !== undefined || schema['if'] !== undefined ||
    schema['then'] !== undefined || schema['else'] !== undefined) {
    throw new TableflowError('SCHEMA_UNSUPPORTED', 'Conditional and multi-branch JSON schemas are not supported');
  }

  let type = schema['type'];
  let nullable = schema['nullable'] === true;
  if (Array.isArray(type)) {
    const branches = type.filter((branch) => branch !== 'null');
    nullable ||= branches.length !== type.length;
    if (branches.length !== 1) {
      throw new TableflowError('SCHEMA_UNSUPPORTED', 'JSON type unions must have one data type and may include null');
    }
    type = branches[0];
  }
  if (type === undefined && schema['properties'] !== undefined) type = 'object';

  const connectType = schema['connect.type'];
  const title = typeof schema['title'] === 'string' ? schema['title'] : '';
  const format = typeof schema['format'] === 'string' ? schema['format'] : '';
  const parameters = connectParameters(schema);
  if (title.endsWith('.Date') || format === 'date') return { type: 'date', nullable };
  if (title.endsWith('.Time') || schema['flink.type'] === 'time') {
    return { type: 'time', nullable };
  }
  if (title.endsWith('.Timestamp') || schema['flink.type'] === 'timestamp' ||
    format === 'date-time') {
    return { type: schema['flink.type'] === 'timestamp' ? 'timestamp' : 'timestamptz', nullable };
  }
  if (title.endsWith('.Decimal')) {
    const precision = Number(parameters['precision'] ?? 38);
    const scale = Number(parameters['scale'] ?? 0);
    if (!Number.isInteger(precision) || precision < 1 || precision > 38 ||
      !Number.isInteger(scale) || scale < 0 || scale > precision) {
      throw new TableflowError('SCHEMA_UNSUPPORTED', 'JSON decimal precision and scale must fit Iceberg');
    }
    return { type: `decimal(${precision},${scale})`, nullable };
  }
  if (connectType === 'int8' || connectType === 'int16' || connectType === 'int32') {
    return { type: 'int', nullable };
  }
  if (connectType === 'int64') return { type: 'long', nullable };
  if (connectType === 'float32') return { type: 'float', nullable };
  if (connectType === 'float64') return { type: 'double', nullable };
  if (connectType === 'bytes') return { type: 'binary', nullable };

  if (type === undefined && Array.isArray(schema['enum']) && schema['enum'].every(
    (value) => typeof value === 'string',
  )) {
    return { type: 'string', nullable };
  }
  switch (type) {
    case 'boolean':
      return { type: 'boolean', nullable };
    case 'integer':
      return { type: 'long', nullable };
    case 'number':
      return { type: 'double', nullable };
    case 'string':
      return { type: 'string', nullable };
    case 'array': {
      const item = jsonType(schema['items']);
      return {
        type: { type: 'list', element: item.type, elementRequired: !item.nullable },
        nullable,
      };
    }
    case 'object': {
      if (schema['properties'] !== undefined) {
        return { type: { type: 'struct', fields: jsonSchemaFieldDefinitions(schema) }, nullable };
      }
      const additional = schema['additionalProperties'];
      if (additional === undefined || additional === false || additional === true) {
        throw new TableflowError('SCHEMA_UNSUPPORTED', 'JSON object schemas need properties or a typed additionalProperties value');
      }
      const value = jsonType(additional);
      return {
        type: { type: 'map', key: 'string', value: value.type, valueRequired: !value.nullable },
        nullable,
      };
    }
    default:
      throw new TableflowError('SCHEMA_UNSUPPORTED', `JSON Schema type '${String(type)}' is not supported`);
  }
}

export function jsonSchemaFieldDefinitions(input: unknown): FieldDefinition[] {
  const schema = object(input, 'JSON object schema');
  const properties = object(schema['properties'], 'JSON Schema properties');
  const required = new Set(Array.isArray(schema['required'])
    ? schema['required'].filter((name): name is string => typeof name === 'string')
    : []);
  const names = Object.keys(properties).sort((left, right) => {
    const leftIndex = Number(object(properties[left], `Property ${left}`)['connect.index'] ?? Infinity);
    const rightIndex = Number(object(properties[right], `Property ${right}`)['connect.index'] ?? Infinity);
    return leftIndex - rightIndex || left.localeCompare(right);
  });
  return names.map((name): FieldDefinition => {
    const property = object(properties[name], `Property ${name}`);
    const mapped = jsonType(property);
    return {
      name,
      type: mapped.type,
      required: required.has(name) && !mapped.nullable,
      ...(typeof property['description'] === 'string' && { doc: property['description'] }),
    };
  });
}

export function normalizeJsonValue(value: unknown, input: unknown): unknown {
  if (value === null || value === undefined) return value ?? null;
  const schema = typeof input === 'string' ? { type: input } : object(input, 'JSON Schema type');
  let type = schema['type'];
  if (Array.isArray(type)) {
    const branches = type.filter((branch) => branch !== 'null');
    if (branches.length !== 1) return value;
    type = branches[0];
  }
  if (type === undefined && schema['properties'] !== undefined) type = 'object';
  const title = typeof schema['title'] === 'string' ? schema['title'] : '';
  const format = typeof schema['format'] === 'string' ? schema['format'] : '';
  const connectType = schema['connect.type'];
  if (title.endsWith('.Decimal')) {
    const scale = Number(connectParameters(schema)['scale'] ?? 0);
    if (typeof value === 'number' ||
      (typeof value === 'string' && /^-?\d+(\.\d+)?$/u.test(value))) {
      return String(value);
    }
    const bytes = typeof value === 'string'
      ? Buffer.from(value, 'base64')
      : value instanceof Uint8Array
        ? value
        : undefined;
    if (!bytes) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'JSON decimal value must be numeric or encoded bytes');
    }
    let integer = 0n;
    for (const byte of bytes) integer = (integer << 8n) | BigInt(byte);
    if (bytes.byteLength > 0 && (bytes[0]! & 0x80) !== 0) {
      integer -= 1n << BigInt(bytes.byteLength * 8);
    }
    const negative = integer < 0n;
    const digits = (negative ? -integer : integer).toString().padStart(scale + 1, '0');
    const decimal = scale === 0 ? digits : `${digits.slice(0, -scale)}.${digits.slice(-scale)}`;
    return negative ? `-${decimal}` : decimal;
  }
  if (connectType === 'bytes' && typeof value === 'string') {
    return Buffer.from(value, 'base64');
  }
  if (format === 'date-time' && typeof value === 'string') {
    const millis = Date.parse(value);
    if (!Number.isFinite(millis)) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'JSON date-time value is invalid');
    }
    return BigInt(millis) * 1_000n;
  }
  const precision = Number(schema['flink.precision'] ?? 3);
  const timestampMultiplier = precision <= 3 ? 1_000n : 1n;
  if ((title.endsWith('.Time') || title.endsWith('.Timestamp') ||
    schema['flink.type'] === 'time' || schema['flink.type'] === 'timestamp') &&
    (typeof value === 'number' || typeof value === 'bigint')) {
    return BigInt(value) * timestampMultiplier;
  }
  if (type === 'object' && typeof value === 'object' && value !== null && !Array.isArray(value)) {
    const row = value as Record<string, unknown>;
    const properties = schema['properties'];
    if (typeof properties === 'object' && properties !== null && !Array.isArray(properties)) {
      const output: Record<string, unknown> = {};
      for (const [name, child] of Object.entries(properties)) {
        output[name] = normalizeJsonValue(row[name], child);
      }
      return output;
    }
    const additional = schema['additionalProperties'];
    if (additional && typeof additional === 'object' && !Array.isArray(additional)) {
      return Object.fromEntries(Object.entries(row).map(([name, item]) =>
        [name, normalizeJsonValue(item, additional)]));
    }
  }
  if (type === 'array' && Array.isArray(value)) {
    return value.map((item) => normalizeJsonValue(item, schema['items']));
  }
  return value;
}

export function normalizeJsonRecord(
  value: unknown,
  schema: Record<string, unknown>,
): Record<string, unknown> {
  const normalized = normalizeJsonValue(value, schema);
  if (typeof normalized !== 'object' || normalized === null || Array.isArray(normalized)) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'JSON value must decode to an object');
  }
  return normalized as Record<string, unknown>;
}

function evolutionType(input: unknown): unknown {
  const schema = typeof input === 'string' ? { type: input } : object(input, 'JSON Schema type');
  let type = schema['type'];
  let nullable = schema['nullable'] === true;
  if (Array.isArray(type)) {
    const branches = type.filter((branch) => branch !== 'null');
    nullable ||= branches.length !== type.length;
    if (branches.length !== 1) return type;
    type = branches[0];
  }
  if (type === undefined && schema['properties'] !== undefined) type = 'object';
  let result: unknown = type;
  if (type === 'object' && schema['properties'] !== undefined) {
    const properties = object(schema['properties'], 'JSON Schema properties');
    const required = new Set(Array.isArray(schema['required']) ? schema['required'] : []);
    result = {
      type: 'record',
      fields: Object.entries(properties).map(([name, property]) => {
        const child = object(property, `Property ${name}`);
        const childType = evolutionType(child);
        const childNullable = Array.isArray(childType) && childType.includes('null');
        const optional = !required.has(name) || childNullable || child['nullable'] === true;
        const normalizedType = childNullable
          ? childType.find((branch) => branch !== 'null')
          : childType;
        return {
          name,
          type: optional ? ['null', normalizedType] : normalizedType,
          ...(optional && { default: null }),
        };
      }),
    };
  } else if (type === 'array') {
    result = { type: 'array', items: evolutionType(schema['items']) };
  } else if (type === 'object' && typeof schema['additionalProperties'] === 'object') {
    result = { type: 'map', values: evolutionType(schema['additionalProperties']) };
  }
  return nullable ? ['null', result] : result;
}

export function jsonSchemaForEvolution(schema: Record<string, unknown>): Record<string, unknown> {
  const normalized = evolutionType(schema);
  const root = typeof normalized === 'object' && normalized !== null
    ? normalized as Record<string, unknown>
    : undefined;
  if (root?.['type'] !== 'record') {
    throw new TableflowError('SCHEMA_UNSUPPORTED', 'JSON value schema root must be an object');
  }
  return root;
}
