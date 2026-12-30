import { defineSchema } from 'iceberg-typescript';
import type { FieldDefinition, TypeDefinition } from 'iceberg-typescript';
import type { IcebergType, Schema } from '../schema/schema-types.js';
import { TableflowError } from '../errors.js';

export interface DeltaSchemaField {
  name: string;
  type: string | Record<string, unknown>;
  nullable: boolean;
  metadata: Record<string, unknown>;
}

export interface DeltaSchema {
  type: 'struct';
  fields: DeltaSchemaField[];
}

function invalidSchema(message: string): TableflowError {
  return new TableflowError('SCHEMA_UNSUPPORTED', message);
}

function primitiveToDelta(type: string): string {
  if (type.startsWith('decimal(')) return deltaDecimalType(type);
  if (type.startsWith('fixed[')) return 'binary';
  switch (type) {
    case 'boolean':
      return 'boolean';
    case 'int':
      return 'integer';
    case 'long':
    case 'time':
    case 'timestamp_ns':
    case 'timestamptz_ns':
      return 'long';
    case 'float':
      return 'float';
    case 'double':
      return 'double';
    case 'date':
      return 'date';
    case 'timestamp':
      return 'timestamp_ntz';
    case 'timestamptz':
      return 'timestamp';
    case 'string':
    case 'uuid':
    case 'unknown':
      return 'string';
    case 'binary':
      return 'binary';
    default:
      throw invalidSchema(`Iceberg type '${type}' cannot be represented in a Delta schema`);
  }
}

function typeToDelta(type: IcebergType): string | Record<string, unknown> {
  if (typeof type === 'string') return primitiveToDelta(type);
  switch (type.type) {
    case 'struct':
      return {
        type: 'struct',
        fields: type.fields.map(fieldToDelta),
      };
    case 'list':
      return {
        type: 'array',
        elementType: typeToDelta(type.element),
        containsNull: !type['element-required'],
      };
    case 'map':
      return {
        type: 'map',
        keyType: typeToDelta(type.key),
        valueType: typeToDelta(type.value),
        valueContainsNull: !type['value-required'],
      };
  }
}

function fieldToDelta(field: Schema['fields'][number]): DeltaSchemaField {
  return {
    name: field.name,
    type: typeToDelta(field.type),
    nullable: !field.required,
    metadata: { 'tableflow.iceberg.field.id': field.id },
  };
}

export function deltaSchemaFromIceberg(schema: Schema): DeltaSchema {
  return {
    type: 'struct',
    fields: schema.fields.map(fieldToDelta),
  };
}

function object(value: unknown): Record<string, unknown> | undefined {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return undefined;
  return value as Record<string, unknown>;
}

function requiredBoolean(value: Record<string, unknown>, name: string): boolean {
  if (typeof value[name] !== 'boolean') {
    throw invalidSchema(`Delta schema property '${name}' must be a boolean`);
  }
  return value[name] as boolean;
}

function deltaDecimalType(value: string): string {
  const match = /^decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)$/iu.exec(value);
  if (!match) throw invalidSchema(`Delta decimal type '${value}' is invalid`);
  const precision = Number(match[1]);
  const scale = Number(match[2]);
  if (
    !Number.isSafeInteger(precision) ||
    precision < 1 ||
    precision > 38 ||
    !Number.isSafeInteger(scale) ||
    scale < 0 ||
    scale > precision
  ) {
    throw invalidSchema(`Delta decimal type '${value}' is outside the supported precision and scale range`);
  }
  return `decimal(${precision},${scale})`;
}

function deltaTypeShape(value: unknown): unknown {
  if (typeof value === 'string') {
    const type = deltaTypeToIceberg(value);
    return typeof type === 'string' && type.startsWith('decimal(') ? type : value;
  }
  const type = object(value);
  if (!type) throw invalidSchema('Delta field type must be a string or object');
  if (type['type'] === 'struct' && Array.isArray(type['fields'])) {
    return {
      type: 'struct',
      fields: type['fields'].map(deltaFieldShape).sort((left, right) => left.name.localeCompare(right.name)),
    };
  }
  if (type['type'] === 'array') {
    return {
      type: 'array',
      elementType: deltaTypeShape(type['elementType']),
      containsNull: requiredBoolean(type, 'containsNull'),
    };
  }
  if (type['type'] === 'map') {
    return {
      type: 'map',
      keyType: deltaTypeShape(type['keyType']),
      valueType: deltaTypeShape(type['valueType']),
      valueContainsNull: requiredBoolean(type, 'valueContainsNull'),
    };
  }
  deltaTypeToIceberg(value);
  return value;
}

function deltaFieldShape(value: unknown): { name: string; nullable: boolean; type: unknown } {
  const field = object(value);
  if (!field || typeof field['name'] !== 'string') {
    throw invalidSchema('Delta struct has an invalid field');
  }
  return {
    name: field['name'],
    nullable: requiredBoolean(field, 'nullable'),
    type: deltaTypeShape(field['type']),
  };
}

function deltaSchemaShape(value: unknown): string {
  const schema = object(value);
  if (schema?.['type'] !== 'struct' || !Array.isArray(schema['fields'])) {
    throw invalidSchema('Delta schemaString must describe a struct');
  }
  const fields = schema['fields']
    .map(deltaFieldShape)
    .sort((left, right) => left.name.localeCompare(right.name));
  return JSON.stringify({ type: 'struct', fields });
}

function deltaTypeToIceberg(value: unknown): TypeDefinition {
  if (typeof value === 'string') {
    switch (value) {
      case 'boolean':
        return 'boolean';
      case 'integer':
        return 'int';
      case 'long':
        return 'long';
      case 'float':
        return 'float';
      case 'double':
        return 'double';
      case 'date':
        return 'date';
      case 'timestamp':
        return 'timestamptz';
      case 'timestamp_ntz':
        return 'timestamp';
      case 'string':
        return 'string';
      case 'binary':
        return 'binary';
      default:
        if (/^decimal\(/iu.test(value)) return deltaDecimalType(value) as TypeDefinition;
        throw invalidSchema(`Delta type '${value}' is not supported by this materializer`);
    }
  }
  const record = object(value);
  if (!record) throw invalidSchema('Delta field type must be a string or object');
  if (record['type'] === 'struct' && Array.isArray(record['fields'])) {
    return {
      type: 'struct',
      fields: record['fields'].map((raw): FieldDefinition => {
        const field = object(raw);
        if (!field || typeof field['name'] !== 'string') {
          throw invalidSchema('Delta struct has an invalid field');
        }
        return {
          name: field['name'],
          type: deltaTypeToIceberg(field['type']),
          required: !requiredBoolean(field, 'nullable'),
        };
      }),
    };
  }
  if (record['type'] === 'array') {
    return {
      type: 'list',
      element: deltaTypeToIceberg(record['elementType']),
      elementRequired: !requiredBoolean(record, 'containsNull'),
    };
  }
  if (record['type'] === 'map') {
    return {
      type: 'map',
      key: deltaTypeToIceberg(record['keyType']),
      value: deltaTypeToIceberg(record['valueType']),
      valueRequired: !requiredBoolean(record, 'valueContainsNull'),
    };
  }
  throw invalidSchema(`Delta complex type '${String(record['type'])}' is not supported by this materializer`);
}

function parseStoredIcebergSchema(value: unknown): Schema | undefined {
  if (typeof value !== 'string') return undefined;
  let parsed: unknown;
  try {
    parsed = JSON.parse(value) as unknown;
  } catch {
    return undefined;
  }
  const record = object(parsed);
  if (
    !record ||
    !Array.isArray(record['fields']) ||
    !record['fields'].every((field) => {
      const item = object(field);
      return (
        item &&
        typeof item['name'] === 'string' &&
        Number.isInteger(item['id']) &&
        typeof item['required'] === 'boolean' &&
        item['type'] !== undefined
      );
    })
  )
    return undefined;
  return parsed as Schema;
}

export function icebergSchemaFromDelta(schemaString: string, storedIcebergSchema?: string): Schema {
  const stored = parseStoredIcebergSchema(storedIcebergSchema);
  let parsed: unknown;
  try {
    parsed = JSON.parse(schemaString) as unknown;
  } catch (cause) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta schemaString is invalid JSON', { cause });
  }
  const schema = object(parsed);
  if (schema?.['type'] !== 'struct' || !Array.isArray(schema['fields'])) {
    throw invalidSchema('Delta schemaString must describe a struct');
  }
  if (stored) {
    const expected = deltaSchemaFromIceberg(stored);
    if (deltaSchemaShape(schema) !== deltaSchemaShape(expected)) {
      throw new TableflowError(
        'SCHEMA_EVOLUTION_REQUIRED',
        'Delta schemaString no longer matches the stored Tableflow Iceberg schema',
      );
    }
    return stored;
  }
  const definitions = schema['fields'].map((raw): FieldDefinition => {
    const field = object(raw);
    if (!field || typeof field['name'] !== 'string') {
      throw invalidSchema('Delta schemaString contains an invalid field');
    }
    return {
      name: field['name'],
      type: deltaTypeToIceberg(field['type']),
      required: !requiredBoolean(field, 'nullable'),
    };
  });
  return defineSchema(definitions);
}

function typeShape(type: IcebergType): unknown {
  if (typeof type === 'string') return type;
  if (type.type === 'struct') {
    return {
      type: 'struct',
      fields: type.fields
        .map((field) => ({
          name: field.name,
          type: typeShape(field.type),
        }))
        .sort((left, right) => left.name.localeCompare(right.name)),
    };
  }
  if (type.type === 'list') {
    return {
      type: 'list',
      element: typeShape(type.element),
    };
  }
  return {
    type: 'map',
    key: typeShape(type.key),
    value: typeShape(type.value),
  };
}

function mergeTypeByName(existing: IcebergType, incoming: IcebergType, path: string): IcebergType {
  if (typeof existing === 'string' || typeof incoming === 'string') {
    if (existing !== incoming) {
      throw new TableflowError('SCHEMA_EVOLUTION_REQUIRED', `Delta type for '${path}' changed`);
    }
    return existing;
  }
  if (existing.type !== incoming.type) {
    throw new TableflowError('SCHEMA_EVOLUTION_REQUIRED', `Delta type for '${path}' changed`);
  }
  if (existing.type === 'struct' && incoming.type === 'struct') {
    const nextFields = new Map(incoming.fields.map((field) => [field.name, field]));
    if (existing.fields.length !== incoming.fields.length) {
      throw new TableflowError('SCHEMA_EVOLUTION_REQUIRED', `Nested Delta structure at '${path}' changed`);
    }
    return {
      type: 'struct',
      fields: existing.fields.map((field) => {
        const next = nextFields.get(field.name);
        if (!next) {
          throw new TableflowError(
            'SCHEMA_EVOLUTION_REQUIRED',
            `Nested Delta field '${path}.${field.name}' was dropped`,
          );
        }
        return {
          ...field,
          required: field.required && next.required,
          type: mergeTypeByName(field.type, next.type, `${path}.${field.name}`),
        };
      }),
    };
  }
  if (existing.type === 'list' && incoming.type === 'list') {
    return {
      ...existing,
      element: mergeTypeByName(existing.element, incoming.element, `${path}[]`),
      'element-required': existing['element-required'] && incoming['element-required'],
    };
  }
  if (existing.type === 'map' && incoming.type === 'map') {
    return {
      ...existing,
      key: mergeTypeByName(existing.key, incoming.key, `${path}{key}`),
      value: mergeTypeByName(existing.value, incoming.value, `${path}{value}`),
      'value-required': existing['value-required'] && incoming['value-required'],
    };
  }
  return existing;
}

function maxTypeId(type: IcebergType): number {
  if (typeof type === 'string') return 0;
  if (type.type === 'struct') {
    return type.fields.reduce((maximum, field) => Math.max(maximum, field.id, maxTypeId(field.type)), 0);
  }
  if (type.type === 'list') {
    return Math.max(type['element-id'], maxTypeId(type.element));
  }
  return Math.max(type['key-id'], type['value-id'], maxTypeId(type.key), maxTypeId(type.value));
}

function assignFreshIds(type: IcebergType, nextId: { value: number }): IcebergType {
  if (typeof type === 'string') return type;
  if (type.type === 'struct') {
    return {
      type: 'struct',
      fields: type.fields.map((field) => ({
        ...field,
        id: nextId.value++,
        type: assignFreshIds(field.type, nextId),
      })),
    };
  }
  if (type.type === 'list') {
    return {
      type: 'list',
      'element-id': nextId.value++,
      element: assignFreshIds(type.element, nextId),
      'element-required': type['element-required'],
    };
  }
  return {
    type: 'map',
    'key-id': nextId.value++,
    key: assignFreshIds(type.key, nextId),
    'value-id': nextId.value++,
    value: assignFreshIds(type.value, nextId),
    'value-required': type['value-required'],
  };
}

export function unionIcebergSchemasByName(existing: Schema, incoming: Schema): Schema {
  const existingByName = new Map(existing.fields.map((field) => [field.name, field]));
  const incomingByName = new Map(incoming.fields.map((field) => [field.name, field]));
  for (const oldField of existing.fields) {
    const nextField = incomingByName.get(oldField.name);
    if (!nextField) {
      throw new TableflowError('SCHEMA_EVOLUTION_REQUIRED', `Delta schema drops '${oldField.name}'`);
    }
    if (JSON.stringify(typeShape(oldField.type)) !== JSON.stringify(typeShape(nextField.type))) {
      throw new TableflowError('SCHEMA_EVOLUTION_REQUIRED', `Delta type for '${oldField.name}' changed`);
    }
  }
  const nextId = {
    value: Math.max(
      existing.fields.reduce((maximum, field) => Math.max(maximum, field.id, maxTypeId(field.type)), 0) + 1,
      1,
    ),
  };
  const fields = existing.fields.map((field) => {
    const nextField = incomingByName.get(field.name)!;
    return {
      ...field,
      required: field.required && nextField.required,
      type: mergeTypeByName(field.type, nextField.type, field.name),
    };
  });
  for (const field of incoming.fields) {
    if (existingByName.has(field.name)) continue;
    if (field.required) {
      throw new TableflowError(
        'SCHEMA_EVOLUTION_REQUIRED',
        `New Delta column '${field.name}' must be nullable`,
      );
    }
    fields.push({
      ...field,
      id: nextId.value++,
      type: assignFreshIds(field.type, nextId),
    });
  }
  return { ...existing, fields };
}

export function deltaSchemaMetadata(schema: Schema): Record<string, string> {
  return { 'tableflow.iceberg.schema': JSON.stringify(schema) };
}
