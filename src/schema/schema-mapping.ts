import type { FieldDefinition } from 'iceberg-typescript';
import type { Schema } from './schema-types.js';
import { avroFieldsForRecord, icebergSchemaFromFields } from './avro-schema.js';
import { TableflowError } from '../errors.js';
import { jsonSchemaFieldDefinitions } from './json-schema.js';

export type SupportedSchemaFormat = 'AVRO' | 'JSON' | 'PROTOBUF';

export interface SourceSchema {
  format: SupportedSchemaFormat;
  schema: Record<string, unknown>;
  fields?: readonly FieldDefinition[];
}

function fieldsForSchema(input: SourceSchema | undefined, label: 'key' | 'value'): FieldDefinition[] {
  if (!input) return [];
  if (input.format === 'PROTOBUF') {
    if (!input.fields) {
      throw new TableflowError('SCHEMA_UNSUPPORTED', `Protobuf ${label} schema has no reflected fields`);
    }
    return [...input.fields];
  }
  if (input.format === 'AVRO') {
    if (input.schema['type'] !== 'record') {
      if (label === 'value') {
        throw new TableflowError('SCHEMA_UNSUPPORTED', 'Avro value schema root must be a record');
      }
      return [];
    }
    return avroFieldsForRecord(input.schema);
  }
  if (input.schema['type'] !== 'object' && input.schema['properties'] === undefined) {
    if (label === 'value') {
      throw new TableflowError('SCHEMA_UNSUPPORTED', 'JSON value schema root must be an object');
    }
    return [];
  }
  return jsonSchemaFieldDefinitions(input.schema);
}

export function icebergSchemaForSources(
  key: SourceSchema | undefined,
  value: SourceSchema,
  metadataNames: readonly [string, string, string, string, string],
  keyFieldsMayBeMissing = false,
): Schema {
  const keyFields = fieldsForSchema(key, 'key');
  return icebergSchemaFromFields(
    keyFieldsMayBeMissing ? keyFields.map((field) => ({ ...field, required: false })) : keyFields,
    fieldsForSchema(value, 'value'),
    metadataNames,
    true,
  );
}
