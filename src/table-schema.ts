import { canonicalPrimitiveType, type IcebergType, type Schema } from './schema-types.js';

function projectType(type: IcebergType): unknown {
  if (typeof type === 'string') return canonicalPrimitiveType(type);
  if (type.type === 'struct') {
    return {
      type: 'struct',
      fields: type.fields
        .map((field) => ({
          name: field.name,
          required: field.required,
          type: projectType(field.type),
        }))
        .sort((left, right) => left.name.localeCompare(right.name)),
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

export function sameSchema(left: Schema, right: Schema): boolean {
  if (left === right) return true;
  const project = (schema: Schema) =>
    schema.fields
      .map((field) => ({
        name: field.name,
        required: field.required,
        type: projectType(field.type),
      }))
      .sort((a, b) => a.name.localeCompare(b.name));
  return JSON.stringify(project(left)) === JSON.stringify(project(right));
}

function typeAllowsHistoricalProjection(tableType: IcebergType, recordType: IcebergType): boolean {
  if (typeof tableType === 'string' || typeof recordType === 'string') {
    return (
      typeof tableType === 'string' &&
      typeof recordType === 'string' &&
      canonicalPrimitiveType(tableType) === canonicalPrimitiveType(recordType)
    );
  }
  if (tableType.type !== recordType.type) return false;
  if (tableType.type === 'struct' && recordType.type === 'struct') {
    return schemaAllowsHistoricalProjection(tableType, recordType);
  }
  if (tableType.type === 'list' && recordType.type === 'list') {
    return (
      (!tableType['element-required'] || recordType['element-required']) &&
      typeAllowsHistoricalProjection(tableType.element, recordType.element)
    );
  }
  if (tableType.type === 'map' && recordType.type === 'map') {
    return (
      (!tableType['value-required'] || recordType['value-required']) &&
      typeAllowsHistoricalProjection(tableType.key, recordType.key) &&
      typeAllowsHistoricalProjection(tableType.value, recordType.value)
    );
  }
  return false;
}

export function schemaAllowsHistoricalProjection(
  tableSchema: Pick<Schema, 'fields'>,
  recordSchema: Pick<Schema, 'fields'>,
): boolean {
  const recordFields = new Map(recordSchema.fields.map((field) => [field.name, field]));
  for (const tableField of tableSchema.fields) {
    const recordField = recordFields.get(tableField.name);
    if (!recordField) {
      if (tableField.required) return false;
      continue;
    }
    if (
      (tableField.required && !recordField.required) ||
      !typeAllowsHistoricalProjection(tableField.type, recordField.type)
    ) {
      return false;
    }
    recordFields.delete(tableField.name);
  }
  return recordFields.size === 0;
}

function typeRetainedInLatest(tableType: IcebergType, latestType: IcebergType): boolean {
  if (typeof tableType === 'string' || typeof latestType === 'string') {
    return (
      typeof tableType === 'string' &&
      typeof latestType === 'string' &&
      canonicalPrimitiveType(tableType) === canonicalPrimitiveType(latestType)
    );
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
    return (
      typeRetainedInLatest(tableType.key, latestType.key) &&
      typeRetainedInLatest(tableType.value, latestType.value)
    );
  }
  return false;
}

export function schemaFieldsRetainedInLatest(tableSchema: Schema, latestSchema: Schema): boolean {
  const latestFields = new Map(latestSchema.fields.map((field) => [field.name, field]));
  return tableSchema.fields.every((field) => {
    const latestField = latestFields.get(field.name);
    return latestField !== undefined && typeRetainedInLatest(field.type, latestField.type);
  });
}

export function metadataNames(scheme: 'PORTABLE' | 'DEFAULT'): [string, string, string, string, string] {
  const prefix = scheme === 'PORTABLE' ? 'cflt_metadata_' : '$$';
  return [
    `${prefix}topic`,
    `${prefix}partition`,
    `${prefix}offset`,
    `${prefix}timestamp`,
    scheme === 'PORTABLE' ? 'cflt_metadata_leader_epoch' : '$$leader-epoch',
  ];
}
