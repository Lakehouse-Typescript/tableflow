import { defineSchema } from 'iceberg-typescript';
import type { FieldDefinition } from 'iceberg-typescript';
import { TableflowError } from '../errors.js';
import type { IcebergType, Schema } from '../schema/schema-types.js';

function object(value: unknown): Record<string, unknown> | undefined {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return undefined;
  return value as Record<string, unknown>;
}

function mapObject(value: unknown): Record<string, unknown> | undefined {
  if (value instanceof Map) {
    const entries = [...value.entries()];
    if (!entries.every(([key]) => typeof key === 'string')) return undefined;
    return Object.fromEntries(entries) as Record<string, unknown>;
  }
  return object(value);
}

interface ParquetNameMapping {
  names: string[];
  'field-id': number;
  fields?: ParquetNameMapping[];
}

export function parquetNameMapping(schema: Schema): ParquetNameMapping[] {
  const field = (id: number, name: string, type: IcebergType): ParquetNameMapping => {
    const result: ParquetNameMapping = { names: [name], 'field-id': id };
    if (typeof type !== 'string') {
      if (type.type === 'struct')
        result.fields = type.fields.map((item) => field(item.id, item.name, item.type));
      else if (type.type === 'list') result.fields = [field(type['element-id'], 'element', type.element)];
      else
        result.fields = [
          field(type['key-id'], 'key', type.key),
          field(type['value-id'], 'value', type.value),
        ];
    }
    return result;
  };
  return schema.fields.map((item) => field(item.id, item.name, item.type));
}

const checkpointStringMap = {
  type: 'map',
  key: 'string',
  value: 'string',
  valueRequired: false,
} as const;

export const DELTA_CHECKPOINT_SCHEMA = defineSchema([
  {
    name: 'metaData',
    required: false,
    type: {
      type: 'struct',
      fields: [
        { name: 'id', type: 'string', required: false },
        { name: 'name', type: 'string', required: false },
        { name: 'description', type: 'string', required: false },
        {
          name: 'format',
          type: {
            type: 'struct',
            fields: [
              { name: 'provider', type: 'string', required: false },
              { name: 'options', type: checkpointStringMap, required: false },
            ],
          },
          required: false,
        },
        { name: 'schemaString', type: 'string', required: false },
        {
          name: 'partitionColumns',
          type: { type: 'list', element: 'string', elementRequired: false },
          required: false,
        },
        { name: 'configuration', type: checkpointStringMap, required: false },
        { name: 'createdTime', type: 'long', required: false },
      ],
    },
  },
  {
    name: 'protocol',
    required: false,
    type: {
      type: 'struct',
      fields: [
        { name: 'minReaderVersion', type: 'int', required: false },
        { name: 'minWriterVersion', type: 'int', required: false },
        {
          name: 'readerFeatures',
          type: { type: 'list', element: 'string', elementRequired: false },
          required: false,
        },
        {
          name: 'writerFeatures',
          type: { type: 'list', element: 'string', elementRequired: false },
          required: false,
        },
      ],
    },
  },
  {
    name: 'txn',
    required: false,
    type: {
      type: 'struct',
      fields: [
        { name: 'appId', type: 'string', required: false },
        { name: 'version', type: 'long', required: false },
        { name: 'lastUpdated', type: 'long', required: false },
      ],
    },
  },
  {
    name: 'add',
    required: false,
    type: {
      type: 'struct',
      fields: [
        { name: 'path', type: 'string', required: false },
        { name: 'partitionValues', type: checkpointStringMap, required: false },
        { name: 'size', type: 'long', required: false },
        { name: 'modificationTime', type: 'long', required: false },
        { name: 'dataChange', type: 'boolean', required: false },
        { name: 'stats', type: 'string', required: false },
        { name: 'tags', type: checkpointStringMap, required: false },
      ],
    },
  },
  {
    name: 'remove',
    required: false,
    type: {
      type: 'struct',
      fields: [
        { name: 'path', type: 'string', required: false },
        { name: 'deletionTimestamp', type: 'long', required: false },
        { name: 'dataChange', type: 'boolean', required: false },
        { name: 'extendedFileMetadata', type: 'boolean', required: false },
        { name: 'partitionValues', type: checkpointStringMap, required: false },
        { name: 'size', type: 'long', required: false },
        { name: 'tags', type: checkpointStringMap, required: false },
      ],
    },
  },
  {
    name: 'checkpointMetadata',
    required: false,
    type: {
      type: 'struct',
      fields: [
        { name: 'version', type: 'long', required: false },
        { name: 'tags', type: checkpointStringMap, required: false },
      ],
    },
  },
  {
    name: 'sidecar',
    required: false,
    type: {
      type: 'struct',
      fields: [
        { name: 'path', type: 'string', required: false },
        { name: 'sizeInBytes', type: 'long', required: false },
        { name: 'modificationTime', type: 'long', required: false },
        { name: 'tags', type: checkpointStringMap, required: false },
      ],
    },
  },
] satisfies FieldDefinition[]);

export function checkpointNumber(value: unknown): number | undefined {
  if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) return value;
  if (typeof value === 'bigint' && value >= 0n && value <= BigInt(Number.MAX_SAFE_INTEGER)) {
    return Number(value);
  }
  return undefined;
}

export function checkpointSignedNumber(value: unknown): number | undefined {
  if (typeof value === 'number' && Number.isSafeInteger(value)) return value;
  if (
    typeof value === 'bigint' &&
    value >= BigInt(Number.MIN_SAFE_INTEGER) &&
    value <= BigInt(Number.MAX_SAFE_INTEGER)
  )
    return Number(value);
  return undefined;
}

export function checkpointActions(row: unknown): Record<string, unknown>[] {
  const checkpointRow = object(row);
  if (!checkpointRow) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta checkpoint row must be an object');
  }
  const checkpointMetadata = object(checkpointRow['checkpointMetadata']);
  const sidecar = object(checkpointRow['sidecar']);
  if (
    (checkpointRow['checkpointMetadata'] !== undefined &&
      checkpointRow['checkpointMetadata'] !== null &&
      !checkpointMetadata) ||
    (checkpointRow['sidecar'] !== undefined && checkpointRow['sidecar'] !== null && !sidecar)
  ) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta checkpoint has invalid V2 action fields');
  }
  if (checkpointMetadata || sidecar) {
    throw new TableflowError(
      'SCHEMA_UNSUPPORTED',
      'Delta V2 checkpoints are not supported by this reader; recovery needs a classic V1 checkpoint or matching JSON commits',
    );
  }
  const populatedActions = ['metaData', 'protocol', 'txn', 'add', 'remove'].filter(
    (key) => checkpointRow[key] !== undefined && checkpointRow[key] !== null,
  );
  if (populatedActions.length !== 1) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta checkpoint row must contain one action');
  }
  const actions: Record<string, unknown>[] = [];
  const metadataValue = checkpointRow['metaData'];
  if (metadataValue !== undefined && metadataValue !== null) {
    const metadata = object(metadataValue);
    if (!metadata)
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta checkpoint metadata must be an object');
    const format = object(metadata['format']);
    const options = mapObject(format?.['options']);
    const configuration = mapObject(metadata['configuration']);
    if (!format || !options || !configuration) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta checkpoint metadata has invalid fields');
    }
    actions.push({
      metaData: {
        ...metadata,
        format: {
          ...format,
          options,
        },
        configuration,
      },
    });
  }
  const protocolValue = checkpointRow['protocol'];
  if (protocolValue !== undefined && protocolValue !== null) {
    const protocol = object(protocolValue);
    if (!protocol)
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta checkpoint protocol must be an object');
    const normalized = { ...protocol };
    if (normalized['readerFeatures'] === null) delete normalized['readerFeatures'];
    if (normalized['writerFeatures'] === null) delete normalized['writerFeatures'];
    actions.push({ protocol: normalized });
  }
  const txnValue = checkpointRow['txn'];
  if (txnValue !== undefined && txnValue !== null) {
    const txn = object(txnValue);
    if (!txn)
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta checkpoint transaction must be an object');
    actions.push({ txn });
  }
  const addValue = checkpointRow['add'];
  if (addValue !== undefined && addValue !== null) {
    const add = object(addValue);
    if (!add)
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta checkpoint add action must be an object');
    const size = checkpointNumber(add['size']);
    const modificationTime = checkpointSignedNumber(add['modificationTime']);
    const partitionValues = mapObject(add['partitionValues']);
    const tags = add['tags'] == null ? undefined : mapObject(add['tags']);
    if (
      size === undefined ||
      modificationTime === undefined ||
      typeof add['dataChange'] !== 'boolean' ||
      !partitionValues ||
      (add['tags'] != null && !tags)
    ) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta checkpoint add action has invalid fields');
    }
    actions.push({
      add: {
        path: add['path'],
        partitionValues,
        size,
        modificationTime,
        dataChange: add['dataChange'],
        ...(typeof add['stats'] === 'string' && { stats: add['stats'] }),
        ...(tags && { tags }),
      },
    });
  }
  const removeValue = checkpointRow['remove'];
  if (removeValue !== undefined && removeValue !== null) {
    const remove = object(removeValue);
    if (!remove)
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta checkpoint remove action must be an object');
    const partitionValues =
      remove['partitionValues'] === undefined || remove['partitionValues'] === null
        ? undefined
        : mapObject(remove['partitionValues']);
    const tags = remove['tags'] == null ? undefined : mapObject(remove['tags']);
    if (remove['partitionValues'] !== undefined && remove['partitionValues'] !== null && !partitionValues) {
      throw new TableflowError(
        'KAFKA_RECORD_INVALID',
        'Delta checkpoint remove action has invalid partition values',
      );
    }
    actions.push({
      remove: { ...remove, ...(partitionValues && { partitionValues }), ...(tags && { tags }) },
    });
  }
  return actions;
}
