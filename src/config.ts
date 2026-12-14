import type { RestCatalogConnectOptions } from 'iceberg-typescript';
import type { WritableFileIO } from 'iceberg-typescript/storage';
import type { KafkaClientOptions } from 'kafka-platform/client';
import type { KafkaConsumerOptions } from 'kafka-platform/client';
import type { SchemaRegistryClientOptions } from './schema-registry-client.js';
import { TableflowError } from './errors.js';

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isNonEmptyString(value: unknown): value is string {
  return typeof value === 'string' && value.trim().length > 0;
}

export interface TableflowMaterializerConfig {
  kafka: KafkaClientOptions & {
    topic: string;
    groupId: string;
    autoOffsetReset?: 'earliest' | 'latest';
  };
  wireFormat?: {
    key?: 'AUTO' | 'CONFLUENT' | 'RAW';
    value?: 'AUTO' | 'CONFLUENT' | 'RAW';
  };
  schemaRegistry: SchemaRegistryClientOptions;
  schemaSubjects?: {
    key?: string;
    value?: string;
  };
  catalog?: {
    url: string;
    token?: string;
    oauth2?: RestCatalogConnectOptions['oauth2'];
    warehouse?: string;
    properties?: Readonly<Record<string, string>>;
    headers?: HeadersInit;
    allowLocalFileIO?: boolean;
    fileIO?: NonNullable<RestCatalogConnectOptions['fileIO']>;
  };
  delta?: {
    location: string;
    fileIO?: WritableFileIO;
    allowLocalFileIO?: boolean;
  };
  table: {
    namespace: readonly string[];
    name?: string;
    format?: 'ICEBERG' | 'DELTA';
    writeMode?: 'APPEND' | 'UPSERT';
    recordFailureStrategy?: 'FAIL' | 'SKIP';
    metadataColumnNamingScheme?: 'PORTABLE' | 'DEFAULT';
    allowUncheckpointedExistingTable?: boolean;
  };
  consumer?: Omit<KafkaConsumerOptions, 'groupId' | 'autoOffsetReset'>;
}

export function validateConfig(
  input: TableflowMaterializerConfig,
): TableflowMaterializerConfig {
  if (!isRecord(input)) {
    throw new TableflowError('INVALID_CONFIG', 'Configuration must be an object');
  }
  if (!isRecord(input.kafka) || !Array.isArray(input.kafka.brokers) ||
    input.kafka.brokers.length === 0 || !input.kafka.brokers.every(isNonEmptyString)) {
    throw new TableflowError('INVALID_CONFIG', 'Configure at least one Kafka broker');
  }
  if (!isNonEmptyString(input.kafka.topic)) {
    throw new TableflowError('INVALID_CONFIG', 'Configure a Kafka topic');
  }
  if (!isNonEmptyString(input.kafka.groupId)) {
    throw new TableflowError('INVALID_CONFIG', 'Configure a Kafka consumer group');
  }
  if (input.kafka.autoOffsetReset !== undefined &&
    input.kafka.autoOffsetReset !== 'earliest' && input.kafka.autoOffsetReset !== 'latest') {
    throw new TableflowError('INVALID_CONFIG', 'Kafka autoOffsetReset must be earliest or latest');
  }
  if (input.consumer !== undefined && !isRecord(input.consumer)) {
    throw new TableflowError('INVALID_CONFIG', 'Consumer options must be an object');
  }
  if (input.consumer?.autoCommitIntervalMs !== undefined) {
    throw new TableflowError(
      'INVALID_CONFIG',
      'Leave consumer.autoCommitIntervalMs unset; Tableflow commits Kafka offsets after table writes',
    );
  }
  if (!isRecord(input.schemaRegistry) || !isNonEmptyString(input.schemaRegistry.baseUrl)) {
    throw new TableflowError('INVALID_CONFIG', 'Configure a Schema Registry URL');
  }
  if (input.schemaRegistry.timeoutMs !== undefined &&
    (!Number.isSafeInteger(input.schemaRegistry.timeoutMs) || input.schemaRegistry.timeoutMs < 1)) {
    throw new TableflowError('INVALID_CONFIG', 'Schema Registry timeout must be a positive integer');
  }
  if (input.schemaRegistry.maxRetries !== undefined &&
    (!Number.isSafeInteger(input.schemaRegistry.maxRetries) ||
      input.schemaRegistry.maxRetries < 0 || input.schemaRegistry.maxRetries > 10)) {
    throw new TableflowError('INVALID_CONFIG', 'Schema Registry maxRetries must be an integer from 0 to 10');
  }
  if (input.schemaRegistry.latestSchemaCacheMs !== undefined &&
    (!Number.isSafeInteger(input.schemaRegistry.latestSchemaCacheMs) ||
      input.schemaRegistry.latestSchemaCacheMs < 0)) {
    throw new TableflowError(
      'INVALID_CONFIG',
      'Schema Registry latest schema cache must be a non-negative integer',
    );
  }
  if (input.wireFormat !== undefined && !isRecord(input.wireFormat)) {
    throw new TableflowError('INVALID_CONFIG', 'wireFormat must be an object');
  }
  for (const [role, format] of Object.entries(input.wireFormat ?? {})) {
    if (role !== 'key' && role !== 'value') {
      throw new TableflowError('INVALID_CONFIG', `Unknown Kafka wire format role '${role}'`);
    }
    if (format !== 'AUTO' && format !== 'CONFLUENT' && format !== 'RAW') {
      throw new TableflowError('INVALID_CONFIG', `Kafka ${role} wire format must be AUTO, CONFLUENT, or RAW`);
    }
  }
  if (input.schemaSubjects !== undefined && !isRecord(input.schemaSubjects)) {
    throw new TableflowError('INVALID_CONFIG', 'schemaSubjects must be an object');
  }
  for (const [role, subject] of Object.entries(input.schemaSubjects ?? {})) {
    if (role !== 'key' && role !== 'value') {
      throw new TableflowError('INVALID_CONFIG', `Unknown Schema Registry subject role '${role}'`);
    }
    if (!isNonEmptyString(subject)) {
      throw new TableflowError('INVALID_CONFIG', `Schema Registry ${role} subject must be non-empty`);
    }
  }
  if (!isRecord(input.table) || !Array.isArray(input.table.namespace) ||
    input.table.namespace.length === 0 || !input.table.namespace.every(isNonEmptyString)) {
    throw new TableflowError('INVALID_CONFIG', 'Configure a non-empty Iceberg namespace');
  }
  if (input.table.name !== undefined && !isNonEmptyString(input.table.name)) {
    throw new TableflowError('INVALID_CONFIG', 'Table name must be non-empty when supplied');
  }
  if (input.table.writeMode !== undefined &&
    input.table.writeMode !== 'APPEND' && input.table.writeMode !== 'UPSERT') {
    throw new TableflowError('INVALID_CONFIG', 'Table write mode must be APPEND or UPSERT');
  }
  if (input.table.recordFailureStrategy !== undefined &&
    input.table.recordFailureStrategy !== 'FAIL' && input.table.recordFailureStrategy !== 'SKIP') {
    throw new TableflowError('INVALID_CONFIG', 'Record failure strategy must be FAIL or SKIP');
  }
  if (input.table.allowUncheckpointedExistingTable !== undefined &&
    typeof input.table.allowUncheckpointedExistingTable !== 'boolean') {
    throw new TableflowError('INVALID_CONFIG', 'allowUncheckpointedExistingTable must be a boolean');
  }
  if (input.table.metadataColumnNamingScheme !== undefined &&
    input.table.metadataColumnNamingScheme !== 'PORTABLE' &&
    input.table.metadataColumnNamingScheme !== 'DEFAULT') {
    throw new TableflowError('INVALID_CONFIG', 'Metadata column naming scheme must be PORTABLE or DEFAULT');
  }
  if (input.table.format !== undefined && input.table.format !== 'ICEBERG' &&
    input.table.format !== 'DELTA') {
    throw new TableflowError('INVALID_CONFIG', 'Table format must be ICEBERG or DELTA');
  }
  if ((input.table.format ?? 'ICEBERG') === 'ICEBERG') {
    if (!isRecord(input.catalog) || !isNonEmptyString(input.catalog.url)) {
      throw new TableflowError('INVALID_CONFIG', 'Configure an Iceberg REST catalog URL');
    }
  } else {
    if (!isRecord(input.delta) || !isNonEmptyString(input.delta.location)) {
      throw new TableflowError('INVALID_CONFIG', 'Configure a Delta table location');
    }
    if (!input.delta.fileIO && input.delta.allowLocalFileIO !== true) {
      throw new TableflowError(
        'INVALID_CONFIG',
        'Configure a Delta WritableFileIO adapter or explicitly enable local file storage',
      );
    }
  }
  return input;
}
