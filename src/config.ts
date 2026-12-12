import type { RestCatalogConnectOptions } from 'iceberg-typescript';
import type { WritableFileIO } from 'iceberg-typescript/storage';
import type { KafkaClientOptions } from 'kafka-platform/client';
import type { KafkaConsumerOptions } from 'kafka-platform/client';
import type { SchemaRegistryClientOptions } from './schema-registry-client.js';
import { TableflowError } from './errors.js';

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
    metadataColumnNamingScheme?: 'PORTABLE' | 'DEFAULT';
  };
  consumer?: Omit<KafkaConsumerOptions, 'groupId' | 'autoOffsetReset'>;
}

export function validateConfig(
  input: TableflowMaterializerConfig,
): TableflowMaterializerConfig {
  if (!input || typeof input !== 'object') {
    throw new TableflowError('INVALID_CONFIG', 'Configuration must be an object');
  }
  if (!Array.isArray(input.kafka?.brokers) || input.kafka.brokers.length === 0) {
    throw new TableflowError('INVALID_CONFIG', 'Configure at least one Kafka broker');
  }
  if (!input.kafka.topic?.trim()) {
    throw new TableflowError('INVALID_CONFIG', 'Configure a Kafka topic');
  }
  if (!input.kafka.groupId?.trim()) {
    throw new TableflowError('INVALID_CONFIG', 'Configure a Kafka consumer group');
  }
  if (!input.schemaRegistry?.baseUrl?.trim()) {
    throw new TableflowError('INVALID_CONFIG', 'Configure a Schema Registry URL');
  }
  for (const [role, format] of Object.entries(input.wireFormat ?? {})) {
    if (format !== 'AUTO' && format !== 'CONFLUENT' && format !== 'RAW') {
      throw new TableflowError('INVALID_CONFIG', `Kafka ${role} wire format must be AUTO, CONFLUENT, or RAW`);
    }
  }
  for (const [role, subject] of Object.entries(input.schemaSubjects ?? {})) {
    if (!subject?.trim()) {
      throw new TableflowError('INVALID_CONFIG', `Schema Registry ${role} subject must be non-empty`);
    }
  }
  if (!Array.isArray(input.table?.namespace) || input.table.namespace.length === 0 ||
    input.table.namespace.some((part) => !part.trim())) {
    throw new TableflowError('INVALID_CONFIG', 'Configure a non-empty Iceberg namespace');
  }
  if (input.table.name !== undefined && !input.table.name.trim()) {
    throw new TableflowError('INVALID_CONFIG', 'Table name must be non-empty when supplied');
  }
  if (input.table.writeMode !== undefined &&
    input.table.writeMode !== 'APPEND' && input.table.writeMode !== 'UPSERT') {
    throw new TableflowError('INVALID_CONFIG', 'Table write mode must be APPEND or UPSERT');
  }
  if (input.table.format !== undefined && input.table.format !== 'ICEBERG' &&
    input.table.format !== 'DELTA') {
    throw new TableflowError('INVALID_CONFIG', 'Table format must be ICEBERG or DELTA');
  }
  if ((input.table.format ?? 'ICEBERG') === 'ICEBERG') {
    if (!input.catalog?.url?.trim()) {
      throw new TableflowError('INVALID_CONFIG', 'Configure an Iceberg REST catalog URL');
    }
  } else {
    if (!input.delta?.location?.trim()) {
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
