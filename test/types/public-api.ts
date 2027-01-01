import type {
  DeltaFileIO,
  SchemaRegistryClientOptions,
  TableflowCatalogConfig,
  TableflowDeltaConfig,
  TableflowDeltaMaterializerConfig,
  TableflowIcebergMaterializerConfig,
  TableflowMaterializerConfig,
  TableflowMaterializerEvent,
  TableflowMaterializerMetric,
  TableflowMaterializerObserver,
  TableflowTableFormat,
} from '../../src/index.js';

type Assert<T extends true> = T;
type IsRequired<T, K extends keyof T> = object extends Pick<T, K> ? false : true;
type AcceptsConfig<T> = T extends TableflowMaterializerConfig ? true : false;
type ConfigBase = {
  kafka: { brokers: string[]; topic: string; groupId: string };
  table: { namespace: string[] };
};
type IcebergConfig = ConfigBase & { catalog: { url: string } };
type DeltaConfig = ConfigBase & {
  table: { format: 'DELTA' };
  delta: { location: string; allowLocalFileIO: true };
};

export type AtomicWritesAreRequired = Assert<IsRequired<DeltaFileIO, 'writeIfAbsent'>>;
export type RetryHasError = Assert<
  Extract<TableflowMaterializerEvent, { type: 'retry' }> extends { error: unknown; delayMs: number }
    ? true
    : false
>;
export type DefaultIsIceberg = Assert<AcceptsConfig<IcebergConfig>>;
export type IcebergRequiresCatalog = Assert<IsRequired<TableflowIcebergMaterializerConfig, 'catalog'>>;
export type DeltaRequiresStorage = Assert<IsRequired<TableflowDeltaMaterializerConfig, 'delta'>>;
export type DeltaWithLocalStorageIsValid = Assert<AcceptsConfig<DeltaConfig>>;
export type DeltaNeedsStorage = Assert<
  AcceptsConfig<ConfigBase & { table: { format: 'DELTA' }; delta: { location: string } }> extends false
    ? true
    : false
>;
export type IcebergNeedsCatalog = Assert<AcceptsConfig<ConfigBase> extends false ? true : false>;
export type RejectsBothBackends = Assert<
  AcceptsConfig<DeltaConfig & { catalog: { url: string } }> extends false ? true : false
>;
export type DeltaWithAdapterIsValid = Assert<
  AcceptsConfig<ConfigBase & { table: { format: 'DELTA' }; delta: { location: string; fileIO: DeltaFileIO } }>
>;

export const config = {
  kafka: { brokers: ['localhost:9092'], topic: 'orders', groupId: 'orders' },
  schemaRegistry: { baseUrl: 'http://localhost:8081' } satisfies SchemaRegistryClientOptions,
  delta: { location: 'file:///warehouse/orders', allowLocalFileIO: true } satisfies TableflowDeltaConfig,
  table: { namespace: ['analytics'], format: 'DELTA', batch: { maxRecords: 1000, maxWaitMs: 500 } },
} satisfies TableflowDeltaMaterializerConfig;

export const icebergConfig = {
  kafka: config.kafka,
  schemaRegistry: config.schemaRegistry,
  catalog: { url: 'http://localhost:8181' } satisfies TableflowCatalogConfig,
  table: { namespace: ['analytics'] },
} satisfies TableflowIcebergMaterializerConfig;

export const started = {
  type: 'started',
  topic: 'orders',
  table: 'orders',
} satisfies Extract<TableflowMaterializerEvent, { type: 'started' }>;

export function metricLabels(metric: TableflowMaterializerMetric): [string, TableflowTableFormat] {
  return [metric.labels.topic, metric.labels.format];
}

export const observer = {
  onEvent(event) {
    if (event.type === 'retry') console.log(event.delayMs, event.error);
  },
  onMetric(metric) {
    console.log(metric.name, metric.value, metricLabels(metric));
  },
} satisfies TableflowMaterializerObserver;

export type DeadLetterNeedsTopic = Assert<
  AcceptsConfig<IcebergConfig & { table: { recordFailureStrategy: 'DEAD_LETTER' } }> extends false
    ? true
    : false
>;
export type RejectsSilentDeadLetterTopic = Assert<
  AcceptsConfig<
    DeltaConfig & { table: { recordFailureStrategy: 'SKIP'; deadLetterTopic: string } }
  > extends false
    ? true
    : false
>;
export type DeadLetterWithTopicIsValid = Assert<
  AcceptsConfig<DeltaConfig & { table: { recordFailureStrategy: 'DEAD_LETTER'; deadLetterTopic: string } }>
>;

export type DebeziumNeedsUpsert = Assert<
  AcceptsConfig<IcebergConfig & { table: { valueEnvelope: 'DEBEZIUM'; writeMode: 'APPEND' } }> extends false
    ? true
    : false
>;
export type DebeziumUpsertIsValid = Assert<
  AcceptsConfig<
    DeltaConfig & {
      table: { valueEnvelope: 'DEBEZIUM'; writeMode: 'UPSERT' };
      sourceSchemas: { value: { type: 'JSON'; schema: { type: 'object' } } };
    }
  >
>;
