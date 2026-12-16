import type {
  DeltaFileIO,
  TableflowMaterializerConfig,
  TableflowMaterializerEvent,
  TableflowMaterializerObserver,
} from '../../src/index.js';

type Assert<T extends true> = T;
type IsRequired<T, K extends keyof T> = object extends Pick<T, K> ? false : true;

export type AtomicWritesAreRequired = Assert<IsRequired<DeltaFileIO, 'writeIfAbsent'>>;
export type RetryHasError = Assert<
  Extract<TableflowMaterializerEvent, { type: 'retry' }> extends { error: unknown; delayMs: number }
    ? true
    : false
>;

export const config = {
  kafka: { brokers: ['localhost:9092'], topic: 'orders', groupId: 'orders' },
  schemaRegistry: { baseUrl: 'http://localhost:8081' },
  delta: { location: 'file:///warehouse/orders', allowLocalFileIO: true },
  table: { namespace: ['analytics'], format: 'DELTA', batch: { maxRecords: 1000, maxWaitMs: 500 } },
} satisfies TableflowMaterializerConfig;

export const observer = {
  onEvent(event) {
    if (event.type === 'retry') console.log(event.delayMs, event.error);
  },
  onMetric(metric) {
    console.log(metric.name, metric.value);
  },
} satisfies TableflowMaterializerObserver;
