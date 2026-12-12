import { randomUUID } from 'node:crypto';
import { decodeParquet, encodeParquet } from 'iceberg-typescript/parquet';
import type { Schema } from 'iceberg-typescript';
import type { WritableFileIO } from 'iceberg-typescript/storage';
import { TableflowError } from './errors.js';
import {
  deltaSchemaFromIceberg,
  deltaSchemaMetadata,
  icebergSchemaFromDelta,
  unionIcebergSchemasByName,
} from './delta-schema.js';

const ICEBERG_SCHEMA_PROPERTY = 'tableflow.iceberg.schema';
const MAX_COMMIT_ATTEMPTS = 5;

export interface DeltaSourceOffset {
  topic: string;
  partition: number;
  nextOffset: bigint;
}

export interface DeltaTableWriterOptions {
  location: string;
  fileIO: WritableFileIO;
  appId: string;
}

interface DeltaProtocol {
  minReaderVersion: number;
  minWriterVersion: number;
  readerFeatures?: string[];
  writerFeatures?: string[];
}

interface DeltaMetadata {
  id: string;
  format: { provider: string; options: Record<string, string> };
  schemaString: string;
  partitionColumns: string[];
  configuration: Record<string, string>;
  createdTime?: number;
}

interface DeltaAddFile {
  path: string;
  partitionValues: Record<string, string | null>;
  size: number;
  modificationTime: number;
  dataChange: boolean;
  stats?: string;
}

export interface DeltaTableSnapshot {
  version: bigint;
  schema: Schema;
  metadata: DeltaMetadata;
  protocol: DeltaProtocol;
  activeFiles: readonly DeltaAddFile[];
  sourceOffsets: ReadonlyMap<string, DeltaSourceOffset>;
}

interface MutableDeltaSnapshot {
  version: bigint;
  metadata: DeltaMetadata | undefined;
  protocol: DeltaProtocol | undefined;
  activeFiles: Map<string, DeltaAddFile>;
  sourceOffsets: Map<string, DeltaSourceOffset>;
}

interface BuiltActions {
  actions: Record<string, unknown>[];
  stagedPaths: string[];
}

function object(value: unknown): Record<string, unknown> | undefined {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return undefined;
  return value as Record<string, unknown>;
}

function logError(message: string, cause?: unknown): TableflowError {
  return new TableflowError(
    'MATERIALIZATION_FAILED',
    message,
    cause instanceof Error ? { cause } : undefined,
  );
}

function offsetKey(topic: string, partition: number): string {
  return `${topic}\u0000${partition}`;
}

function tablePath(location: string, child: string): string {
  return `${location.replace(/\/+$/u, '')}/${child.replace(/^\/+/, '')}`;
}

function commitName(version: bigint): string {
  return `${version.toString().padStart(20, '0')}.json`;
}

function stringifyActions(actions: readonly Record<string, unknown>[]): Uint8Array {
  const marker = `__tableflow_bigint_${randomUUID()}_`;
  const text = actions.map((action) => JSON.stringify(action, (_key, value: unknown) =>
    typeof value === 'bigint' ? `${marker}${value.toString()}__` : value,
  ).replace(new RegExp(`"${marker}(-?\\d+)__"`, 'gu'), '$1')).join('\n');
  return new TextEncoder().encode(`${text}\n`);
}

function parseCommit(text: string): Record<string, unknown>[] {
  return text.split(/\r?\n/u).filter((line) => line.trim().length > 0).map((line) => {
    let parsed: unknown;
    try {
      parsed = JSON.parse(line) as unknown;
    } catch (cause) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta transaction log contains invalid JSON', { cause });
    }
    const action = object(parsed);
    if (!action) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta transaction log action must be an object');
    }
    return action;
  });
}

function checkpointCovers(
  current: ReadonlyMap<string, DeltaSourceOffset>,
  target: ReadonlyMap<string, DeltaSourceOffset>,
): boolean {
  for (const [key, offset] of target) {
    if ((current.get(key)?.nextOffset ?? -1n) < offset.nextOffset) return false;
  }
  return true;
}

function mergeOffsetCheckpoint(
  target: Map<string, DeltaSourceOffset>,
  encoded: unknown,
): void {
  if (typeof encoded !== 'string') return;
  let parsed: unknown;
  try {
    parsed = JSON.parse(encoded) as unknown;
  } catch (cause) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta source checkpoint is invalid JSON', { cause });
  }
  if (!Array.isArray(parsed)) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta source checkpoint must be an array');
  }
  for (const value of parsed) {
    const item = object(value);
    if (typeof item?.['topic'] !== 'string' || !Number.isSafeInteger(item['partition']) ||
      (item['partition'] as number) < 0 || typeof item['nextOffset'] !== 'string' ||
      !/^\d+$/u.test(item['nextOffset'])) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta source checkpoint has invalid coordinates');
    }
    const offset: DeltaSourceOffset = {
      topic: item['topic'],
      partition: item['partition'] as number,
      nextOffset: BigInt(item['nextOffset']),
    };
    const key = offsetKey(offset.topic, offset.partition);
    const previous = target.get(key);
    if (!previous || offset.nextOffset > previous.nextOffset) target.set(key, offset);
  }
}

function encodeOffsetCheckpoint(offsets: ReadonlyMap<string, DeltaSourceOffset>): string {
  return JSON.stringify([...offsets.values()]
    .sort((left, right) => left.topic.localeCompare(right.topic) || left.partition - right.partition)
    .map(({ topic, partition, nextOffset }) => ({ topic, partition, nextOffset: nextOffset.toString() })));
}

function validateMetadata(value: unknown): DeltaMetadata {
  const metadata = object(value);
  const format = object(metadata?.['format']);
  const configuration = object(metadata?.['configuration']);
  if (typeof metadata?.['id'] !== 'string' || typeof metadata['schemaString'] !== 'string' ||
    !Array.isArray(metadata['partitionColumns']) ||
    !metadata['partitionColumns'].every((column) => typeof column === 'string') ||
    typeof format?.['provider'] !== 'string' || !object(format['options']) || !configuration ||
    !Object.entries(configuration).every(([key, item]) => typeof key === 'string' && typeof item === 'string')) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta metadata action has invalid fields');
  }
  return {
    id: metadata['id'],
    format: {
      provider: format['provider'],
      options: format['options'] as Record<string, string>,
    },
    schemaString: metadata['schemaString'],
    partitionColumns: metadata['partitionColumns'] as string[],
    configuration: configuration as Record<string, string>,
    ...(Number.isSafeInteger(metadata['createdTime']) && { createdTime: metadata['createdTime'] as number }),
  };
}

function validateProtocol(value: unknown): DeltaProtocol {
  const protocol = object(value);
  if (!protocol || !Number.isInteger(protocol['minReaderVersion']) ||
    !Number.isInteger(protocol['minWriterVersion'])) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta protocol action has invalid versions');
  }
  const readerFeatures = protocol['readerFeatures'];
  const writerFeatures = protocol['writerFeatures'];
  if ((readerFeatures !== undefined && (!Array.isArray(readerFeatures) ||
      !readerFeatures.every((feature) => typeof feature === 'string'))) ||
    (writerFeatures !== undefined && (!Array.isArray(writerFeatures) ||
      !writerFeatures.every((feature) => typeof feature === 'string')))) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta protocol action has invalid feature lists');
  }
  return {
    minReaderVersion: protocol['minReaderVersion'] as number,
    minWriterVersion: protocol['minWriterVersion'] as number,
    ...(readerFeatures !== undefined && { readerFeatures: readerFeatures as string[] }),
    ...(writerFeatures !== undefined && { writerFeatures: writerFeatures as string[] }),
  };
}

function validateDeltaCapabilities(snapshot: {
  protocol: DeltaProtocol | undefined;
  metadata: DeltaMetadata | undefined;
}): void {
  const protocol = snapshot.protocol;
  const metadata = snapshot.metadata;
  if (!protocol || !metadata) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta transaction log is missing protocol or metadata');
  }
  if (protocol.minReaderVersion > 1 || protocol.minWriterVersion > 2 ||
    (protocol.readerFeatures?.length ?? 0) > 0 || (protocol.writerFeatures?.length ?? 0) > 0) {
    throw new TableflowError(
      'SCHEMA_UNSUPPORTED',
      `Delta protocol ${protocol.minReaderVersion}/${protocol.minWriterVersion} uses features outside the materializer's writer profile`,
    );
  }
  if (metadata.format.provider !== 'parquet') {
    throw new TableflowError('SCHEMA_UNSUPPORTED', `Delta format '${metadata.format.provider}' is not Parquet`);
  }
  if (metadata.configuration['delta.enableChangeDataFeed'] === 'true') {
    throw new TableflowError(
      'SCHEMA_UNSUPPORTED',
      'Delta change data feed requires CDC files in every data commit',
    );
  }
  if (metadata.partitionColumns.length > 0) {
    throw new TableflowError('SCHEMA_UNSUPPORTED', 'Delta table partition columns require partitioned file output');
  }
}

function mutableFromSnapshot(snapshot: DeltaTableSnapshot): MutableDeltaSnapshot {
  return {
    version: snapshot.version,
    metadata: snapshot.metadata,
    protocol: snapshot.protocol,
    activeFiles: new Map(snapshot.activeFiles.map((file) => [file.path, file])),
    sourceOffsets: new Map(snapshot.sourceOffsets),
  };
}

function applyActions(
  mutable: MutableDeltaSnapshot,
  actions: readonly Record<string, unknown>[],
): void {
  for (const action of actions) {
    if (action['metaData'] !== undefined) mutable.metadata = validateMetadata(action['metaData']);
    if (action['protocol'] !== undefined) mutable.protocol = validateProtocol(action['protocol']);
    const add = object(action['add']);
    if (add) {
      if (typeof add['path'] !== 'string' || !object(add['partitionValues']) ||
        !Number.isSafeInteger(add['size']) || typeof add['dataChange'] !== 'boolean') {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta add action has invalid fields');
      }
      mutable.activeFiles.set(add['path'], {
        path: add['path'],
        partitionValues: add['partitionValues'] as Record<string, string | null>,
        size: add['size'] as number,
        modificationTime: Number.isSafeInteger(add['modificationTime'])
          ? add['modificationTime'] as number
          : 0,
        dataChange: add['dataChange'],
        ...(typeof add['stats'] === 'string' && { stats: add['stats'] }),
      });
    }
    const remove = object(action['remove']);
    if (typeof remove?.['path'] === 'string') mutable.activeFiles.delete(remove['path']);
    const commitInfo = object(action['commitInfo']);
    if (commitInfo) mergeOffsetCheckpoint(mutable.sourceOffsets, commitInfo['userMetadata']);
  }
}

function snapshotFromMutable(mutable: MutableDeltaSnapshot): DeltaTableSnapshot {
  validateDeltaCapabilities(mutable);
  const metadata = mutable.metadata!;
  const schema = icebergSchemaFromDelta(
    metadata.schemaString,
    metadata.configuration[ICEBERG_SCHEMA_PROPERTY],
  );
  return {
    version: mutable.version,
    schema,
    metadata,
    protocol: mutable.protocol!,
    activeFiles: [...mutable.activeFiles.values()],
    sourceOffsets: new Map(mutable.sourceOffsets),
  };
}

function actionPathToLocation(location: string, actionPath: string): string {
  const decoded = decodeURIComponent(actionPath);
  if (/^[a-z][a-z\d+.-]*:\/\//iu.test(decoded)) return decoded;
  return tablePath(location, decoded);
}

export class DeltaTableWriter {
  readonly #location: string;
  readonly #fileIO: WritableFileIO;
  readonly #appId: string;
  #snapshotCache: DeltaTableSnapshot | undefined;

  constructor(options: DeltaTableWriterOptions) {
    if (!options.location.trim()) {
      throw new TableflowError('INVALID_CONFIG', 'Delta table location must be non-empty');
    }
    if (!options.appId.trim()) {
      throw new TableflowError('INVALID_CONFIG', 'Delta transaction app ID must be non-empty');
    }
    if (!options.fileIO.listFiles) {
      throw new TableflowError('INVALID_CONFIG', 'Delta materialization needs a WritableFileIO adapter with listFiles');
    }
    this.#location = options.location.replace(/\/+$/u, '');
    this.#fileIO = options.fileIO;
    this.#appId = options.appId;
  }

  async load(signal?: AbortSignal): Promise<DeltaTableSnapshot | undefined> {
    return this.#loadSnapshot(signal);
  }

  async ensureSchema(schema: Schema, signal?: AbortSignal): Promise<Schema> {
    let snapshot = await this.#loadSnapshot(signal);
    if (!snapshot) {
      const metadata = this.#metadataForSchema(schema);
      try {
        await this.#fileIO.write(
          tablePath(this.#location, `_delta_log/${commitName(0n)}`),
          stringifyActions([
            { commitInfo: this.#commitInfo('CREATE TABLE') },
            { protocol: { minReaderVersion: 1, minWriterVersion: 2 } },
            { metaData: metadata },
          ]),
          signal,
        );
        return (await this.#loadSnapshot(signal))?.schema ?? schema;
      } catch (cause) {
        snapshot = await this.#loadSnapshot(signal);
        if (!snapshot) {
          throw logError('Could not initialize the Delta table transaction log', cause);
        }
      }
    }

    validateDeltaCapabilities(snapshot);
    const stored = snapshot.metadata.configuration[ICEBERG_SCHEMA_PROPERTY];
    const current = icebergSchemaFromDelta(snapshot.metadata.schemaString, stored);
    const merged = unionIcebergSchemasByName(current, schema);
    if (JSON.stringify(merged) !== JSON.stringify(current)) {
      await this.#commitWithRetry(
        undefined,
        async (latest) => {
          const latestSchema = unionIcebergSchemasByName(
            icebergSchemaFromDelta(
              latest.metadata.schemaString,
              latest.metadata.configuration[ICEBERG_SCHEMA_PROPERTY],
            ),
            schema,
          );
          const metadata = {
            ...latest.metadata,
            schemaString: JSON.stringify(deltaSchemaFromIceberg(latestSchema)),
            configuration: {
              ...latest.metadata.configuration,
              ...deltaSchemaMetadata(latestSchema),
            },
          };
          return { actions: [{ metaData: metadata }], stagedPaths: [] };
        },
        'UPDATE SCHEMA',
        signal,
      );
      return (await this.#loadSnapshot(signal))?.schema ?? merged;
    }
    return merged;
  }

  async append(
    rows: readonly Record<string, unknown>[],
    checkpoint: ReadonlyMap<string, DeltaSourceOffset>,
    signal?: AbortSignal,
  ): Promise<void> {
    await this.#commitWithRetry(
      checkpoint,
      async (snapshot) => {
        const staged = rows.length > 0
          ? await this.#writeDataFile(rows, snapshot.schema, signal)
          : undefined;
        return {
          actions: staged ? [{ add: staged.add }] : [],
          stagedPaths: staged ? [staged.fullPath] : [],
        };
      },
      'APPEND',
      signal,
    );
  }

  async upsert(
    rows: readonly Record<string, unknown>[],
    tombstones: readonly Record<string, unknown>[],
    mergeColumns: readonly [string, string],
    checkpoint: ReadonlyMap<string, DeltaSourceOffset>,
    signal?: AbortSignal,
  ): Promise<void> {
    await this.#commitWithRetry(
      checkpoint,
      async (snapshot) => {
        if (snapshot.metadata.configuration['delta.appendOnly'] === 'true') {
          throw new TableflowError('SCHEMA_UNSUPPORTED', 'Delta append-only tables do not accept UPSERT writes');
        }
        const currentRows = await this.#readCurrentRows(snapshot, signal);
        const state = new Map<string, Record<string, unknown>>();
        for (const row of currentRows) state.set(this.#mergeIdentity(row, mergeColumns), row);
        for (const tombstone of tombstones) state.delete(this.#mergeIdentity(tombstone, mergeColumns));
        for (const row of rows) state.set(this.#mergeIdentity(row, mergeColumns), row);
        const mergedRows = [...state.values()];
        const staged = mergedRows.length > 0
          ? await this.#writeDataFile(mergedRows, snapshot.schema, signal)
          : undefined;
        const now = Date.now();
        const removeActions = snapshot.activeFiles.map((file) => ({
          remove: {
            path: file.path,
            deletionTimestamp: now,
            dataChange: true,
            extendedFileMetadata: true,
            partitionValues: file.partitionValues,
            size: file.size,
          },
        }));
        return {
          actions: [
            ...removeActions,
            ...(staged ? [{ add: staged.add }] : []),
          ],
          stagedPaths: staged ? [staged.fullPath] : [],
        };
      },
      'MERGE',
      signal,
    );
  }

  async #commitWithRetry(
    checkpoint: ReadonlyMap<string, DeltaSourceOffset> | undefined,
    build: (snapshot: DeltaTableSnapshot, version: bigint) => Promise<BuiltActions>,
    operation: string,
    signal?: AbortSignal,
  ): Promise<DeltaTableSnapshot> {
    for (let attempt = 0; attempt < MAX_COMMIT_ATTEMPTS; attempt += 1) {
      signal?.throwIfAborted();
      const snapshot = await this.#loadSnapshot(signal);
      if (!snapshot) throw logError('Delta table disappeared before a commit');
      if (checkpoint && checkpointCovers(snapshot.sourceOffsets, checkpoint)) return snapshot;
      validateDeltaCapabilities(snapshot);
      const version = snapshot.version + 1n;
      const built = await build(snapshot, version);
      const actions: Record<string, unknown>[] = [
        { commitInfo: this.#commitInfo(operation, checkpoint) },
        ...built.actions,
        ...(checkpoint ? [{ txn: { appId: this.#appId, version, lastUpdated: Date.now() } }] : []),
      ];
      try {
        await this.#fileIO.write(
          tablePath(this.#location, `_delta_log/${commitName(version)}`),
          stringifyActions(actions),
          signal,
        );
        const mutable = mutableFromSnapshot(snapshot);
        applyActions(mutable, built.actions);
        mutable.version = version;
        if (checkpoint) mutable.sourceOffsets = new Map(checkpoint);
        const committed = snapshotFromMutable(mutable);
        this.#snapshotCache = committed;
        return committed;
      } catch (cause) {
        const latest = await this.#loadSnapshot(signal);
        if (latest && checkpoint && checkpointCovers(latest.sourceOffsets, checkpoint)) {
          await this.#cleanOrphanFiles(built.stagedPaths, latest.activeFiles);
          return latest;
        }
        if (latest && latest.version >= version) {
          await this.#cleanOrphanFiles(built.stagedPaths, latest.activeFiles);
          continue;
        }
        throw logError(`Delta ${operation.toLowerCase()} commit failed`, cause);
      }
    }
    throw logError('Delta transaction log changed repeatedly while committing; the Kafka batch is ready for retry');
  }

  async #loadSnapshot(signal?: AbortSignal): Promise<DeltaTableSnapshot | undefined> {
    if (this.#snapshotCache && this.#fileIO.getFileVersion) {
      const snapshot = await this.#refreshCachedSnapshot(signal);
      this.#snapshotCache = snapshot;
      return snapshot;
    }
    const directory = tablePath(this.#location, '_delta_log');
    const listed: { version: bigint; path: string }[] = [];
    try {
      for await (const file of this.#fileIO.listFiles!(directory, signal)) {
        const relative = file.path.startsWith(`${directory}/`)
          ? file.path.slice(directory.length + 1)
          : file.path.split('/').at(-1) ?? file.path;
        if (relative.includes('/')) continue;
        const match = /^(\d{20})\.json$/u.exec(relative);
        if (match) listed.push({ version: BigInt(match[1]!), path: file.path });
      }
    } catch (cause) {
      if (cause instanceof Error && (cause.message.includes('ENOENT') || cause.message.includes('404'))) {
        return undefined;
      }
      throw logError('Could not list the Delta transaction log', cause);
    }
    if (listed.length === 0) return this.#snapshotCache;
    listed.sort((left, right) => left.version < right.version ? -1 : left.version > right.version ? 1 : 0);
    const cache = this.#snapshotCache;
    if (!cache && listed[0]!.version !== 0n) {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        'Delta transaction logs must retain version 0 and every commit JSON file for materializer recovery',
      );
    }

    if (cache && listed.at(-1)!.version <= cache.version) return cache;
    const mutable: MutableDeltaSnapshot = cache
      ? mutableFromSnapshot(cache)
      : {
          version: -1n,
          metadata: undefined,
          protocol: undefined,
          activeFiles: new Map(),
          sourceOffsets: new Map(),
        };
    let expectedVersion = mutable.version + 1n;
    for (const item of listed) {
      if (item.version < expectedVersion) continue;
      if (item.version !== expectedVersion) {
        throw new TableflowError('SCHEMA_UNSUPPORTED', 'Delta transaction log has a missing commit JSON file');
      }
      const actions = parseCommit(new TextDecoder().decode(await this.#fileIO.read(item.path, signal)));
      applyActions(mutable, actions);
      mutable.version = item.version;
      expectedVersion += 1n;
    }
    const snapshot = snapshotFromMutable(mutable);
    this.#snapshotCache = snapshot;
    return snapshot;
  }

  async #refreshCachedSnapshot(signal?: AbortSignal): Promise<DeltaTableSnapshot> {
    const cached = this.#snapshotCache!;
    const mutable = mutableFromSnapshot(cached);
    let version = cached.version + 1n;
    while (await this.#fileIO.getFileVersion!(
      tablePath(this.#location, `_delta_log/${commitName(version)}`),
      signal,
    )) {
      const path = tablePath(this.#location, `_delta_log/${commitName(version)}`);
      const actions = parseCommit(new TextDecoder().decode(await this.#fileIO.read(path, signal)));
      applyActions(mutable, actions);
      mutable.version = version;
      version += 1n;
    }
    return snapshotFromMutable(mutable);
  }

  #metadataForSchema(schema: Schema): DeltaMetadata {
    return {
      id: randomUUID(),
      format: { provider: 'parquet', options: {} },
      schemaString: JSON.stringify(deltaSchemaFromIceberg(schema)),
      partitionColumns: [],
      configuration: deltaSchemaMetadata(schema),
      createdTime: Date.now(),
    };
  }

  #commitInfo(
    operation: string,
    checkpoint?: ReadonlyMap<string, DeltaSourceOffset>,
  ): Record<string, unknown> {
    return {
      timestamp: Date.now(),
      operation,
      operationParameters: {},
      ...(checkpoint && { userMetadata: encodeOffsetCheckpoint(checkpoint) }),
      engineInfo: 'tableflow',
    };
  }

  async #writeDataFile(
    rows: readonly Record<string, unknown>[],
    schema: Schema,
    signal?: AbortSignal,
  ): Promise<{ add: DeltaAddFile; fullPath: string }> {
    let bytes: Uint8Array;
    try {
      bytes = encodeParquet(schema, [...rows]);
    } catch (cause) {
      throw logError('Could not encode a Delta Parquet data file', cause);
    }
    const path = `part-${randomUUID()}.parquet`;
    const fullPath = tablePath(this.#location, path);
    await this.#fileIO.write(fullPath, bytes, signal);
    return {
      fullPath,
      add: {
        path,
        partitionValues: {},
        size: bytes.byteLength,
        modificationTime: Date.now(),
        dataChange: true,
      },
    };
  }

  async #readCurrentRows(
    snapshot: DeltaTableSnapshot,
    signal?: AbortSignal,
  ): Promise<Record<string, unknown>[]> {
    const rows: Record<string, unknown>[] = [];
    for (const file of snapshot.activeFiles) {
      try {
        const bytes = await this.#fileIO.read(actionPathToLocation(this.#location, file.path), signal);
        const decoded = await decodeParquet(bytes, snapshot.schema);
        rows.push(...decoded.map((row) => ({ ...row })));
      } catch (cause) {
        throw logError(`Could not read active Delta data file '${file.path}' for UPSERT`, cause);
      }
    }
    return rows;
  }

  #mergeIdentity(
    row: Record<string, unknown>,
    columns: readonly [string, string],
  ): string {
    const key = row[columns[0]];
    const partition = row[columns[1]];
    if (typeof key !== 'string' || typeof partition !== 'number') {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Delta UPSERT row has no raw key and partition identity');
    }
    return `${partition}\u0000${key}`;
  }

  async #cleanOrphanFiles(
    stagedPaths: readonly string[],
    activeFiles: readonly DeltaAddFile[],
  ): Promise<void> {
    const active = new Set(activeFiles.map((file) => actionPathToLocation(this.#location, file.path)));
    await Promise.all(stagedPaths.filter((path) => !active.has(path)).map(async (path) => {
      try {
        await this.#fileIO.delete(path);
      } catch {
        // An unreferenced data file is safe to leave for later storage cleanup.
      }
    }));
  }
}
