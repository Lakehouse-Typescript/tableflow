import { TableflowApiError } from './error-definitions.js';
export { TableflowApiError } from './error-definitions.js';
import { Buffer } from 'node:buffer';
import { fetchSameOrigin, MAX_TIMER_MS, readResponseText, resourceSegment } from './http.js';

const DEFAULT_BASE_URL = 'https://api.confluent.cloud';
const API_PREFIX = '/tableflow/v1';

export type TableflowTableFormat = 'DELTA' | 'ICEBERG';
export type TableflowLifecyclePhase = 'PENDING' | 'RUNNING' | 'FAILED';
export type TableflowWriteMode = 'APPEND' | 'UPSERT' | 'UPSERT_HISTORY';

export interface TableflowCloudClientOptions {
  apiKey: string;
  apiSecret: string;
  baseUrl?: string;
  fetch?: typeof fetch;
  headers?: NonNullable<RequestInit['headers']>;
  timeoutMs?: number;
  maxPages?: number;
}

export interface TableflowRequestOptions {
  signal?: AbortSignal;
}

export interface TableflowResourceMetadata {
  self?: string;
  resource_name?: string;
  created_at?: string;
  updated_at?: string;
  deleted_at?: string;
}

export interface TableflowListMetadata {
  first?: string | null;
  last?: string | null;
  prev?: string | null;
  next?: string | null;
  total_size?: number;
}

export interface TableflowResourceList<T> {
  api_version: 'tableflow/v1';
  kind: string;
  metadata: TableflowListMetadata;
  data: T[];
}

export interface TableflowObjectReference {
  id: string;
  environment?: string;
  related?: string;
  resource_name?: string;
}

export interface TableflowRegion {
  api_version?: 'tableflow/v1';
  kind?: 'Region';
  id: string;
  metadata: TableflowResourceMetadata;
  cloud: 'AWS' | 'AZURE' | 'GCP' | string;
  region: string;
}

export interface TableflowRegionListParams {
  cloud?: TableflowRegion['cloud'];
  /** Requested items per page, an integer from 1 through 100. */
  pageSize?: number;
  pageToken?: string;
}

export type TableflowStorage =
  | {
      kind: 'Managed';
      table_path?: string;
    }
  | {
      kind: 'ByobAws';
      bucket_name: string;
      provider_integration_id: string;
      bucket_region?: string;
      table_path?: string;
    }
  | {
      kind: 'AzureDataLakeStorageGen2';
      storage_account_name: string;
      container_name: string;
      provider_integration_id: string;
      table_path?: string;
    }
  | {
      kind: 'GoogleCloudStorage';
      bucket_name: string;
      provider_integration_id: string;
      bucket_region?: string;
      table_path?: string;
    };

export type TableflowErrorHandling =
  { mode: 'SUSPEND' } | { mode: 'SKIP' } | { mode: 'LOG'; target?: string };

export interface TableflowTopicConfig {
  retention_ms?: string;
  data_retention_ms?: string;
  record_failure_strategy?: 'SUSPEND' | 'SKIP';
  error_handling?: TableflowErrorHandling;
  metadata_column_naming_scheme?: 'DEFAULT' | 'PORTABLE';
}

export interface TableflowTopicSpec {
  display_name: string;
  suspended?: boolean;
  config?: TableflowTopicConfig;
  storage: TableflowStorage;
  table_formats?: TableflowTableFormat[];
  environment: TableflowObjectReference;
  kafka_cluster: TableflowObjectReference;
}

export interface TableflowCatalogSyncStatus {
  catalog_integration_id?: string;
  catalog_type?: 'AWS_GLUE' | 'SNOWFLAKE' | 'UNITY' | 'BIG_LAKE_METASTORE' | string;
  sync_status?: 'PENDING' | 'SYNCED' | 'FAILED' | 'DISCONNECTED' | string;
  error_message?: string | null;
}

export interface TableflowFailingTableFormat {
  format: TableflowTableFormat;
  error_message: string;
}

export interface TableflowTopicStatus {
  phase?: TableflowLifecyclePhase;
  error_message?: string;
  catalog_sync_statuses?: TableflowCatalogSyncStatus[];
  failing_table_formats?: TableflowFailingTableFormat[];
  write_mode?: TableflowWriteMode;
}

export interface TableflowTopic {
  api_version?: 'tableflow/v1';
  kind?: 'TableflowTopic';
  metadata?: TableflowResourceMetadata;
  spec: TableflowTopicSpec;
  status?: TableflowTopicStatus;
}

export interface TableflowTopicScope {
  displayName: string;
  environment: string;
  kafkaCluster: string;
}

export interface TableflowTopicListParams {
  environment: string;
  kafkaCluster: string;
  tableFormats?: TableflowTableFormat[];
  /** Requested items per page, an integer from 1 through 100. */
  pageSize?: number;
  pageToken?: string;
}

export type TableflowTopicCreate = Pick<TableflowTopic, 'spec'>;
export type TableflowTopicPatchSpec = Partial<Pick<TableflowTopicSpec, 'config' | 'table_formats'>> & {
  suspended?: false;
};
export type TableflowTopicPatch = { spec: TableflowTopicPatchSpec };

export type TableflowCatalogIntegrationConfig =
  | {
      kind: 'AwsGlue';
      provider_integration_id: string;
      custom_database?: string;
    }
  | {
      kind: 'Snowflake';
      endpoint: string;
      client_id: string;
      client_secret: string;
      warehouse: string;
      allowed_scope: string;
      custom_namespace?: string;
    }
  | {
      kind: 'Unity';
      workspace_endpoint: string;
      catalog_name: string;
      client_id: string;
      client_secret: string;
      custom_schema?: string;
    }
  | {
      kind: 'BigLakeMetastore';
      provider_integration_id: string;
      gcp_project_id: string;
      catalog_name: string;
      custom_namespace?: string;
    };

export interface TableflowCatalogIntegrationSpec {
  display_name: string;
  config: TableflowCatalogIntegrationConfig;
  suspended?: boolean;
  environment: TableflowObjectReference;
  kafka_cluster: TableflowObjectReference;
}

export interface TableflowCatalogIntegrationStatus {
  phase?: 'PENDING' | 'CONNECTED' | 'FAILED';
  error_message?: string;
  last_sync_at?: string;
}

export interface TableflowCatalogIntegration {
  api_version?: 'tableflow/v1';
  kind?: 'CatalogIntegration';
  id: string;
  metadata?: TableflowResourceMetadata;
  spec: TableflowCatalogIntegrationSpec;
  status?: TableflowCatalogIntegrationStatus;
}

export interface TableflowCatalogIntegrationScope {
  id: string;
  environment: string;
  kafkaCluster: string;
}

export interface TableflowCatalogIntegrationListParams {
  environment: string;
  kafkaCluster: string;
  /** Requested items per page, an integer from 1 through 100. */
  pageSize?: number;
  pageToken?: string;
}

export type TableflowCatalogIntegrationCreate = Pick<TableflowCatalogIntegration, 'spec'>;
export type TableflowCatalogIntegrationUpdateConfig =
  | { kind: 'AwsGlue'; custom_database?: string }
  | {
      kind: 'Snowflake';
      endpoint?: string;
      client_id?: string;
      client_secret?: string;
      warehouse?: string;
      allowed_scope?: string;
      custom_namespace?: string;
    }
  | {
      kind: 'Unity';
      workspace_endpoint?: string;
      catalog_name?: string;
      client_id?: string;
      client_secret?: string;
      custom_schema?: string;
    }
  | { kind: 'BigLakeMetastore'; custom_namespace?: string };
export type TableflowCatalogIntegrationPatchSpec = Partial<
  Pick<TableflowCatalogIntegrationSpec, 'display_name' | 'suspended'>
> & {
  config?: TableflowCatalogIntegrationUpdateConfig;
};
export type TableflowCatalogIntegrationPatch = { spec: TableflowCatalogIntegrationPatchSpec };

export interface TableflowApiIssue {
  id?: string;
  status?: string;
  code?: string;
  title?: string;
  detail?: string;
  source?: {
    pointer?: string;
    parameter?: string;
  };
  error_code?: number;
  message?: string | null;
}

export class TableflowCloudClient {
  readonly #baseUrl: URL;
  readonly #authorization: string;
  readonly #fetch: typeof fetch;
  readonly #headers: Headers;
  readonly #timeoutMs: number;
  readonly #maxPages: number;

  constructor(options: TableflowCloudClientOptions) {
    if (!options.apiKey.trim() || !options.apiSecret.trim()) {
      throw new TypeError('Confluent Cloud API key and secret are required.');
    }

    const baseUrl = options.baseUrl ?? DEFAULT_BASE_URL;
    this.#baseUrl = new URL(baseUrl);
    if (this.#baseUrl.protocol !== 'https:' && this.#baseUrl.protocol !== 'http:') {
      throw new TypeError('The API base URL must use HTTP or HTTPS.');
    }
    if (this.#baseUrl.username || this.#baseUrl.password || baseUrl.includes('?') || baseUrl.includes('#')) {
      throw new TypeError('The API base URL must not include credentials, a query, or a fragment.');
    }
    this.#baseUrl.pathname = this.#baseUrl.pathname.replace(/\/+$/, '');
    this.#authorization = `Basic ${Buffer.from(`${options.apiKey}:${options.apiSecret}`, 'utf8').toString('base64')}`;
    this.#fetch = options.fetch ?? fetch;
    this.#headers = new Headers(options.headers);
    this.#timeoutMs = options.timeoutMs ?? 30_000;
    this.#maxPages = options.maxPages ?? 1_000;
    if (!Number.isSafeInteger(this.#timeoutMs) || this.#timeoutMs < 1 || this.#timeoutMs > MAX_TIMER_MS) {
      throw new RangeError(`timeoutMs must be a positive integer up to ${MAX_TIMER_MS}.`);
    }
    if (!Number.isSafeInteger(this.#maxPages) || this.#maxPages < 1) {
      throw new RangeError('maxPages must be a positive integer.');
    }
  }

  async listRegions(
    params: TableflowRegionListParams = {},
    options: TableflowRequestOptions = {},
  ): Promise<TableflowResourceList<TableflowRegion>> {
    const query = regionFilters(params);
    appendPagination(query, params);
    return this.#listPage(`${API_PREFIX}/regions${queryString(query)}`, options);
  }

  async listAllRegions(
    params: Omit<TableflowRegionListParams, 'pageToken'> = {},
    options: TableflowRequestOptions = {},
  ): Promise<TableflowRegion[]> {
    return collectPages(this.regionPages(params, options));
  }

  regionPages(
    params: Omit<TableflowRegionListParams, 'pageToken'> = {},
    options: TableflowRequestOptions = {},
  ): AsyncGenerator<TableflowResourceList<TableflowRegion>> {
    return this.#pages<TableflowRegion>(`${API_PREFIX}/regions`, regionFilters(params), params.pageSize, {
      ...options,
    });
  }

  async listTopics(
    params: TableflowTopicListParams,
    options: TableflowRequestOptions = {},
  ): Promise<TableflowResourceList<TableflowTopic>> {
    const query = topicFilters(params);
    appendPagination(query, params);
    return this.#listPage(`${API_PREFIX}/tableflow-topics${queryString(query)}`, options);
  }

  async listAllTopics(
    params: Omit<TableflowTopicListParams, 'pageToken'>,
    options: TableflowRequestOptions = {},
  ): Promise<TableflowTopic[]> {
    return collectPages(this.topicPages(params, options));
  }

  topicPages(
    params: Omit<TableflowTopicListParams, 'pageToken'>,
    options: TableflowRequestOptions = {},
  ): AsyncGenerator<TableflowResourceList<TableflowTopic>> {
    return this.#pages<TableflowTopic>(
      `${API_PREFIX}/tableflow-topics`,
      topicFilters(params),
      params.pageSize,
      { ...options },
    );
  }

  async getTopic(scope: TableflowTopicScope, options: TableflowRequestOptions = {}): Promise<TableflowTopic> {
    return this.#request(
      `${API_PREFIX}/tableflow-topics/${resourceSegment(scope.displayName)}${queryString(requiredScopeQuery(scope.environment, scope.kafkaCluster))}`,
      { ...options, method: 'GET' },
    );
  }

  async createTopic(
    topic: TableflowTopicCreate,
    options: TableflowRequestOptions = {},
  ): Promise<TableflowTopic> {
    return this.#request(`${API_PREFIX}/tableflow-topics`, { ...options, method: 'POST', body: topic });
  }

  async updateTopic(
    scope: TableflowTopicScope,
    patch: TableflowTopicPatch,
    options: TableflowRequestOptions = {},
  ): Promise<TableflowTopic> {
    const scopeBody = requiredScopeBody(scope.environment, scope.kafkaCluster);
    return this.#request(`${API_PREFIX}/tableflow-topics/${resourceSegment(scope.displayName)}`, {
      ...options,
      method: 'PATCH',
      body: { ...patch, spec: { ...patch.spec, ...scopeBody } },
    });
  }

  async deleteTopic(scope: TableflowTopicScope, options: TableflowRequestOptions = {}): Promise<void> {
    await this.#request<void>(
      `${API_PREFIX}/tableflow-topics/${resourceSegment(scope.displayName)}${queryString(requiredScopeQuery(scope.environment, scope.kafkaCluster))}`,
      { ...options, method: 'DELETE' },
    );
  }

  async listCatalogIntegrations(
    params: TableflowCatalogIntegrationListParams,
    options: TableflowRequestOptions = {},
  ): Promise<TableflowResourceList<TableflowCatalogIntegration>> {
    const query = requiredScopeQuery(params.environment, params.kafkaCluster);
    appendPagination(query, params);
    return this.#listPage(`${API_PREFIX}/catalog-integrations${queryString(query)}`, options);
  }

  async listAllCatalogIntegrations(
    params: Omit<TableflowCatalogIntegrationListParams, 'pageToken'>,
    options: TableflowRequestOptions = {},
  ): Promise<TableflowCatalogIntegration[]> {
    return collectPages(this.catalogIntegrationPages(params, options));
  }

  catalogIntegrationPages(
    params: Omit<TableflowCatalogIntegrationListParams, 'pageToken'>,
    options: TableflowRequestOptions = {},
  ): AsyncGenerator<TableflowResourceList<TableflowCatalogIntegration>> {
    return this.#pages<TableflowCatalogIntegration>(
      `${API_PREFIX}/catalog-integrations`,
      requiredScopeQuery(params.environment, params.kafkaCluster),
      params.pageSize,
      { ...options },
    );
  }

  async getCatalogIntegration(
    scope: TableflowCatalogIntegrationScope,
    options: TableflowRequestOptions = {},
  ): Promise<TableflowCatalogIntegration> {
    return this.#request(
      `${API_PREFIX}/catalog-integrations/${resourceSegment(scope.id)}${queryString(requiredScopeQuery(scope.environment, scope.kafkaCluster))}`,
      { ...options, method: 'GET' },
    );
  }

  async createCatalogIntegration(
    integration: TableflowCatalogIntegrationCreate,
    options: TableflowRequestOptions = {},
  ): Promise<TableflowCatalogIntegration> {
    return this.#request(`${API_PREFIX}/catalog-integrations`, {
      ...options,
      method: 'POST',
      body: integration,
    });
  }

  async updateCatalogIntegration(
    scope: TableflowCatalogIntegrationScope,
    patch: TableflowCatalogIntegrationPatch,
    options: TableflowRequestOptions = {},
  ): Promise<TableflowCatalogIntegration> {
    const scopeBody = requiredScopeBody(scope.environment, scope.kafkaCluster);
    return this.#request(`${API_PREFIX}/catalog-integrations/${resourceSegment(scope.id)}`, {
      ...options,
      method: 'PATCH',
      body: { ...patch, spec: { ...patch.spec, ...scopeBody } },
    });
  }

  async deleteCatalogIntegration(
    scope: TableflowCatalogIntegrationScope,
    options: TableflowRequestOptions = {},
  ): Promise<void> {
    await this.#request<void>(
      `${API_PREFIX}/catalog-integrations/${resourceSegment(scope.id)}${queryString(requiredScopeQuery(scope.environment, scope.kafkaCluster))}`,
      { ...options, method: 'DELETE' },
    );
  }

  async #listPage<T>(
    path: string | URL,
    options: TableflowRequestOptions,
  ): Promise<TableflowResourceList<T>> {
    const page = await this.#request<TableflowResourceList<T>>(path, { ...options, method: 'GET' });
    if (
      !Array.isArray(page.data) ||
      typeof page.metadata !== 'object' ||
      page.metadata === null ||
      Array.isArray(page.metadata) ||
      (page.metadata.next !== undefined &&
        page.metadata.next !== null &&
        typeof page.metadata.next !== 'string')
    ) {
      throw new Error('Confluent Tableflow API returned an invalid list response.');
    }
    return page;
  }

  async *#pages<T>(
    endpointPath: string,
    filters: URLSearchParams,
    pageSize: number | undefined,
    options: TableflowRequestOptions,
  ): AsyncGenerator<TableflowResourceList<T>> {
    const first = new URLSearchParams(filters);
    if (pageSize !== undefined) appendPagination(first, { pageSize });
    const endpoint = apiUrl(this.#baseUrl, endpointPath);
    let url = new URL(endpoint);
    url.search = first.toString();
    const seen = new Set<string>();
    for (;;) {
      options.signal?.throwIfAborted();
      // Compare request identities while preserving the server's query order on the wire.
      const query = new URLSearchParams(url.searchParams);
      query.sort();
      const key = query.toString();
      if (seen.has(key)) throw new Error('Confluent Tableflow API returned a repeated pagination link.');
      if (seen.size >= this.#maxPages) {
        throw new Error(`Confluent Tableflow API pagination exceeded the ${this.#maxPages}-page limit.`);
      }
      seen.add(key);
      const page = await this.#listPage<T>(url, options);
      const next = page.metadata.next;
      yield page;
      options.signal?.throwIfAborted();
      const following = getNextPageUrl(next, endpoint);
      if (following === undefined) return;
      preserveListFilters(following, filters);
      url = following;
    }
  }

  async #request<T>(
    path: string | URL,
    request: { method: string; body?: unknown; signal?: AbortSignal },
  ): Promise<T> {
    request.signal?.throwIfAborted();
    const url = path instanceof URL ? new URL(path.href) : apiUrl(this.#baseUrl, path);
    const headers = new Headers(this.#headers);
    headers.set('authorization', this.#authorization);
    headers.set('accept', 'application/json');
    const init: RequestInit = { method: request.method, headers };
    if (request.body !== undefined) {
      headers.set('content-type', 'application/json');
      init.body = JSON.stringify(request.body);
    }
    const controller = new AbortController();
    init.signal = request.signal ? AbortSignal.any([request.signal, controller.signal]) : controller.signal;
    const timer = setTimeout(
      () => controller.abort(new DOMException('Request timed out', 'TimeoutError')),
      this.#timeoutMs,
    );
    let response: Response;
    let responseText: string;
    try {
      response = await fetchSameOrigin(this.#fetch, url, init);
      if (response.status === 204 && request.method === 'DELETE') return undefined as T;
      responseText = await readResponseText(response, init.signal);
    } catch (cause) {
      if (controller.signal.aborted && !request.signal?.aborted) {
        throw new Error(
          `Confluent Tableflow API request timed out after ${this.#timeoutMs} ms: ${url.href}`,
          { cause },
        );
      }
      throw cause;
    } finally {
      clearTimeout(timer);
    }
    let payload: unknown;
    if (responseText) {
      try {
        payload = JSON.parse(responseText);
      } catch {
        payload = undefined;
      }
    }

    if (!response.ok) {
      const errors = getApiIssues(payload);
      throw new TableflowApiError(response.status, errors, responseText, response.headers);
    }

    if (request.method === 'DELETE' && !responseText) return undefined as T;
    if (typeof payload !== 'object' || payload === null || Array.isArray(payload)) {
      throw new Error(`Confluent Tableflow API returned an invalid JSON response (HTTP ${response.status}).`);
    }
    return payload as T;
  }
}

async function collectPages<T>(pages: AsyncIterable<TableflowResourceList<T>>): Promise<T[]> {
  const data: T[] = [];
  for await (const page of pages) {
    for (const item of page.data) data.push(item);
  }
  return data;
}

function regionFilters(params: TableflowRegionListParams): URLSearchParams {
  const query = new URLSearchParams();
  if (params.cloud) query.set('cloud', params.cloud);
  return query;
}

function topicFilters(params: TableflowTopicListParams): URLSearchParams {
  const query = requiredScopeQuery(params.environment, params.kafkaCluster);
  for (const format of params.tableFormats ?? []) query.append('spec.table_formats', format);
  return query;
}

function preserveListFilters(url: URL, filters: URLSearchParams): void {
  for (const key of new Set(filters.keys())) {
    const expected = filters.getAll(key);
    const actual = url.searchParams.getAll(key);
    if (actual.length === 0) {
      for (const value of expected) url.searchParams.append(key, value);
    } else if (JSON.stringify(actual.sort()) !== JSON.stringify(expected.sort())) {
      throw new Error(`Confluent Tableflow API next link changed the '${key}' filter.`);
    }
  }
}

function appendPagination(query: URLSearchParams, params: { pageSize?: number; pageToken?: string }): void {
  if (params.pageSize !== undefined) {
    if (!Number.isInteger(params.pageSize) || params.pageSize < 1 || params.pageSize > 100) {
      throw new RangeError('pageSize must be an integer between 1 and 100.');
    }
    query.set('page_size', String(params.pageSize));
  }
  if (params.pageToken) query.set('page_token', params.pageToken);
}

function requiredScopeQuery(environment: string, kafkaCluster: string): URLSearchParams {
  validateScope(environment, kafkaCluster);
  return new URLSearchParams({ environment, 'spec.kafka_cluster': kafkaCluster });
}

function requiredScopeBody(
  environment: string,
  kafkaCluster: string,
): Pick<TableflowTopicSpec, 'environment' | 'kafka_cluster'> {
  validateScope(environment, kafkaCluster);
  return {
    environment: { id: environment },
    kafka_cluster: { id: kafkaCluster, environment },
  };
}

function validateScope(environment: string, kafkaCluster: string): void {
  if (!environment.trim() || !kafkaCluster.trim()) {
    throw new TypeError('environment and kafkaCluster are required.');
  }
}

function queryString(query: URLSearchParams): string {
  const value = query.toString();
  return value ? `?${value}` : '';
}

function apiUrl(baseUrl: URL, path: string): URL {
  return new URL(`${baseUrl.toString().replace(/\/$/u, '')}${path}`);
}

function getNextPageUrl(next: string | null | undefined, endpointUrl: URL): URL | undefined {
  if (next === null || next === undefined || next === '') return undefined;
  const url = new URL(next, endpointUrl);
  if (url.origin !== endpointUrl.origin || url.username || url.password) {
    throw new Error('Confluent Tableflow API next link must use the configured API origin.');
  }
  if (url.pathname !== endpointUrl.pathname) {
    throw new Error('Confluent Tableflow API next link must use the current list endpoint.');
  }
  return url;
}

function getApiIssues(payload: unknown): TableflowApiIssue[] {
  if (typeof payload !== 'object' || payload === null || !('errors' in payload)) return [];
  const errors = payload.errors;
  if (!Array.isArray(errors)) return [];
  return errors.filter((error): error is TableflowApiIssue => typeof error === 'object' && error !== null);
}
