import { Buffer } from 'node:buffer';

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
  headers?: HeadersInit;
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
  | { mode: 'SUSPEND' }
  | { mode: 'SKIP' }
  | { mode: 'LOG'; target?: string };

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
  pageSize?: number;
  pageToken?: string;
}

export type TableflowTopicCreate = Pick<TableflowTopic, 'spec'>;
export type TableflowTopicPatch = {
  api_version?: 'tableflow/v1';
  kind?: 'TableflowTopic';
  spec: Partial<TableflowTopicSpec>;
};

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
  pageSize?: number;
  pageToken?: string;
}

export type TableflowCatalogIntegrationCreate = Pick<TableflowCatalogIntegration, 'spec'>;
export type TableflowCatalogIntegrationPatch = {
  api_version?: 'tableflow/v1';
  kind?: 'CatalogIntegration';
  spec: Partial<TableflowCatalogIntegrationSpec>;
};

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

export class TableflowApiError extends Error {
  readonly errors: TableflowApiIssue[];
  readonly requestId: string | undefined;
  readonly retryAfter: number | undefined;
  readonly rateLimit: {
    limit: number | undefined;
    remaining: number | undefined;
    resetSeconds: number | undefined;
  };

  constructor(
    readonly status: number,
    errors: TableflowApiIssue[],
    responseText: string,
    headers: Headers,
  ) {
    const detail = errors
      .map((issue) => issue.detail ?? issue.title ?? issue.message ?? issue.code)
      .filter((value): value is string => Boolean(value))
      .join('; ');
    super(detail || responseText || `Confluent Tableflow API returned HTTP ${status}`);
    this.name = 'TableflowApiError';
    this.errors = errors;
    this.requestId = headers.get('x-request-id') ?? undefined;
    this.retryAfter = parseHeaderNumber(headers.get('retry-after'));
    this.rateLimit = {
      limit: parseHeaderNumber(headers.get('x-ratelimit-limit')),
      remaining: parseHeaderNumber(headers.get('x-ratelimit-remaining')),
      resetSeconds: parseHeaderNumber(headers.get('x-ratelimit-reset')),
    };
  }
}

export class TableflowCloudClient {
  readonly #baseUrl: URL;
  readonly #authorization: string;
  readonly #fetch: typeof fetch;
  readonly #headers: Headers;

  constructor(options: TableflowCloudClientOptions) {
    if (!options.apiKey.trim() || !options.apiSecret.trim()) {
      throw new TypeError('Confluent Cloud API key and secret are required.');
    }

    this.#baseUrl = new URL(options.baseUrl ?? DEFAULT_BASE_URL);
    if (this.#baseUrl.protocol !== 'https:' && this.#baseUrl.protocol !== 'http:') {
      throw new TypeError('The API base URL must use HTTP or HTTPS.');
    }
    this.#baseUrl.pathname = this.#baseUrl.pathname.replace(/\/+$/, '');
    this.#authorization = `Basic ${Buffer.from(`${options.apiKey}:${options.apiSecret}`, 'utf8').toString('base64')}`;
    this.#fetch = options.fetch ?? fetch;
    this.#headers = new Headers(options.headers);
  }

  async listRegions(
    params: TableflowRegionListParams = {},
    options: TableflowRequestOptions = {},
  ): Promise<TableflowResourceList<TableflowRegion>> {
    const query = new URLSearchParams();
    if (params.cloud) query.set('cloud', params.cloud);
    appendPagination(query, params);
    return this.#request(`${API_PREFIX}/regions${queryString(query)}`, { method: 'GET', ...options });
  }

  async listAllRegions(
    params: Omit<TableflowRegionListParams, 'pageToken'> = {},
    options: TableflowRequestOptions = {},
  ): Promise<TableflowRegion[]> {
    return this.#listAll((pageToken) => this.listRegions({
      ...params,
      ...(pageToken === undefined ? {} : { pageToken }),
    }, options));
  }

  async listTopics(
    params: TableflowTopicListParams,
    options: TableflowRequestOptions = {},
  ): Promise<TableflowResourceList<TableflowTopic>> {
    const query = requiredScopeQuery(params.environment, params.kafkaCluster);
    if (params.tableFormats) {
      for (const format of params.tableFormats) query.append('spec.table_formats', format);
    }
    appendPagination(query, params);
    return this.#request(`${API_PREFIX}/tableflow-topics${queryString(query)}`, { method: 'GET', ...options });
  }

  async listAllTopics(
    params: Omit<TableflowTopicListParams, 'pageToken'>,
    options: TableflowRequestOptions = {},
  ): Promise<TableflowTopic[]> {
    return this.#listAll((pageToken) => this.listTopics({
      ...params,
      ...(pageToken === undefined ? {} : { pageToken }),
    }, options));
  }

  async getTopic(
    scope: TableflowTopicScope,
    options: TableflowRequestOptions = {},
  ): Promise<TableflowTopic> {
    return this.#request(
      `${API_PREFIX}/tableflow-topics/${encodeURIComponent(scope.displayName)}${queryString(requiredScopeQuery(scope.environment, scope.kafkaCluster))}`,
      { method: 'GET', ...options },
    );
  }

  async createTopic(
    topic: TableflowTopicCreate,
    options: TableflowRequestOptions = {},
  ): Promise<TableflowTopic> {
    return this.#request(`${API_PREFIX}/tableflow-topics`, { method: 'POST', body: topic, ...options });
  }

  async updateTopic(
    scope: TableflowTopicScope,
    patch: TableflowTopicPatch,
    options: TableflowRequestOptions = {},
  ): Promise<TableflowTopic> {
    return this.#request(
      `${API_PREFIX}/tableflow-topics/${encodeURIComponent(scope.displayName)}${queryString(requiredScopeQuery(scope.environment, scope.kafkaCluster))}`,
      { method: 'PATCH', body: patch, ...options },
    );
  }

  async deleteTopic(
    scope: TableflowTopicScope,
    options: TableflowRequestOptions = {},
  ): Promise<void> {
    await this.#request<void>(
      `${API_PREFIX}/tableflow-topics/${encodeURIComponent(scope.displayName)}${queryString(requiredScopeQuery(scope.environment, scope.kafkaCluster))}`,
      { method: 'DELETE', ...options },
    );
  }

  async listCatalogIntegrations(
    params: TableflowCatalogIntegrationListParams,
    options: TableflowRequestOptions = {},
  ): Promise<TableflowResourceList<TableflowCatalogIntegration>> {
    const query = requiredScopeQuery(params.environment, params.kafkaCluster);
    appendPagination(query, params);
    return this.#request(`${API_PREFIX}/catalog-integrations${queryString(query)}`, { method: 'GET', ...options });
  }

  async listAllCatalogIntegrations(
    params: Omit<TableflowCatalogIntegrationListParams, 'pageToken'>,
    options: TableflowRequestOptions = {},
  ): Promise<TableflowCatalogIntegration[]> {
    return this.#listAll((pageToken) => this.listCatalogIntegrations({
      ...params,
      ...(pageToken === undefined ? {} : { pageToken }),
    }, options));
  }

  async getCatalogIntegration(
    scope: TableflowCatalogIntegrationScope,
    options: TableflowRequestOptions = {},
  ): Promise<TableflowCatalogIntegration> {
    return this.#request(
      `${API_PREFIX}/catalog-integrations/${encodeURIComponent(scope.id)}${queryString(requiredScopeQuery(scope.environment, scope.kafkaCluster))}`,
      { method: 'GET', ...options },
    );
  }

  async createCatalogIntegration(
    integration: TableflowCatalogIntegrationCreate,
    options: TableflowRequestOptions = {},
  ): Promise<TableflowCatalogIntegration> {
    return this.#request(`${API_PREFIX}/catalog-integrations`, { method: 'POST', body: integration, ...options });
  }

  async updateCatalogIntegration(
    scope: TableflowCatalogIntegrationScope,
    patch: TableflowCatalogIntegrationPatch,
    options: TableflowRequestOptions = {},
  ): Promise<TableflowCatalogIntegration> {
    return this.#request(
      `${API_PREFIX}/catalog-integrations/${encodeURIComponent(scope.id)}${queryString(requiredScopeQuery(scope.environment, scope.kafkaCluster))}`,
      { method: 'PATCH', body: patch, ...options },
    );
  }

  async deleteCatalogIntegration(
    scope: TableflowCatalogIntegrationScope,
    options: TableflowRequestOptions = {},
  ): Promise<void> {
    await this.#request<void>(
      `${API_PREFIX}/catalog-integrations/${encodeURIComponent(scope.id)}${queryString(requiredScopeQuery(scope.environment, scope.kafkaCluster))}`,
      { method: 'DELETE', ...options },
    );
  }

  async #listAll<T>(
    loadPage: (pageToken?: string) => Promise<TableflowResourceList<T>>,
  ): Promise<T[]> {
    const data: T[] = [];
    const seenTokens = new Set<string>();
    let pageToken: string | undefined;

    for (;;) {
      const page = await loadPage(pageToken);
      data.push(...page.data);
      pageToken = getPageToken(page.metadata.next, this.#baseUrl);
      if (!pageToken) return data;
      if (seenTokens.has(pageToken)) {
        throw new Error('Confluent Tableflow API returned a repeated pagination token.');
      }
      seenTokens.add(pageToken);
    }
  }

  async #request<T>(
    path: string,
    request: { method: string; body?: unknown; signal?: AbortSignal },
  ): Promise<T> {
    const url = new URL(`${this.#baseUrl.toString().replace(/\/$/, '')}${path}`);
    const headers = new Headers(this.#headers);
    headers.set('authorization', this.#authorization);
    headers.set('accept', 'application/json');
    const init: RequestInit = { method: request.method, headers };
    if (request.body !== undefined) {
      headers.set('content-type', 'application/json');
      init.body = JSON.stringify(request.body);
    }
    if (request.signal) init.signal = request.signal;

    const response = await this.#fetch(url, init);
    if (response.status === 204) return undefined as T;

    const responseText = await response.text();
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

    return payload as T;
  }
}

function appendPagination(
  query: URLSearchParams,
  params: { pageSize?: number; pageToken?: string },
): void {
  if (params.pageSize !== undefined) {
    if (!Number.isInteger(params.pageSize) || params.pageSize < 1 || params.pageSize > 100) {
      throw new RangeError('pageSize must be an integer between 1 and 100.');
    }
    query.set('page_size', String(params.pageSize));
  }
  if (params.pageToken) query.set('page_token', params.pageToken);
}

function requiredScopeQuery(environment: string, kafkaCluster: string): URLSearchParams {
  if (!environment.trim() || !kafkaCluster.trim()) {
    throw new TypeError('environment and kafkaCluster are required.');
  }
  return new URLSearchParams({ environment, 'spec.kafka_cluster': kafkaCluster });
}

function queryString(query: URLSearchParams): string {
  const value = query.toString();
  return value ? `?${value}` : '';
}

function getPageToken(next: string | null | undefined, baseUrl: URL): string | undefined {
  if (!next) return undefined;
  return new URL(next, baseUrl).searchParams.get('page_token') ?? undefined;
}

function getApiIssues(payload: unknown): TableflowApiIssue[] {
  if (typeof payload !== 'object' || payload === null || !('errors' in payload)) return [];
  const errors = payload.errors;
  if (!Array.isArray(errors)) return [];
  return errors.filter((error): error is TableflowApiIssue => typeof error === 'object' && error !== null);
}

function parseHeaderNumber(value: string | null): number | undefined {
  if (value === null) return undefined;
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : undefined;
}
