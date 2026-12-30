import { Buffer } from 'node:buffer';
import { setTimeout as delay } from 'node:timers/promises';
import { TableflowError } from '../errors.js';
import {
  fetchSameOrigin,
  HttpRedirectError,
  isPermanentConnectionFailure,
  MAX_TIMER_MS,
  resourceSegment,
} from '../http.js';

export interface SchemaRegistryClientOptions {
  baseUrl: string;
  headers?: Readonly<Record<string, string>>;
  basicAuth?: { username: string; password: string };
  bearerToken?: string;
  fetch?: typeof fetch;
  timeoutMs?: number;
  maxRetries?: number;
  latestSchemaCacheMs?: number;
}

export interface SchemaLookupResponse {
  schema: string;
  schemaType?: 'AVRO' | 'JSON' | 'PROTOBUF';
  references?: SchemaReference[];
}

export interface SchemaReference {
  name: string;
  subject: string;
  version: number;
}

export interface SchemaSubjectVersion {
  subject: string;
  version: number;
}

export interface LatestSchemaResponse extends SchemaLookupResponse {
  id: number;
  subject: string;
  version: number;
}

export interface SchemaSubjectVersionResponse extends SchemaLookupResponse {
  id: number;
  subject: string;
  version: number;
}

/** @internal */
export class SchemaRegistrySchemaNotFoundError extends TableflowError {
  constructor(message: string, url: string) {
    super('SCHEMA_REGISTRY_NOT_FOUND', message, { status: 404, url });
  }
}

export class SchemaRegistryClient {
  readonly #baseUrl: URL;
  readonly #headers: Readonly<Record<string, string>>;
  readonly #fetch: typeof fetch;
  readonly #timeoutMs: number;
  readonly #maxRetries: number;
  readonly #latestSchemaCacheMs: number;
  readonly #latestSchemas = new Map<string, { response: LatestSchemaResponse; expiresAt: number }>();

  constructor(options: SchemaRegistryClientOptions) {
    if (typeof options.baseUrl !== 'string' || !options.baseUrl.trim()) {
      throw new TableflowError('INVALID_CONFIG', 'Schema Registry URL must be non-empty');
    }
    if (options.basicAuth && options.bearerToken) {
      throw new TableflowError('INVALID_CONFIG', 'Choose Schema Registry basic auth or bearer token');
    }
    if (
      options.basicAuth &&
      (typeof options.basicAuth.username !== 'string' ||
        typeof options.basicAuth.password !== 'string' ||
        !options.basicAuth.username)
    ) {
      throw new TableflowError('INVALID_CONFIG', 'Schema Registry basic auth needs a username and password');
    }
    if (
      options.bearerToken !== undefined &&
      (typeof options.bearerToken !== 'string' || !options.bearerToken.trim())
    ) {
      throw new TableflowError('INVALID_CONFIG', 'Schema Registry bearer token must be non-empty');
    }
    const timeoutMs = options.timeoutMs ?? 10_000;
    const maxRetries = options.maxRetries ?? 3;
    const latestSchemaCacheMs = options.latestSchemaCacheMs ?? 0;
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > MAX_TIMER_MS) {
      throw new TableflowError(
        'INVALID_CONFIG',
        `Schema Registry timeout must be from 1 to ${MAX_TIMER_MS} ms`,
      );
    }
    if (!Number.isSafeInteger(maxRetries) || maxRetries < 0 || maxRetries > 10) {
      throw new TableflowError(
        'INVALID_CONFIG',
        'Schema Registry maxRetries must be an integer from 0 to 10',
      );
    }
    if (!Number.isSafeInteger(latestSchemaCacheMs) || latestSchemaCacheMs < 0) {
      throw new TableflowError(
        'INVALID_CONFIG',
        'Schema Registry latest schema cache must be a non-negative integer',
      );
    }
    this.#timeoutMs = timeoutMs;
    this.#maxRetries = maxRetries;
    this.#latestSchemaCacheMs = latestSchemaCacheMs;
    let baseUrl: URL;
    try {
      baseUrl = new URL(options.baseUrl);
    } catch (cause) {
      throw new TableflowError('INVALID_CONFIG', 'Schema Registry URL must be valid', { cause });
    }
    if (baseUrl.protocol !== 'http:' && baseUrl.protocol !== 'https:') {
      throw new TableflowError('INVALID_CONFIG', 'Schema Registry URL must use HTTP or HTTPS');
    }
    if (baseUrl.username || baseUrl.password || baseUrl.search || baseUrl.hash) {
      throw new TableflowError(
        'INVALID_CONFIG',
        'Schema Registry URL must not include credentials, a query, or a fragment',
      );
    }
    baseUrl.pathname = `${baseUrl.pathname.replace(/\/+$/u, '')}/`;
    this.#baseUrl = baseUrl;
    const authorization = options.bearerToken
      ? `Bearer ${options.bearerToken}`
      : options.basicAuth
        ? `Basic ${Buffer.from(`${options.basicAuth.username}:${options.basicAuth.password}`).toString('base64')}`
        : undefined;
    this.#headers = {
      Accept: 'application/vnd.schemaregistry.v1+json, application/json',
      ...(authorization ? { Authorization: authorization } : {}),
      ...options.headers,
    };
    this.#fetch = options.fetch ?? fetch;
  }

  async getSchemaById(id: number, signal?: AbortSignal): Promise<SchemaLookupResponse> {
    const response = await this.#request<unknown>(`/schemas/ids/${this.#schemaId(id)}`, signal);
    if (typeof response !== 'object' || response === null || Array.isArray(response)) {
      throw new TableflowError(
        'SCHEMA_REGISTRY_INVALID',
        'Schema Registry returned an invalid schema response',
      );
    }
    return this.#schemaFields(response as Record<string, unknown>);
  }

  async getVersionsById(id: number, signal?: AbortSignal): Promise<SchemaSubjectVersion[]> {
    const response = await this.#request<unknown>(`/schemas/ids/${this.#schemaId(id)}/versions`, signal);
    if (!Array.isArray(response)) {
      throw new TableflowError('SCHEMA_REGISTRY_INVALID', 'Schema Registry returned invalid schema versions');
    }
    return response.map((value) => {
      if (typeof value !== 'object' || value === null || Array.isArray(value)) {
        throw new TableflowError(
          'SCHEMA_REGISTRY_INVALID',
          'Schema Registry returned an invalid subject version',
        );
      }
      const entry = value as Record<string, unknown>;
      if (
        typeof entry['subject'] !== 'string' ||
        !entry['subject'] ||
        !Number.isSafeInteger(entry['version']) ||
        (entry['version'] as number) < 1
      ) {
        throw new TableflowError(
          'SCHEMA_REGISTRY_INVALID',
          'Schema Registry returned an invalid subject version',
        );
      }
      return { subject: entry['subject'], version: entry['version'] as number };
    });
  }

  async getVersionsBySubject(subject: string, signal?: AbortSignal): Promise<number[]> {
    const response = await this.#request<unknown>(`/subjects/${resourceSegment(subject)}/versions`, signal);
    if (
      !Array.isArray(response) ||
      !response.every((version) => Number.isSafeInteger(version) && (version as number) > 0)
    ) {
      throw new TableflowError(
        'SCHEMA_REGISTRY_INVALID',
        'Schema Registry returned invalid subject versions',
      );
    }
    return [...(response as number[])].sort((left, right) => left - right);
  }

  async getLatestSchemaBySubject(
    subject: string,
    signal?: AbortSignal,
    options: { refresh?: boolean } = {},
  ): Promise<LatestSchemaResponse> {
    signal?.throwIfAborted();
    const cached = this.#latestSchemas.get(subject);
    if (!options.refresh && cached && cached.expiresAt > Date.now()) return cached.response;
    const response = await this.#request<unknown>(
      `/subjects/${resourceSegment(subject)}/versions/latest`,
      signal,
    );
    if (typeof response !== 'object' || response === null || Array.isArray(response)) {
      throw new TableflowError(
        'SCHEMA_REGISTRY_INVALID',
        'Schema Registry returned an invalid latest schema',
      );
    }
    const schema = response as Record<string, unknown>;
    if (
      schema['subject'] !== subject ||
      !Number.isSafeInteger(schema['id']) ||
      (schema['id'] as number) < 0 ||
      !Number.isSafeInteger(schema['version']) ||
      (schema['version'] as number) < 1
    ) {
      throw new TableflowError(
        'SCHEMA_REGISTRY_INVALID',
        'Schema Registry returned an invalid latest schema',
      );
    }
    const latest: LatestSchemaResponse = {
      ...this.#schemaFields(schema),
      id: schema['id'] as number,
      subject: schema['subject'],
      version: schema['version'] as number,
    };
    if (this.#latestSchemaCacheMs > 0) {
      this.#latestSchemas.set(subject, {
        response: latest,
        expiresAt: Date.now() + this.#latestSchemaCacheMs,
      });
    }
    return latest;
  }

  async getSchemaBySubjectVersion(
    subject: string,
    version: number,
    signal?: AbortSignal,
  ): Promise<SchemaSubjectVersionResponse> {
    if (!Number.isSafeInteger(version) || version < 1) {
      throw new TableflowError('INVALID_CONFIG', `Invalid Schema Registry version ${version}`);
    }
    const response = await this.#request<unknown>(
      `/subjects/${resourceSegment(subject)}/versions/${version}`,
      signal,
    );
    if (typeof response !== 'object' || response === null || Array.isArray(response)) {
      throw new TableflowError(
        'SCHEMA_REGISTRY_INVALID',
        'Schema Registry returned an invalid schema version',
      );
    }
    const schema = response as Record<string, unknown>;
    if (
      typeof schema['subject'] !== 'string' ||
      schema['subject'] !== subject ||
      !Number.isSafeInteger(schema['id']) ||
      (schema['id'] as number) < 0 ||
      !Number.isSafeInteger(schema['version']) ||
      schema['version'] !== version
    ) {
      throw new TableflowError(
        'SCHEMA_REGISTRY_INVALID',
        'Schema Registry returned an invalid schema version',
      );
    }
    return {
      ...this.#schemaFields(schema),
      id: schema['id'] as number,
      subject: schema['subject'],
      version: schema['version'] as number,
    };
  }

  async checkCompatibility(
    subject: string,
    previousVersion: number,
    candidate: SchemaLookupResponse,
    signal?: AbortSignal,
  ): Promise<boolean> {
    if (!Number.isSafeInteger(previousVersion) || previousVersion < 1) {
      throw new TableflowError('INVALID_CONFIG', 'Schema Registry version must be a positive integer');
    }
    const response = await this.#request<unknown>(
      `/compatibility/subjects/${resourceSegment(subject)}/versions/${previousVersion}`,
      signal,
      {
        schema: candidate.schema,
        ...(candidate.schemaType === undefined ? {} : { schemaType: candidate.schemaType }),
        ...(candidate.references === undefined ? {} : { references: candidate.references }),
      },
    );
    if (
      typeof response !== 'object' ||
      response === null ||
      typeof (response as Record<string, unknown>)['is_compatible'] !== 'boolean'
    ) {
      throw new TableflowError('SCHEMA_REGISTRY_INVALID', 'Schema Registry returned invalid compatibility');
    }
    return (response as { is_compatible: boolean }).is_compatible;
  }

  #schemaFields(schema: Record<string, unknown>): SchemaLookupResponse {
    if (typeof schema['schema'] !== 'string') {
      throw new TableflowError('SCHEMA_REGISTRY_INVALID', 'Schema Registry response has no schema text');
    }
    const schemaType = schema['schemaType'];
    if (
      schemaType !== undefined &&
      schemaType !== 'AVRO' &&
      schemaType !== 'JSON' &&
      schemaType !== 'PROTOBUF'
    ) {
      throw new TableflowError('SCHEMA_REGISTRY_INVALID', 'Schema Registry returned an unknown schema type');
    }
    const rawReferences = schema['references'];
    if (rawReferences !== undefined && !Array.isArray(rawReferences)) {
      throw new TableflowError(
        'SCHEMA_REGISTRY_INVALID',
        'Schema Registry returned invalid schema references',
      );
    }
    const references = rawReferences?.map((value): SchemaReference => {
      if (typeof value !== 'object' || value === null || Array.isArray(value)) {
        throw new TableflowError(
          'SCHEMA_REGISTRY_INVALID',
          'Schema Registry returned an invalid schema reference',
        );
      }
      const reference = value as Record<string, unknown>;
      if (
        typeof reference['name'] !== 'string' ||
        !reference['name'] ||
        typeof reference['subject'] !== 'string' ||
        !reference['subject'] ||
        !Number.isSafeInteger(reference['version']) ||
        (reference['version'] as number) < 1
      ) {
        throw new TableflowError(
          'SCHEMA_REGISTRY_INVALID',
          'Schema Registry returned an invalid schema reference',
        );
      }
      return {
        name: reference['name'],
        subject: reference['subject'],
        version: reference['version'] as number,
      };
    });
    return {
      schema: schema['schema'],
      ...(schemaType !== undefined && { schemaType }),
      ...(references !== undefined && { references }),
    };
  }

  async #request<T>(path: string, signal?: AbortSignal, body?: SchemaLookupResponse): Promise<T> {
    const url = new URL(path.replace(/^\//u, ''), this.#baseUrl);
    for (let attempt = 0; attempt <= this.#maxRetries; attempt += 1) {
      signal?.throwIfAborted();
      const timeoutSignal = AbortSignal.timeout(this.#timeoutMs);
      const requestSignal = signal ? AbortSignal.any([signal, timeoutSignal]) : timeoutSignal;
      let response: Response;
      try {
        response = await fetchSameOrigin(this.#fetch, url, {
          headers:
            body === undefined ? this.#headers : { ...this.#headers, 'Content-Type': 'application/json' },
          ...(body === undefined ? {} : { method: 'POST', body: JSON.stringify(body) }),
          signal: requestSignal,
        });
      } catch (cause) {
        if (signal?.aborted) throw signal.reason ?? cause;
        if (cause instanceof HttpRedirectError) {
          throw new TableflowError('MATERIALIZATION_FAILED', cause.message, { cause });
        }
        if (isPermanentConnectionFailure(cause)) {
          throw new TableflowError(
            'MATERIALIZATION_FAILED',
            'Schema Registry connection configuration failed',
            {
              cause,
              url: url.href,
            },
          );
        }
        if (attempt >= this.#maxRetries) {
          throw new TableflowError(
            'MATERIALIZATION_FAILED',
            `Schema Registry request failed after ${attempt + 1} attempts`,
            { cause, retryable: true, url: url.href },
          );
        }
        await delay(Math.min(2_000, 100 * 2 ** attempt), undefined, { signal });
        continue;
      }
      let text: string;
      try {
        text = await response.text();
      } catch (cause) {
        if (signal?.aborted) throw signal.reason ?? cause;
        if (attempt >= this.#maxRetries) {
          throw new TableflowError(
            'MATERIALIZATION_FAILED',
            `Schema Registry response failed after ${attempt + 1} attempts`,
            { cause, retryable: true, url: url.href },
          );
        }
        await delay(Math.min(2_000, 100 * 2 ** attempt), undefined, { signal });
        continue;
      }
      let payload: unknown = text;
      if (text) {
        try {
          payload = JSON.parse(text) as unknown;
        } catch {
          payload = text;
        }
      }
      if (response.ok) return payload as T;

      const error =
        typeof payload === 'object' && payload !== null ? (payload as Record<string, unknown>) : undefined;
      const message =
        typeof error?.['message'] === 'string'
          ? error['message']
          : `Schema Registry request failed with HTTP ${response.status}`;
      if ((response.status === 429 || response.status >= 500) && attempt < this.#maxRetries) {
        const retryAfter = response.headers.get('retry-after');
        const seconds = retryAfter ? Number(retryAfter) : NaN;
        const retryAt = retryAfter ? Date.parse(retryAfter) : NaN;
        const retryDelay = Number.isFinite(seconds)
          ? Math.min(5_000, Math.max(0, seconds * 1_000))
          : Number.isFinite(retryAt)
            ? Math.min(5_000, Math.max(0, retryAt - Date.now()))
            : Math.min(2_000, 100 * 2 ** attempt);
        await delay(retryDelay, undefined, { signal });
        continue;
      }
      if (response.status === 404 && error?.['error_code'] === 40403) {
        throw new SchemaRegistrySchemaNotFoundError(message, url.href);
      }
      throw new TableflowError(
        response.status === 404 ? 'SCHEMA_REGISTRY_NOT_FOUND' : 'MATERIALIZATION_FAILED',
        message,
        {
          status: response.status,
          url: url.href,
          retryable: response.status === 429 || response.status >= 500,
        },
      );
    }
    throw new TableflowError('MATERIALIZATION_FAILED', 'Schema Registry request exhausted its retry policy', {
      retryable: true,
      url: url.href,
    });
  }

  #schemaId(id: number): number {
    if (!Number.isSafeInteger(id) || id < 0) {
      throw new TableflowError('KAFKA_RECORD_INVALID', `Invalid Schema Registry ID ${id}`);
    }
    return id;
  }
}
