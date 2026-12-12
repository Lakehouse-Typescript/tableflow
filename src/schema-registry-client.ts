import { Buffer } from 'node:buffer';
import { TableflowError } from './errors.js';

export interface SchemaRegistryClientOptions {
  baseUrl: string;
  headers?: Readonly<Record<string, string>>;
  basicAuth?: { username: string; password: string };
  bearerToken?: string;
  fetch?: typeof fetch;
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

export class SchemaRegistryClient {
  readonly #baseUrl: URL;
  readonly #headers: Readonly<Record<string, string>>;
  readonly #fetch: typeof fetch;

  constructor(options: SchemaRegistryClientOptions) {
    if (!options.baseUrl.trim()) {
      throw new TableflowError('INVALID_CONFIG', 'Schema Registry URL must be non-empty');
    }
    if (options.basicAuth && options.bearerToken) {
      throw new TableflowError('INVALID_CONFIG', 'Choose Schema Registry basic auth or bearer token');
    }
    this.#baseUrl = new URL(options.baseUrl.endsWith('/') ? options.baseUrl : `${options.baseUrl}/`);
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

  async getSchemaById(id: number): Promise<SchemaLookupResponse> {
    const response = await this.#request<unknown>(`/schemas/ids/${this.#schemaId(id)}`);
    if (typeof response !== 'object' || response === null || Array.isArray(response)) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Schema Registry returned an invalid schema response');
    }
    return this.#schemaFields(response as Record<string, unknown>);
  }

  async getVersionsById(id: number): Promise<SchemaSubjectVersion[]> {
    const response = await this.#request<unknown>(`/schemas/ids/${this.#schemaId(id)}/versions`);
    if (!Array.isArray(response)) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Schema Registry returned invalid schema versions');
    }
    return response.map((value) => {
      if (typeof value !== 'object' || value === null || Array.isArray(value)) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Schema Registry returned an invalid subject version');
      }
      const entry = value as Record<string, unknown>;
      if (typeof entry['subject'] !== 'string' || !Number.isInteger(entry['version'])) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Schema Registry returned an invalid subject version');
      }
      return { subject: entry['subject'], version: entry['version'] as number };
    });
  }

  async getLatestSchemaBySubject(subject: string): Promise<LatestSchemaResponse> {
    const response = await this.#request<unknown>(
      `/subjects/${encodeURIComponent(subject)}/versions/latest`,
    );
    if (typeof response !== 'object' || response === null || Array.isArray(response)) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Schema Registry returned an invalid latest schema');
    }
    const schema = response as Record<string, unknown>;
    if (typeof schema['subject'] !== 'string' || !Number.isSafeInteger(schema['id']) ||
      !Number.isInteger(schema['version'])) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Schema Registry returned an invalid latest schema');
    }
    return {
      ...this.#schemaFields(schema),
      id: schema['id'] as number,
      subject: schema['subject'],
      version: schema['version'] as number,
    };
  }

  async getSchemaBySubjectVersion(
    subject: string,
    version: number,
  ): Promise<SchemaSubjectVersionResponse> {
    if (!Number.isSafeInteger(version) || version < 1) {
      throw new TableflowError('INVALID_CONFIG', `Invalid Schema Registry version ${version}`);
    }
    const response = await this.#request<unknown>(
      `/subjects/${encodeURIComponent(subject)}/versions/${version}`,
    );
    if (typeof response !== 'object' || response === null || Array.isArray(response)) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Schema Registry returned an invalid schema version');
    }
    const schema = response as Record<string, unknown>;
    if (typeof schema['subject'] !== 'string' || schema['subject'] !== subject ||
      !Number.isSafeInteger(schema['id']) || !Number.isInteger(schema['version']) ||
      schema['version'] !== version) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Schema Registry returned an invalid schema version');
    }
    return {
      ...this.#schemaFields(schema),
      id: schema['id'] as number,
      subject: schema['subject'],
      version: schema['version'] as number,
    };
  }

  #schemaFields(schema: Record<string, unknown>): SchemaLookupResponse {
    if (typeof schema['schema'] !== 'string') {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Schema Registry response has no schema text');
    }
    const schemaType = schema['schemaType'];
    if (schemaType !== undefined && schemaType !== 'AVRO' && schemaType !== 'JSON' &&
      schemaType !== 'PROTOBUF') {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Schema Registry returned an unknown schema type');
    }
    const rawReferences = schema['references'];
    if (rawReferences !== undefined && !Array.isArray(rawReferences)) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'Schema Registry returned invalid schema references');
    }
    const references = rawReferences?.map((value): SchemaReference => {
      if (typeof value !== 'object' || value === null || Array.isArray(value)) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Schema Registry returned an invalid schema reference');
      }
      const reference = value as Record<string, unknown>;
      if (typeof reference['name'] !== 'string' || !reference['name'] ||
        typeof reference['subject'] !== 'string' || !reference['subject'] ||
        !Number.isInteger(reference['version']) || (reference['version'] as number) < 1) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'Schema Registry returned an invalid schema reference');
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

  async #request<T>(path: string): Promise<T> {
    const url = new URL(path.replace(/^\//u, ''), this.#baseUrl);
    const response = await this.#fetch(url, { headers: this.#headers });
    const text = await response.text();
    let payload: unknown = text;
    if (text) {
      try {
        payload = JSON.parse(text) as unknown;
      } catch {
        payload = text;
      }
    }
    if (!response.ok) {
      const error = typeof payload === 'object' && payload !== null
        ? payload as Record<string, unknown>
        : undefined;
      const message = typeof error?.['message'] === 'string'
        ? error['message']
        : `Schema Registry request failed with HTTP ${response.status}`;
      throw new TableflowError('MATERIALIZATION_FAILED', message);
    }
    return payload as T;
  }

  #schemaId(id: number): number {
    if (!Number.isSafeInteger(id) || id < 0) {
      throw new TableflowError('KAFKA_RECORD_INVALID', `Invalid Schema Registry ID ${id}`);
    }
    return id;
  }
}
