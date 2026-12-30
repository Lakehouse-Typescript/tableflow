import { TableflowError } from '../errors.js';

interface SourceSchemaVersion {
  version: number;
  schema: Record<string, unknown>;
}

function object(value: unknown): Record<string, unknown> | undefined {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return undefined;
  }
  return value as Record<string, unknown>;
}

function canonical(value: unknown): string {
  if (Array.isArray(value)) {
    return `[${value.map(canonical).join(',')}]`;
  }
  const record = object(value);
  if (!record) return JSON.stringify(value);
  const entries = Object.keys(record)
    .sort()
    .map((key) => `${JSON.stringify(key)}:${canonical(record[key])}`);
  return `{${entries.join(',')}}`;
}

function fields(schema: unknown, label: string): Map<string, Record<string, unknown>> {
  const record = object(schema);
  if (record?.['type'] !== 'record' || !Array.isArray(record['fields'])) {
    throw new TableflowError('SCHEMA_UNSUPPORTED', `${label} schema must be an Avro record`);
  }
  const result = new Map<string, Record<string, unknown>>();
  for (const field of record['fields']) {
    const item = object(field);
    if (typeof item?.['name'] !== 'string') {
      throw new TableflowError('SCHEMA_UNSUPPORTED', `${label} schema has an unnamed field`);
    }
    result.set(item['name'], item);
  }
  return result;
}

function unwrapNullable(input: unknown): unknown {
  if (!Array.isArray(input)) return input;
  const branches = input.filter((branch) => branch !== 'null');
  if (branches.length !== 1) {
    throw new TableflowError(
      'SCHEMA_UNSUPPORTED',
      'Schema evolution supports one Avro data type with an optional null branch',
    );
  }
  return branches[0];
}

function typeName(input: unknown): unknown {
  const schema = object(input);
  return schema ? schema['type'] : input;
}

function rejectNestedShapeChange(previous: unknown, next: unknown, path: string): void {
  const previousNullable = Array.isArray(previous) && previous.some((branch) => branch === 'null');
  const nextNullable = Array.isArray(next) && next.some((branch) => branch === 'null');
  if (previousNullable !== nextNullable) {
    throw new TableflowError('SCHEMA_EVOLUTION_REQUIRED', `Nullability at '${path}' changed`);
  }
  const oldType = unwrapNullable(previous);
  const nextType = unwrapNullable(next);
  const oldKind = typeName(oldType);
  const nextKind = typeName(nextType);
  const oldObject = object(oldType);
  const nextObject = object(nextType);

  if (oldKind === 'enum' && nextKind === 'enum' && oldObject && nextObject) {
    const oldValues = object(oldObject['values']);
    const nextValues = object(nextObject['values']);
    const oldSymbols = oldObject['symbols'];
    const nextSymbols = nextObject['symbols'];
    if (oldObject['name'] !== nextObject['name']) {
      throw new TableflowError('SCHEMA_EVOLUTION_REQUIRED', `Enum schema at '${path}' changed its identity`);
    }
    if (oldValues && nextValues) {
      for (const [name, id] of Object.entries(oldValues)) {
        if (nextValues[name] !== id) {
          throw new TableflowError(
            'SCHEMA_EVOLUTION_REQUIRED',
            `Enum value '${path}.${name}' changed or was removed`,
          );
        }
      }
      return;
    }
    if (
      Array.isArray(oldSymbols) &&
      Array.isArray(nextSymbols) &&
      oldSymbols.every((symbol, index) => nextSymbols[index] === symbol)
    ) {
      return;
    }
    throw new TableflowError('SCHEMA_EVOLUTION_REQUIRED', `Enum value '${path}' changed or was removed`);
  }

  if (oldKind === 'record' && nextKind === 'record') {
    if (oldObject?.['name'] !== nextObject?.['name']) {
      throw new TableflowError('SCHEMA_EVOLUTION_REQUIRED', `Record type at '${path}' changed its identity`);
    }
    const oldFields = fields(oldType, path);
    const nextFields = fields(nextType, path);
    for (const [name, oldField] of oldFields) {
      const nextField = nextFields.get(name);
      if (!nextField) {
        throw new TableflowError(
          'SCHEMA_EVOLUTION_REQUIRED',
          `Schema evolution at '${path}.${name}' drops a field`,
        );
      }
      validateFieldIdentity(oldField, nextField, `${path}.${name}`);
      rejectNestedShapeChange(oldField['type'], nextField['type'], `${path}.${name}`);
    }
    for (const name of nextFields.keys()) {
      if (!oldFields.has(name)) {
        throw new TableflowError(
          'SCHEMA_EVOLUTION_REQUIRED',
          `Nested field '${path}.${name}' is not an automatic schema change`,
        );
      }
    }
    return;
  }

  if (oldKind === 'array' && nextKind === 'array' && oldObject && nextObject) {
    rejectNestedShapeChange(oldObject['items'], nextObject['items'], `${path}[]`);
    return;
  }
  if (oldKind === 'map' && nextKind === 'map' && oldObject && nextObject) {
    if (canonical(oldObject['keys']) !== canonical(nextObject['keys'])) {
      throw new TableflowError('SCHEMA_EVOLUTION_REQUIRED', `Map key type at '${path}' changed`);
    }
    rejectNestedShapeChange(oldObject['values'], nextObject['values'], `${path}{value}`);
    return;
  }
  if (canonical(oldType) !== canonical(nextType)) {
    throw new TableflowError('SCHEMA_EVOLUTION_REQUIRED', `Type at '${path}' changed`);
  }
}

function validateFieldIdentity(
  previous: Record<string, unknown>,
  next: Record<string, unknown>,
  path: string,
): void {
  const oldId = previous['protobufId'];
  const nextId = next['protobufId'];
  if (oldId !== undefined && nextId !== undefined && oldId !== nextId) {
    throw new TableflowError(
      'SCHEMA_EVOLUTION_REQUIRED',
      `Protobuf field number at '${path}' changed from ${String(oldId)} to ${String(nextId)}`,
    );
  }
}

function validateValueEvolution(previous: Record<string, unknown>, next: Record<string, unknown>): void {
  const oldFields = fields(previous, 'Previous value');
  const nextFields = fields(next, 'New value');
  for (const [name, oldField] of oldFields) {
    const nextField = nextFields.get(name);
    if (!nextField) {
      throw new TableflowError('SCHEMA_EVOLUTION_REQUIRED', `New value schema drops column '${name}'`);
    }
    validateFieldIdentity(oldField, nextField, name);
    rejectNestedShapeChange(oldField['type'], nextField['type'], name);
  }
  for (const [name, nextField] of nextFields) {
    if (oldFields.has(name)) continue;
    const type = nextField['type'];
    const nullable = Array.isArray(type) && type.some((branch) => branch === 'null');
    if (!nullable || nextField['default'] !== null) {
      throw new TableflowError(
        'SCHEMA_EVOLUTION_REQUIRED',
        `New column '${name}' must be nullable with a null default`,
      );
    }
  }
}

export class SchemaEvolutionTracker {
  readonly #latest = new Map<string, SourceSchemaVersion>();

  observe(
    role: 'key' | 'value',
    subject: string,
    version: number,
    schema: Record<string, unknown>,
    messageName?: string,
  ): void {
    const identity = `${role}\u0000${subject}\u0000${messageName ?? ''}`;
    const previous = this.#latest.get(identity);
    if (previous && version < previous.version) return;
    if (previous && version === previous.version) {
      if (previous.schema === schema) return;
      if (canonical(previous.schema) !== canonical(schema)) {
        throw new TableflowError(
          'SCHEMA_REGISTRY_INVALID',
          `Schema Registry returned different schemas for ${role} subject '${subject}' version ${version}`,
        );
      }
      return;
    }
    if (previous) {
      if (role === 'key' && canonical(previous.schema) !== canonical(schema)) {
        throw new TableflowError(
          'SCHEMA_EVOLUTION_REQUIRED',
          `Key schema '${subject}' changed; key schema evolution requires a new table`,
        );
      }
      if (role === 'value') validateValueEvolution(previous.schema, schema);
    }
    this.#latest.set(identity, { version, schema });
  }
}
