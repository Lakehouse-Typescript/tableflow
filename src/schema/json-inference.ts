import { TableflowError } from '../errors.js';

function invalid(path: string, message: string): never {
  throw new TableflowError('INVALID_CONFIG', `Cannot infer JSON schema at ${path}: ${message}`);
}

function isObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false;
  const prototype = Object.getPrototypeOf(value) as unknown;
  return prototype === Object.prototype || prototype === null;
}

/** Infer a stable JSON Schema from supplied examples. Every example must be a JSON object. */
export function inferJsonSchema(samples: readonly unknown[]): Record<string, unknown> {
  if (!Array.isArray(samples) || samples.length === 0 || samples.length > 1_000) {
    invalid('$', 'provide between 1 and 1000 samples');
  }
  if (!samples.every(isObject)) invalid('$', 'each sample must be a JSON object');
  let nodes = 0;
  const infer = (values: readonly unknown[], path: string, depth: number): Record<string, unknown> => {
    nodes += values.length;
    if (depth > 64 || nodes > 100_000) invalid(path, 'sample size or depth exceeds the limit');
    const present = values.filter((value) => value !== null);
    if (present.length === 0) invalid(path, 'null alone does not identify a type');
    const kinds = new Set(
      present.map((value) => {
        if (isObject(value)) return 'object';
        if (Array.isArray(value)) return 'array';
        if (typeof value === 'number') {
          if (!Number.isFinite(value) || (Number.isInteger(value) && !Number.isSafeInteger(value))) {
            invalid(path, 'numbers must be finite and integers must be safe');
          }
          return Number.isInteger(value) ? 'integer' : 'number';
        }
        if (typeof value === 'string' || typeof value === 'boolean') return typeof value;
        return invalid(path, 'examples must contain JSON values');
      }),
    );
    if (kinds.has('integer') && kinds.has('number')) kinds.delete('integer');
    if (kinds.size !== 1) invalid(path, 'examples contain incompatible types');
    const kind = [...kinds][0]!;
    const type = values.length === present.length ? kind : [kind, 'null'];
    if (kind === 'object') {
      const objects = present as Record<string, unknown>[];
      const names = [...new Set(objects.flatMap((value) => Object.keys(value)))].sort();
      if (names.length === 0) invalid(path, 'empty objects do not identify fields');
      const properties = Object.fromEntries(
        names.map((name) => {
          const children = objects.filter((value) => Object.hasOwn(value, name)).map((value) => value[name]);
          return [name, infer(children, `${path}.${name}`, depth + 1)];
        }),
      );
      const required = names.filter((name) => objects.every((value) => Object.hasOwn(value, name)));
      return { type, properties, ...(required.length && { required }), additionalProperties: false };
    }
    if (kind === 'array') {
      const items = (present as unknown[][]).flat();
      if (items.length === 0) invalid(path, 'empty arrays do not identify an item type');
      return { type, items: infer(items, `${path}[]`, depth + 1) };
    }
    return { type };
  };
  return infer(samples, '$', 0);
}
