// Binary, map and numeric wrapper values are objects too, but they have
// no independently supplied struct fields.
export function isStruct(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null) return false;
  const prototype: unknown = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

export function getRecordValue(record: Record<string, unknown>, key: string): unknown {
  return Object.hasOwn(record, key) ? record[key] : undefined;
}

export function setRecordValue(record: Record<string, unknown>, key: string, value: unknown): void {
  // Plain fields can follow the usual assignment path. Define names inherited
  // from Object.prototype explicitly so they always become own data properties.
  if (!Object.hasOwn(Object.prototype, key)) {
    record[key] = value;
    return;
  }
  Object.defineProperty(record, key, {
    value,
    enumerable: true,
    configurable: true,
    writable: true,
  });
}
