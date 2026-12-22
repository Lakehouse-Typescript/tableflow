import type { IcebergType as NativeIcebergType, Schema as NativeSchema } from 'iceberg-typescript';

// Schemas returned by defineSchema and table metadata can be immutable.
type DeepReadonly<T> = T extends object ? { readonly [K in keyof T]: DeepReadonly<T[K]> } : T;

export type Schema = DeepReadonly<NativeSchema>;
export type IcebergType = DeepReadonly<NativeIcebergType>;

/** Iceberg permits spaces in the JSON representation of decimal types. */
export function decimalParts(type: string): readonly [number, number] | undefined {
  const match = /^decimal\(\s*(\d+)\s*,\s*(-?\d+)\s*\)$/u.exec(type);
  if (!match) return undefined;
  const precision = Number(match[1]);
  const scale = Number(match[2]);
  if (
    !Number.isSafeInteger(precision) ||
    precision < 1 ||
    precision > 38 ||
    !Number.isSafeInteger(scale) ||
    scale > precision ||
    scale < -2_147_483_648
  )
    return undefined;
  return [precision, scale || 0];
}

export function canonicalPrimitiveType(type: string): string {
  const decimal = decimalParts(type);
  return decimal ? `decimal(${decimal[0]},${decimal[1]})` : type;
}

/** Create mutable input for Iceberg versions that require it. */
export function mutableSchema(schema: Schema): NativeSchema {
  return structuredClone(schema) as NativeSchema;
}
