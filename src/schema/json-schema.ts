import { Buffer } from 'node:buffer';
import { createRequire } from 'node:module';
import { Ajv, type AnySchema, type AnySchemaObject, type ValidateFunction } from 'ajv';
import { RE2JS } from 're2js';
import type { FieldDefinition, TypeDefinition } from 'iceberg-typescript';
import { TableflowError } from '../errors.js';
import { decimalStringFromNumber, exactInteger, LosslessJsonNumber } from '../json-number.js';
import { getRecordValue, isStruct, setRecordValue } from '../record.js';

const addFormats = createRequire(import.meta.url)('ajv-formats') as typeof import('ajv-formats').default;
const requireModule = createRequire(import.meta.url);

type AjvConstructor = new (options?: ConstructorParameters<typeof Ajv>[0]) => Ajv;
type JsonSchemaDraft = 'draft-04' | 'draft-06' | 'draft-07' | 'draft-2019-09' | 'draft-2020-12';

const JSON_SCHEMA_DRAFT_IDENTIFIERS = new Map<string, JsonSchemaDraft>([
  ['http://json-schema.org/draft-04/schema', 'draft-04'],
  ['http://json-schema.org/draft-06/schema', 'draft-06'],
  ['http://json-schema.org/draft-07/schema', 'draft-07'],
  ['https://json-schema.org/draft/2019-09/schema', 'draft-2019-09'],
  ['https://json-schema.org/draft/2020-12/schema', 'draft-2020-12'],
]);

const AjvDraft04 = requireModule('ajv-draft-04') as AjvConstructor;
const Ajv2019 = requireModule('ajv/dist/2019') as AjvConstructor;
const Ajv2020 = requireModule('ajv/dist/2020') as AjvConstructor;
const draft6MetaSchema = requireModule('ajv/dist/refs/json-schema-draft-06.json') as AnySchema;

export type JsonSchemaValidator = (value: unknown) => void;

export interface JsonSchemaReference {
  name: string;
  schema: AnySchema;
}

const exactNumberKeyword = 'tableflowExactJsonNumber';
const MAX_SCHEMA_EXPANSION_NODES = 10_000;
const MAX_SCHEMA_EXPANSION_DEPTH = 128;

const re2RegExp = Object.assign(
  (pattern: string, flags: string) => RE2JS.compile(RE2JS.translateRegExp(new RegExp(pattern, flags))),
  { code: 'RE2JS' },
);

interface ExactDecimal {
  coefficient: bigint;
  scale: bigint;
}

interface ExactNumberRules {
  draft4: boolean;
  integerOnly?: true;
  minimum?: unknown;
  maximum?: unknown;
  exclusiveMinimum?: unknown;
  exclusiveMaximum?: unknown;
  multipleOf?: unknown;
  hasExclusiveMinimum?: true;
  hasExclusiveMaximum?: true;
  hasConst?: true;
  constValue?: unknown;
  enumCanonical?: ReadonlySet<string>;
  uniqueItems?: true;
  integer?: true;
}

interface JsonType {
  type: TypeDefinition;
  nullable: boolean;
}

function object(value: unknown, label: string): Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new TableflowError('SCHEMA_UNSUPPORTED', `${label} must be a JSON object`);
  }
  return value as Record<string, unknown>;
}

function decimalValue(value: unknown): ExactDecimal | undefined {
  let token: string;
  if (typeof value === 'bigint') token = value.toString();
  else if (value instanceof LosslessJsonNumber) token = value.text;
  else if (typeof value === 'number' && Number.isFinite(value)) token = value.toString();
  else return undefined;

  const match = /^(-?)(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/u.exec(token);
  if (!match) return undefined;
  const fraction = match[3] ?? '';
  let digits = `${match[2]}${fraction}`.replace(/^0+/u, '');
  if (!digits) return { coefficient: 0n, scale: 0n };
  const exponentText = match[4] ?? '0';
  let scale = BigInt(fraction.length) - BigInt(exponentText);
  while (digits.length > 1 && digits.endsWith('0')) {
    digits = digits.slice(0, -1);
    scale -= 1n;
  }
  return { coefficient: BigInt(`${match[1]}${digits}`), scale };
}

function compareDecimals(left: ExactDecimal, right: ExactDecimal): number {
  if (left.coefficient === 0n && right.coefficient === 0n) return 0;
  if (left.coefficient === 0n) return right.coefficient < 0n ? 1 : -1;
  if (right.coefficient === 0n) return left.coefficient < 0n ? -1 : 1;
  const leftNegative = left.coefficient < 0n;
  const rightNegative = right.coefficient < 0n;
  if (leftNegative !== rightNegative) return leftNegative ? -1 : 1;

  const leftDigits = (leftNegative ? -left.coefficient : left.coefficient).toString();
  const rightDigits = (rightNegative ? -right.coefficient : right.coefficient).toString();
  const leftMagnitude = BigInt(leftDigits.length) - left.scale;
  const rightMagnitude = BigInt(rightDigits.length) - right.scale;
  let result: number;
  if (leftMagnitude !== rightMagnitude) result = leftMagnitude < rightMagnitude ? -1 : 1;
  else {
    const width = Math.max(leftDigits.length, rightDigits.length);
    const paddedLeft = leftDigits.padEnd(width, '0');
    const paddedRight = rightDigits.padEnd(width, '0');
    result = paddedLeft < paddedRight ? -1 : paddedLeft > paddedRight ? 1 : 0;
  }
  return leftNegative ? -result : result;
}

function isMultipleOf(value: ExactDecimal, divisor: ExactDecimal): boolean {
  if (divisor.coefficient <= 0n) return false;
  if (value.coefficient === 0n) return true;
  const abs = (number: bigint) => (number < 0n ? -number : number);
  let numerator = abs(value.coefficient);
  let denominator = divisor.coefficient;
  let left = numerator;
  let right = denominator;
  while (right !== 0n) [left, right] = [right, left % right];
  const greatestCommonDivisor = left || 1n;
  numerator /= greatestCommonDivisor;
  denominator /= greatestCommonDivisor;

  const powerOfTen = divisor.scale - value.scale;
  if (powerOfTen >= 0n) {
    let remaining = denominator;
    let twos = 0n;
    let fives = 0n;
    while (remaining % 2n === 0n) {
      remaining /= 2n;
      twos += 1n;
    }
    while (remaining % 5n === 0n) {
      remaining /= 5n;
      fives += 1n;
    }
    return remaining === 1n && (twos > fives ? twos : fives) <= powerOfTen;
  }
  if (denominator !== 1n) return false;
  const requiredZeros = -powerOfTen;
  let trailingZeros = 0n;
  while (numerator % 10n === 0n) {
    numerator /= 10n;
    trailingZeros += 1n;
  }
  return trailingZeros >= requiredZeros;
}

function isNumericJsonValue(value: unknown): boolean {
  return typeof value === 'bigint' || value instanceof LosslessJsonNumber || typeof value === 'number';
}

function assertExactJsonNumbers(value: unknown, keyword: string): void {
  if (isNumericJsonValue(value)) {
    if (decimalValue(value) === undefined) {
      throw new TableflowError(
        'SCHEMA_REGISTRY_INVALID',
        `JSON Schema '${keyword}' contains an invalid JSON number`,
      );
    }
    return;
  }
  if (Array.isArray(value)) {
    for (const item of value) assertExactJsonNumbers(item, keyword);
  } else if (typeof value === 'object' && value !== null) {
    for (const child of Object.values(value)) assertExactJsonNumbers(child, keyword);
  }
}

function exactJsonEqual(left: unknown, right: unknown): boolean {
  if (isNumericJsonValue(left) || isNumericJsonValue(right)) {
    const leftNumber = decimalValue(left);
    const rightNumber = decimalValue(right);
    return (
      leftNumber !== undefined && rightNumber !== undefined && compareDecimals(leftNumber, rightNumber) === 0
    );
  }
  if (left === right) return true;
  if (Array.isArray(left) || Array.isArray(right)) {
    return (
      Array.isArray(left) &&
      Array.isArray(right) &&
      left.length === right.length &&
      left.every((item, index) => exactJsonEqual(item, right[index]))
    );
  }
  if (typeof left !== 'object' || left === null || typeof right !== 'object' || right === null) {
    return false;
  }
  const leftRecord = left as Record<string, unknown>;
  const rightRecord = right as Record<string, unknown>;
  const leftKeys = Object.keys(leftRecord);
  const rightKeys = Object.keys(rightRecord);
  return (
    leftKeys.length === rightKeys.length &&
    leftKeys.every(
      (key) => Object.hasOwn(rightRecord, key) && exactJsonEqual(leftRecord[key], rightRecord[key]),
    )
  );
}

function canonicalNumeric(value: unknown): string | undefined {
  const numeric = decimalValue(value);
  return numeric ? `${numeric.coefficient}e${-numeric.scale}` : undefined;
}

function exactRulesForSchema(
  schema: Record<string, unknown>,
  draft: JsonSchemaDraft,
): ExactNumberRules | undefined {
  const rules: ExactNumberRules = { draft4: draft === 'draft-04' };
  let hasRules = false;
  for (const keyword of ['minimum', 'maximum', 'multipleOf'] as const) {
    if (!Object.hasOwn(schema, keyword)) continue;
    if (decimalValue(schema[keyword]) === undefined) {
      throw new TableflowError(
        'SCHEMA_REGISTRY_INVALID',
        `JSON Schema '${keyword}' must be a JSON number with a supported exponent`,
      );
    }
    if (keyword === 'multipleOf' && decimalValue(schema[keyword])!.coefficient <= 0n) {
      throw new TableflowError(
        'SCHEMA_REGISTRY_INVALID',
        "JSON Schema 'multipleOf' must be greater than zero",
      );
    }
    rules[keyword] = schema[keyword];
    hasRules = true;
  }

  for (const keyword of ['exclusiveMinimum', 'exclusiveMaximum'] as const) {
    if (!Object.hasOwn(schema, keyword)) continue;
    const value = schema[keyword];
    if (draft === 'draft-04') {
      const boundKeyword = keyword === 'exclusiveMinimum' ? 'minimum' : 'maximum';
      if (typeof value !== 'boolean' || !Object.hasOwn(schema, boundKeyword)) {
        throw new TableflowError(
          'SCHEMA_REGISTRY_INVALID',
          `JSON Schema Draft 4 '${keyword}' must be boolean and requires '${boundKeyword}'`,
        );
      }
    } else if (decimalValue(value) === undefined) {
      throw new TableflowError(
        'SCHEMA_REGISTRY_INVALID',
        `JSON Schema '${keyword}' must be a JSON number with a supported exponent`,
      );
    }
    rules[keyword] = value;
    if (keyword === 'exclusiveMinimum') rules.hasExclusiveMinimum = true;
    else rules.hasExclusiveMaximum = true;
    hasRules = true;
  }

  if (draft !== 'draft-04' && Object.hasOwn(schema, 'const')) {
    rules.hasConst = true;
    rules.constValue = schema['const'];
    assertExactJsonNumbers(rules.constValue, 'const');
    hasRules = true;
  }
  if (Object.hasOwn(schema, 'enum')) {
    const values = schema['enum'];
    if (!Array.isArray(values) || values.length === 0) {
      throw new TableflowError('SCHEMA_REGISTRY_INVALID', "JSON Schema 'enum' must be a non-empty array");
    }
    assertExactJsonNumbers(values, 'enum');
    const canonicalValues = values.map(canonicalJson);
    if (new Set(canonicalValues).size !== canonicalValues.length) {
      throw new TableflowError('SCHEMA_REGISTRY_INVALID', "JSON Schema 'enum' values must be unique");
    }
    rules.enumCanonical = new Set(canonicalValues);
    hasRules = true;
  }
  if (schema['uniqueItems'] === true) {
    rules.uniqueItems = true;
    hasRules = true;
  }

  const type = schema['type'];
  if (type === 'integer' || (Array.isArray(type) && type.includes('integer') && !type.includes('number'))) {
    if (!hasRules) rules.integerOnly = true;
    rules.integer = true;
    hasRules = true;
  }
  return hasRules ? rules : undefined;
}

function exactRulesValid(rules: ExactNumberRules, candidate: unknown, raw: unknown): boolean {
  // Property names are strings synthesized by the validator, so their original
  // instance path points to the property's value rather than to the name.
  if (typeof candidate === 'string') return true;

  if (rules.hasConst && !exactJsonEqual(raw, rules.constValue)) return false;
  if (rules.enumCanonical && !rules.enumCanonical.has(canonicalJson(raw))) return false;
  if (rules.uniqueItems && Array.isArray(raw)) {
    const seen = new Set<string>();
    for (const item of raw) {
      const canonical = canonicalJson(item);
      if (seen.has(canonical)) return false;
      seen.add(canonical);
    }
  }
  if (typeof candidate !== 'number') return true;

  if (rules.integerOnly && (typeof raw === 'number' || typeof raw === 'bigint')) {
    return typeof raw === 'bigint' || Number.isInteger(raw);
  }
  const value = decimalValue(raw);
  if (value === undefined) return false;
  if (
    rules.integer &&
    (value.scale > 0n || (rules.draft4 && raw instanceof LosslessJsonNumber && /[.eE]/u.test(raw.text)))
  )
    return false;
  const multipleOf = rules.multipleOf === undefined ? undefined : decimalValue(rules.multipleOf);
  if (multipleOf && !isMultipleOf(value, multipleOf)) return false;

  if (rules.minimum !== undefined) {
    const minimum = decimalValue(rules.minimum)!;
    const result = compareDecimals(value, minimum);
    const exclusive = rules.draft4
      ? rules.exclusiveMinimum === true && result <= 0
      : rules.hasExclusiveMinimum && compareDecimals(value, decimalValue(rules.exclusiveMinimum)!) <= 0;
    if (result < 0 || exclusive) return false;
  }
  if (rules.maximum !== undefined) {
    const maximum = decimalValue(rules.maximum)!;
    const result = compareDecimals(value, maximum);
    const exclusive = rules.draft4
      ? rules.exclusiveMaximum === true && result >= 0
      : rules.hasExclusiveMaximum && compareDecimals(value, decimalValue(rules.exclusiveMaximum)!) >= 0;
    if (result > 0 || exclusive) return false;
  }
  if (
    !rules.draft4 &&
    rules.hasExclusiveMinimum &&
    rules.minimum === undefined &&
    compareDecimals(value, decimalValue(rules.exclusiveMinimum)!) <= 0
  )
    return false;
  if (
    !rules.draft4 &&
    rules.hasExclusiveMaximum &&
    rules.maximum === undefined &&
    compareDecimals(value, decimalValue(rules.exclusiveMaximum)!) >= 0
  )
    return false;
  return true;
}

function valueAtInstancePath(value: unknown, instancePath: string): unknown {
  let current = value;
  if (!instancePath) return current;
  if (
    typeof current === 'object' &&
    current !== null &&
    !Array.isArray(current) &&
    !instancePath.includes('~') &&
    instancePath.indexOf('/', 1) < 0
  ) {
    return getRecordValue(current as Record<string, unknown>, instancePath.slice(1));
  }
  for (const segment of instancePath.slice(1).split('/')) {
    const key = segment.replace(/~1/gu, '/').replace(/~0/gu, '~');
    if (Array.isArray(current)) {
      if (!/^(?:0|[1-9]\d*)$/u.test(key)) return undefined;
      current = current[Number(key)];
    } else if (typeof current === 'object' && current !== null && Object.hasOwn(current, key)) {
      current = (current as Record<string, unknown>)[key];
    } else {
      return undefined;
    }
  }
  return current;
}

function validationSchema(
  input: unknown,
  draft: JsonSchemaDraft,
  rulesById: Map<string, ExactNumberRules>,
): unknown {
  if (Array.isArray(input)) return input.map((item) => validationSchema(item, draft, rulesById));
  if (typeof input !== 'object' || input === null) return input;

  const source = input as Record<string, unknown>;
  const result: Record<string, unknown> = {};
  const exactRules = exactRulesForSchema(source, draft);
  const nullable = source['nullable'] === true;
  for (const [key, value] of Object.entries(source)) {
    if (
      key === 'nullable' ||
      key === 'minimum' ||
      key === 'maximum' ||
      key === 'exclusiveMinimum' ||
      key === 'exclusiveMaximum' ||
      key === 'multipleOf' ||
      (key === 'uniqueItems' && value === true) ||
      (draft === 'draft-04' && source['$ref'] !== undefined && (key === 'const' || key === 'enum'))
    )
      continue;
    if (key === exactNumberKeyword) {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        `JSON Schema keyword '${exactNumberKeyword}' is reserved`,
      );
    }
    if (key === 'type') {
      const originalTypeValues = Array.isArray(value) ? value : undefined;
      const normalizedTypeValues = originalTypeValues?.map((item) => (item === 'integer' ? 'number' : item));
      const hasDuplicateTypeValues =
        originalTypeValues !== undefined && new Set(originalTypeValues).size !== originalTypeValues.length;
      setRecordValue(
        result,
        key,
        value === 'integer'
          ? 'number'
          : normalizedTypeValues
            ? hasDuplicateTypeValues
              ? normalizedTypeValues
              : [...new Set(normalizedTypeValues)]
            : value,
      );
      continue;
    }
    const isContainsCount =
      (key === 'minContains' || key === 'maxContains') &&
      (draft === 'draft-2019-09' || draft === 'draft-2020-12');
    if (
      ['minLength', 'maxLength', 'minItems', 'maxItems', 'minProperties', 'maxProperties'].includes(key) ||
      isContainsCount
    ) {
      const count = decimalValue(value);
      const draft4NonIntegerToken =
        draft === 'draft-04' && value instanceof LosslessJsonNumber && /[.eE]/u.test(value.text);
      if (!count || count.coefficient < 0n || count.scale > 0n || draft4NonIntegerToken) {
        throw new TableflowError(
          'SCHEMA_REGISTRY_INVALID',
          `JSON Schema '${key}' must be a non-negative integer`,
        );
      }
      setRecordValue(result, key, validationValue(value).value);
      continue;
    }
    if (key === 'const' || key === 'enum') {
      const normalized = validationValue(value).value;
      if (key === 'enum' && Array.isArray(normalized)) {
        const seen = new Set<string>();
        setRecordValue(
          result,
          key,
          normalized.filter((item) => {
            const canonical = canonicalJson(item);
            if (seen.has(canonical)) return false;
            seen.add(canonical);
            return true;
          }),
        );
      } else {
        setRecordValue(result, key, normalized);
      }
      continue;
    }
    if (
      key === 'properties' ||
      key === 'patternProperties' ||
      key === 'definitions' ||
      key === '$defs' ||
      key === 'dependentSchemas' ||
      key === 'dependencies'
    ) {
      if (typeof value !== 'object' || value === null || Array.isArray(value)) {
        setRecordValue(result, key, value);
      } else {
        const schemas = value as Record<string, unknown>;
        result[key] = Object.fromEntries(
          Object.entries(schemas).map(([name, schema]) => [
            name,
            key === 'dependencies' && Array.isArray(schema)
              ? schema
              : validationSchema(schema, draft, rulesById),
          ]),
        );
      }
    } else if (
      key === 'items' ||
      key === 'additionalProperties' ||
      key === 'additionalItems' ||
      key === 'unevaluatedProperties' ||
      key === 'unevaluatedItems' ||
      key === 'contains' ||
      key === 'propertyNames' ||
      key === 'not' ||
      key === 'if' ||
      key === 'then' ||
      key === 'else' ||
      key === 'contentSchema'
    ) {
      setRecordValue(result, key, validationSchema(value, draft, rulesById));
    } else if (key === 'allOf' || key === 'anyOf' || key === 'oneOf' || key === 'prefixItems') {
      setRecordValue(
        result,
        key,
        Array.isArray(value) ? value.map((item) => validationSchema(item, draft, rulesById)) : value,
      );
    } else {
      setRecordValue(result, key, value);
    }
  }

  if (exactRules && !(draft === 'draft-04' && source['$ref'] !== undefined)) {
    const id = String(rulesById.size);
    rulesById.set(id, exactRules);
    result[exactNumberKeyword] = id;
  }

  if (!nullable) return result;
  if (draft === 'draft-04') return { anyOf: [result, { type: 'null' }] };
  if (typeof result['type'] === 'string') {
    result['type'] = [result['type'], 'null'];
    return result;
  }
  if (Array.isArray(result['type']) && !result['type'].includes('null')) {
    result['type'] = [...result['type'], 'null'];
    return result;
  }
  return { anyOf: [result, { type: 'null' }] };
}

function schemaDraft(schema: Record<string, unknown>): JsonSchemaDraft {
  const uri = schema['$schema'];
  if (uri === undefined) return 'draft-07';
  if (typeof uri !== 'string') {
    throw new TableflowError('SCHEMA_REGISTRY_INVALID', 'JSON Schema $schema must be a URI string');
  }
  let identifier: string;
  try {
    if (!uri || uri.trim() !== uri) throw new TypeError('URI must not have surrounding whitespace');
    identifier = new URL(uri).href.replace(/#$/u, '');
  } catch (cause) {
    throw new TableflowError('SCHEMA_REGISTRY_INVALID', 'JSON Schema $schema must be an absolute URI', {
      cause,
    });
  }
  const draft = JSON_SCHEMA_DRAFT_IDENTIFIERS.get(identifier);
  if (draft) return draft;
  throw new TableflowError('SCHEMA_UNSUPPORTED', `JSON Schema draft '${uri}' is not supported`);
}

function schemaIdentifier(schema: AnySchema, draft: JsonSchemaDraft): string | undefined {
  if (typeof schema !== 'object' || schema === null) return undefined;
  const identifier = schema[draft === 'draft-04' ? 'id' : '$id'];
  return typeof identifier === 'string' ? identifier : undefined;
}

function assertSupportedReferenceScopes(schema: AnySchema, draft: JsonSchemaDraft, label: string): void {
  const idKeyword = draft === 'draft-04' ? 'id' : '$id';
  const schemaKeywords = [
    'properties',
    'patternProperties',
    'definitions',
    '$defs',
    'dependentSchemas',
    'dependencies',
    'items',
    'additionalItems',
    'additionalProperties',
    'unevaluatedProperties',
    'unevaluatedItems',
    'contains',
    'propertyNames',
    'not',
    'if',
    'then',
    'else',
    'allOf',
    'anyOf',
    'oneOf',
    'prefixItems',
    'contentSchema',
  ];
  const visit = (input: unknown, isDocumentRoot: boolean): void => {
    if (typeof input !== 'object' || input === null || Array.isArray(input)) return;
    const record = input as Record<string, unknown>;
    if (Object.hasOwn(record, '$dynamicRef') || Object.hasOwn(record, '$recursiveRef')) {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        `Dynamic or recursive JSON Schema references in ${label} cannot be mapped to a stable Iceberg row`,
      );
    }
    if (!isDocumentRoot && Object.hasOwn(record, idKeyword)) {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        `Nested JSON Schema '${idKeyword}' scopes in ${label} cannot be resolved for Iceberg mapping`,
      );
    }
    for (const keyword of schemaKeywords) {
      const child = record[keyword];
      if (
        keyword === 'dependencies' &&
        typeof child === 'object' &&
        child !== null &&
        !Array.isArray(child)
      ) {
        for (const dependency of Object.values(child)) {
          if (!Array.isArray(dependency)) visit(dependency, false);
        }
      } else if (typeof child === 'object' && child !== null && !Array.isArray(child)) {
        if (
          keyword === 'properties' ||
          keyword === 'patternProperties' ||
          keyword === 'definitions' ||
          keyword === '$defs' ||
          keyword === 'dependentSchemas'
        ) {
          for (const childSchema of Object.values(child)) visit(childSchema, false);
        } else {
          visit(child, false);
        }
      } else if (Array.isArray(child)) {
        for (const childSchema of child) visit(childSchema, false);
      }
    }
  };
  visit(schema, true);
}

function canonicalJson(value: unknown): string {
  const numeric = canonicalNumeric(value);
  if (numeric !== undefined) return `number:${numeric}`;
  if (typeof value === 'bigint') return `bigint:${value.toString()}`;
  if (value instanceof LosslessJsonNumber) return `lossless-number:${value.text}`;
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`;
  if (typeof value === 'object' && value !== null) {
    const record = value as Record<string, unknown>;
    return `{${Object.keys(record)
      .sort()
      .map((key) => `${JSON.stringify(key)}:${canonicalJson(record[key])}`)
      .join(',')}}`;
  }
  return JSON.stringify(value);
}

interface JsonSchemaDocument {
  schema: AnySchema;
  identity: string;
  id?: string;
}

function referenceDocuments(
  schema: Record<string, unknown>,
  references: readonly JsonSchemaReference[],
  draft: JsonSchemaDraft,
): { root: JsonSchemaDocument; aliases: Map<string, JsonSchemaDocument> } {
  const rootId = schemaIdentifier(schema, draft);
  const root: JsonSchemaDocument = {
    schema,
    identity: 'root',
    ...(rootId ? { id: rootId } : {}),
  };
  const documents = references.map((reference, index): JsonSchemaDocument => {
    const id = schemaIdentifier(reference.schema, draft);
    return {
      schema: reference.schema,
      identity: `reference:${index}:${reference.name}`,
      ...(id ? { id } : {}),
    };
  });
  const aliases = new Map<string, JsonSchemaDocument>();
  const register = (name: string | undefined, document: JsonSchemaDocument) => {
    if (!name) return;
    const baseName = name.split('#', 1)[0]!;
    if (!baseName) return;
    const previous = aliases.get(baseName);
    if (previous && canonicalJson(previous.schema) !== canonicalJson(document.schema)) {
      throw new TableflowError(
        'SCHEMA_REGISTRY_INVALID',
        `Schema Registry reference name '${baseName}' resolves to different schemas`,
      );
    }
    aliases.set(baseName, document);
  };
  register(root.id, root);
  for (let index = 0; index < references.length; index += 1) {
    const reference = references[index]!;
    const document = documents[index]!;
    register(reference.name, document);
    register(document.id, document);
  }
  const bases = [root, ...documents].flatMap((document) => (document.id ? [document.id] : []));
  for (let index = 0; index < references.length; index += 1) {
    const reference = references[index]!;
    const document = documents[index]!;
    const name = reference.name.split('#', 1)[0]!;
    for (const base of bases) {
      try {
        register(new URL(name, base).href, document);
      } catch {
        // Registry reference names may be relative identifiers without a URI base.
      }
    }
  }
  return { root, aliases };
}

function resolveJsonPointer(schema: AnySchema, pointer: string, draft: JsonSchemaDraft): AnySchema {
  if (!pointer) return schema;
  if (!pointer.startsWith('/')) {
    const anchor = pointer;
    const supportsAnchorKeywords = draft === 'draft-2019-09' || draft === 'draft-2020-12';
    const supportsDynamicAnchor = draft === 'draft-2020-12';
    const idKeyword = draft === 'draft-04' ? 'id' : '$id';
    let result: AnySchema | undefined;
    const visit = (value: unknown): void => {
      if (result !== undefined || typeof value !== 'object' || value === null || Array.isArray(value)) return;
      const record = value as Record<string, unknown>;
      const anchorId =
        Object.hasOwn(record, idKeyword) && typeof record[idKeyword] === 'string'
          ? (record[idKeyword] as string)
          : undefined;
      let legacyAnchor: string | undefined;
      if (anchorId?.startsWith('#') && !anchorId.startsWith('#/')) {
        try {
          legacyAnchor = decodeURIComponent(anchorId.slice(1));
        } catch {
          // An invalid identifier cannot name a resolvable plain fragment.
        }
      }
      const namedAnchor = supportsAnchorKeywords && record['$anchor'] === anchor;
      const dynamicAnchor = supportsDynamicAnchor && record['$dynamicAnchor'] === anchor;
      if (legacyAnchor === anchor || namedAnchor || dynamicAnchor) {
        result = record as AnySchemaObject;
        return;
      }
      for (const child of Object.values(record)) visit(child);
    };
    visit(schema);
    if (result === undefined) {
      throw new TableflowError('SCHEMA_UNSUPPORTED', `JSON Schema anchor '#${anchor}' was not found`);
    }
    return result;
  }
  let value: unknown = schema;
  for (const segment of pointer.slice(1).split('/')) {
    if (/~(?:[^01]|$)/u.test(segment)) {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        `JSON Schema pointer '#${pointer}' has an invalid escape`,
      );
    }
    const key = segment.replace(/~1/gu, '/').replace(/~0/gu, '~');
    if (typeof value !== 'object' || value === null || !Object.hasOwn(value, key)) {
      throw new TableflowError('SCHEMA_UNSUPPORTED', `JSON Schema pointer '#${pointer}' was not found`);
    }
    value = (value as Record<string, unknown>)[key];
  }
  if (typeof value !== 'boolean' && (typeof value !== 'object' || value === null || Array.isArray(value))) {
    throw new TableflowError(
      'SCHEMA_UNSUPPORTED',
      `JSON Schema pointer '#${pointer}' does not identify a schema`,
    );
  }
  return value as AnySchema;
}

// Combine the shapes used for table mapping; validation still uses the original schemas.
function mergeReferenceShapes(
  target: Record<string, unknown>,
  sibling: Record<string, unknown>,
): Record<string, unknown> {
  const merged = { ...target, ...sibling };
  const asObject = (value: unknown): Record<string, unknown> | undefined =>
    typeof value === 'object' && value !== null && !Array.isArray(value)
      ? (value as Record<string, unknown>)
      : undefined;
  const targetProperties = asObject(target['properties']);
  const siblingProperties = asObject(sibling['properties']);
  if (targetProperties && siblingProperties) {
    const properties = { ...targetProperties };
    for (const [name, value] of Object.entries(siblingProperties)) {
      const previous = asObject(getRecordValue(targetProperties, name));
      const next = asObject(value);
      setRecordValue(properties, name, previous && next ? mergeReferenceShapes(previous, next) : value);
    }
    merged['properties'] = properties;
  }
  if (Array.isArray(target['required']) && Array.isArray(sibling['required'])) {
    merged['required'] = [...new Set([...target['required'], ...sibling['required']])];
  }
  const targetType = target['type'];
  const siblingType = sibling['type'];
  if (targetType !== undefined && siblingType !== undefined) {
    const types = (value: unknown): unknown[] => (Array.isArray(value) ? value : [value]);
    const accepts = (left: unknown, right: unknown) =>
      left === right ||
      (left === 'integer' && right === 'number') ||
      (left === 'number' && right === 'integer');
    const intersection = [
      ...new Set(
        types(targetType).flatMap((left) =>
          types(siblingType)
            .filter((right) => accepts(left, right))
            .map((right) => (left === 'integer' || right === 'integer' ? 'integer' : left)),
        ),
      ),
    ];
    if (intersection.length === 0) {
      throw new TableflowError('SCHEMA_UNSUPPORTED', 'JSON Schema $ref has incompatible type constraints');
    }
    merged['type'] = intersection.length === 1 ? intersection[0] : intersection;
  }
  for (const key of ['items', 'additionalProperties']) {
    const left = asObject(target[key]);
    const right = asObject(sibling[key]);
    if (left && right) merged[key] = mergeReferenceShapes(left, right);
  }
  return merged;
}

// These wrapper annotations leave the choice of the physical field to the data branch.
const nullableAnnotations = new Set([
  '$schema',
  '$id',
  'id',
  '$anchor',
  '$comment',
  '$defs',
  'definitions',
  'title',
  'description',
  'default',
  'examples',
  'deprecated',
  'readOnly',
  'writeOnly',
  'connect.index',
]);

function nullableShape(
  source: Record<string, unknown>,
  expand: (branch: unknown) => unknown,
): Record<string, unknown> | undefined {
  const keyword = source['oneOf'] === undefined ? 'anyOf' : 'oneOf';
  const branches = source[keyword];
  if (!Array.isArray(branches) || branches.length !== 2) return;
  const annotations = { ...source };
  delete annotations[keyword];
  if (!Object.keys(annotations).every((key) => nullableAnnotations.has(key))) return;

  const shapes = branches.map((branch) => object(expand(branch), 'JSON data branch'));
  const nil = shapes.findIndex(
    (shape) =>
      shape['type'] === 'null' &&
      Object.keys(shape).every((key) => key === 'type' || nullableAnnotations.has(key)),
  );
  if (nil === -1) return;
  const data = shapes[1 - nil]!;
  if (
    typeof data['type'] !== 'string' ||
    data['type'] === 'null' ||
    (keyword === 'oneOf' && data['nullable'] === true)
  )
    return;
  // Only the data branch can declare a Connect logical type through its title.
  // The field description and position come from the surrounding record.
  delete annotations['title'];
  return { ...data, ...annotations, nullable: true };
}

export function resolveJsonSchemaReferences(
  schema: Record<string, unknown>,
  references: readonly JsonSchemaReference[] = [],
): Record<string, unknown> {
  const draft = schemaDraft(schema);
  assertSupportedReferenceScopes(schema, draft, 'the root document');
  for (const reference of references) {
    assertSupportedReferenceScopes(reference.schema, draft, `reference '${reference.name}'`);
  }
  const { root, aliases } = referenceDocuments(schema, references, draft);
  let expandedNodes = 0;
  const expand = (
    input: unknown,
    document: JsonSchemaDocument,
    resolving: ReadonlySet<string>,
    depth: number,
  ): unknown => {
    expandedNodes += 1;
    if (expandedNodes > MAX_SCHEMA_EXPANSION_NODES || depth > MAX_SCHEMA_EXPANSION_DEPTH) {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        `JSON Schema reference expansion exceeded its ${MAX_SCHEMA_EXPANSION_NODES}-node or ${MAX_SCHEMA_EXPANSION_DEPTH}-level limit`,
      );
    }
    if (typeof input === 'boolean') return input;
    const source = object(input, 'JSON Schema type');
    // The validator keeps the original alternatives and all their constraints.
    const nullable = nullableShape(source, (branch) => expand(branch, document, resolving, depth + 1));
    if (nullable) return nullable;
    const reference = source['$ref'];
    let result: Record<string, unknown> = source;
    if (reference !== undefined) {
      if (typeof reference !== 'string') {
        throw new TableflowError('SCHEMA_REGISTRY_INVALID', 'JSON Schema $ref must be a string');
      }
      const hash = reference.indexOf('#');
      const name = hash < 0 ? reference : reference.slice(0, hash);
      let fragment: string;
      try {
        fragment = hash < 0 ? '' : decodeURIComponent(reference.slice(hash + 1));
      } catch (cause) {
        throw new TableflowError(
          'SCHEMA_REGISTRY_INVALID',
          `JSON Schema reference '${reference}' has an invalid fragment`,
          { cause },
        );
      }
      let targetDocument: JsonSchemaDocument | undefined = document;
      if (name) {
        targetDocument = aliases.get(name);
        if (!targetDocument && document.id) {
          try {
            targetDocument = aliases.get(new URL(name, document.id).href)!;
          } catch {
            // The identifier may be a Schema Registry reference name rather than a URI.
          }
        }
        if (!targetDocument) {
          throw new TableflowError(
            'SCHEMA_UNSUPPORTED',
            `JSON Schema reference '${reference}' was not provided by Schema Registry`,
          );
        }
      }
      const target = resolveJsonPointer(targetDocument.schema, fragment, draft);
      const targetIdentity = `${targetDocument.identity}#${fragment}`;
      if (resolving.has(targetIdentity)) {
        throw new TableflowError(
          'SCHEMA_UNSUPPORTED',
          `Recursive JSON Schema reference '${reference}' cannot be mapped to an Iceberg row`,
        );
      }
      const expandedTarget = expand(
        target,
        targetDocument,
        new Set([...resolving, targetIdentity]),
        depth + 1,
      );
      if (typeof expandedTarget !== 'object' || expandedTarget === null || Array.isArray(expandedTarget)) {
        throw new TableflowError(
          'SCHEMA_UNSUPPORTED',
          `JSON Schema reference '${reference}' must resolve to an object schema`,
        );
      }
      if (draft === 'draft-04' || draft === 'draft-06' || draft === 'draft-07') {
        result = { ...(expandedTarget as Record<string, unknown>) };
      } else {
        const siblings = { ...source };
        delete siblings['$ref'];
        const expandedSiblings = expand(siblings, document, resolving, depth + 1) as Record<string, unknown>;
        return mergeReferenceShapes(expandedTarget as Record<string, unknown>, expandedSiblings);
      }
    }

    const expanded: Record<string, unknown> = { ...result };
    const properties = result['properties'];
    if (typeof properties === 'object' && properties !== null && !Array.isArray(properties)) {
      expanded['properties'] = Object.fromEntries(
        Object.entries(properties as Record<string, unknown>).map(([name, child]) => [
          name,
          expand(child, document, resolving, depth + 1),
        ]),
      );
    }
    const items = result['items'];
    if (Array.isArray(items))
      expanded['items'] = items.map((child) => expand(child, document, resolving, depth + 1));
    else if (typeof items === 'object' && items !== null)
      expanded['items'] = expand(items, document, resolving, depth + 1);
    const additional = result['additionalProperties'];
    if (typeof additional === 'object' && additional !== null) {
      expanded['additionalProperties'] = expand(additional, document, resolving, depth + 1);
    }
    return expanded;
  };
  const expanded = expand(schema, root, new Set(), 0);
  return object(expanded, 'JSON value schema root');
}

function validationValue(value: unknown): { value: unknown; changed: boolean } {
  if (typeof value === 'bigint') {
    const numeric = Number(value);
    return {
      value: Number.isFinite(numeric) ? numeric : value < 0n ? -Number.MAX_VALUE : Number.MAX_VALUE,
      changed: true,
    };
  }
  if (value instanceof LosslessJsonNumber) {
    const numeric = Number(value.text);
    return {
      value: Number.isFinite(numeric)
        ? numeric
        : value.text.startsWith('-')
          ? -Number.MAX_VALUE
          : Number.MAX_VALUE,
      changed: true,
    };
  }
  if (Array.isArray(value)) {
    let changed = false;
    const items = value.map((item) => {
      const normalized = validationValue(item);
      changed ||= normalized.changed;
      return normalized.value;
    });
    return changed ? { value: items, changed: true } : { value, changed: false };
  }
  if (typeof value !== 'object' || value === null) return { value, changed: false };
  const source = value as Record<string, unknown>;
  let changed = false;
  let result: Record<string, unknown> | undefined;
  for (const key of Object.keys(source)) {
    const normalized = validationValue(source[key]);
    if (normalized.changed) {
      result ??= { ...source };
      setRecordValue(result, key, normalized.value);
      changed = true;
    }
  }
  return changed ? { value: result!, changed: true } : { value, changed: false };
}

export function compileJsonSchemaValidator(
  schema: Record<string, unknown>,
  references: readonly JsonSchemaReference[] = [],
): JsonSchemaValidator {
  let validate: ValidateFunction;
  const rulesById = new Map<string, ExactNumberRules>();
  let activeRawValue: unknown;
  try {
    const draft = schemaDraft(schema);
    const options = {
      allErrors: false,
      ownProperties: true,
      strict: false,
      strictNumbers: false,
      code: { regExp: re2RegExp },
    };
    const ajv =
      draft === 'draft-04'
        ? new AjvDraft04(options)
        : draft === 'draft-2019-09'
          ? new Ajv2019(options)
          : draft === 'draft-2020-12'
            ? new Ajv2020(options)
            : new Ajv(options);
    if (draft === 'draft-06') ajv.addMetaSchema(draft6MetaSchema as AnySchemaObject);
    addFormats(ajv);
    ajv.addKeyword({
      keyword: exactNumberKeyword,
      schemaType: 'string',
      errors: false,
      validate: (ruleId: string, candidate: unknown, _parentSchema, dataContext) => {
        const rules = rulesById.get(ruleId);
        if (!rules) return false;
        const raw = valueAtInstancePath(activeRawValue, dataContext?.instancePath ?? '');
        return exactRulesValid(rules, candidate, raw);
      },
    });
    const documents = referenceDocuments(schema, references, draft);
    const rootId = schemaIdentifier(schema, draft);
    const registered = new Map<JsonSchemaDocument, string>();
    for (const [name, document] of documents.aliases) {
      if (document === documents.root) continue;
      const canonical = registered.get(document);
      if (canonical) {
        if (name !== canonical) ajv.addSchema({ $ref: canonical }, name);
        continue;
      }
      let identifier = document.id ?? name;
      try {
        identifier = new URL(identifier, rootId).href.replace(/#$/u, '');
      } catch {
        // Relative identifiers are valid when the root has no absolute identifier.
      }
      if (identifier === rootId) {
        if (canonicalJson(document.schema) === canonicalJson(schema)) continue;
        throw new TableflowError(
          'SCHEMA_REGISTRY_INVALID',
          `Schema Registry reference '${name}' conflicts with the root JSON Schema identifier`,
        );
      }
      let compiledDocument = validationSchema(document.schema, draft, rulesById) as AnySchema;
      if (document.id && typeof compiledDocument === 'object' && compiledDocument !== null) {
        compiledDocument = { ...compiledDocument, [draft === 'draft-04' ? 'id' : '$id']: identifier };
      }
      ajv.addSchema(compiledDocument, identifier);
      registered.set(document, identifier);
      if (name !== identifier) ajv.addSchema({ $ref: identifier }, name);
    }
    validate = ajv.compile(validationSchema(schema, draft, rulesById) as AnySchema);
  } catch (cause) {
    const missingRef =
      typeof cause === 'object' && cause !== null
        ? (cause as Record<string, unknown>)['missingRef']
        : undefined;
    if (typeof missingRef === 'string') {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        `JSON Schema reference '${missingRef}' was not provided by Schema Registry`,
        { cause },
      );
    }
    if (cause instanceof TableflowError) throw cause;
    throw new TableflowError('SCHEMA_REGISTRY_INVALID', 'Schema Registry returned an invalid JSON Schema', {
      cause,
    });
  }

  return (value) => {
    const candidate = validationValue(value).value;
    activeRawValue = value;
    let valid: boolean;
    try {
      valid = validate(candidate);
    } finally {
      activeRawValue = undefined;
    }
    if (valid) return;
    const error = validate.errors?.[0];
    const path = error?.instancePath || '/';
    const detail = error?.message ?? 'does not satisfy the schema';
    throw new TableflowError('KAFKA_RECORD_INVALID', `Kafka JSON at '${path}' ${detail}`);
  };
}

function connectParameters(schema: Record<string, unknown>): Record<string, unknown> {
  const parameters = schema['connect.parameters'];
  return typeof parameters === 'object' && parameters !== null && !Array.isArray(parameters)
    ? (parameters as Record<string, unknown>)
    : {};
}

function decodeBase64(value: string): Uint8Array {
  if (!/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}(?:==)?|[A-Za-z0-9+/]{3}=?|)?$/u.test(value)) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'JSON byte value is not valid base64');
  }
  const bytes = Buffer.from(value, 'base64');
  if (bytes.toString('base64').replace(/=+$/u, '') !== value.replace(/=+$/u, '')) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'JSON byte value is not valid base64');
  }
  return bytes;
}

function jsonType(input: unknown): JsonType {
  const schema = typeof input === 'string' ? { type: input } : object(input, 'JSON Schema type');
  if (schema['prefixItems'] !== undefined) {
    throw new TableflowError(
      'SCHEMA_UNSUPPORTED',
      'JSON Schema tuple arrays cannot be mapped to a homogeneous Iceberg list',
    );
  }
  if (schema['$ref'] !== undefined) {
    throw new TableflowError(
      'SCHEMA_UNSUPPORTED',
      'JSON Schema references are not supported in this materializer slice',
    );
  }
  if (
    schema['oneOf'] !== undefined ||
    schema['anyOf'] !== undefined ||
    schema['allOf'] !== undefined ||
    schema['if'] !== undefined ||
    schema['then'] !== undefined ||
    schema['else'] !== undefined
  ) {
    throw new TableflowError(
      'SCHEMA_UNSUPPORTED',
      'Conditional and multi-branch JSON schemas are not supported',
    );
  }

  let type = schema['type'];
  let nullable = schema['nullable'] === true;
  if (Array.isArray(type)) {
    const branches = type.filter((branch) => branch !== 'null');
    nullable ||= branches.length !== type.length;
    if (branches.length !== 1) {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        'JSON type unions must have one data type and may include null',
      );
    }
    type = branches[0];
  }
  if (type === undefined && schema['properties'] !== undefined) type = 'object';

  const connectType = schema['connect.type'];
  const title = typeof schema['title'] === 'string' ? schema['title'] : '';
  const format = typeof schema['format'] === 'string' ? schema['format'] : '';
  const parameters = connectParameters(schema);
  if (title.endsWith('.Date') || (format === 'date' && (type === undefined || type === 'string'))) {
    return { type: 'date', nullable };
  }
  if (title.endsWith('.Time') || schema['flink.type'] === 'time') {
    const precision = schema['flink.precision'] ?? 3;
    if (!Number.isSafeInteger(precision) || (precision as number) < 0 || (precision as number) > 3) {
      throw new TableflowError('SCHEMA_UNSUPPORTED', 'JSON time precision must be an integer from 0 to 3');
    }
    return { type: 'time', nullable };
  }
  if (
    title.endsWith('.Timestamp') ||
    schema['flink.type'] === 'timestamp' ||
    (format === 'date-time' && (type === undefined || type === 'string'))
  ) {
    if (title.endsWith('.Timestamp') || schema['flink.type'] === 'timestamp') {
      const precision = schema['flink.precision'] ?? 3;
      if (!Number.isSafeInteger(precision) || (precision as number) < 0 || (precision as number) > 6) {
        throw new TableflowError(
          'SCHEMA_UNSUPPORTED',
          'JSON timestamp precision must be an integer from 0 to 6',
        );
      }
    }
    return { type: schema['flink.type'] === 'timestamp' ? 'timestamp' : 'timestamptz', nullable };
  }
  if (title.endsWith('.Decimal')) {
    const precision = Number(parameters['precision'] ?? 38);
    const scale = Number(parameters['scale'] ?? 0);
    if (
      !Number.isInteger(precision) ||
      precision < 1 ||
      precision > 38 ||
      !Number.isInteger(scale) ||
      scale < 0 ||
      scale > precision
    ) {
      throw new TableflowError('SCHEMA_UNSUPPORTED', 'JSON decimal precision and scale must fit Iceberg');
    }
    return { type: `decimal(${precision},${scale})`, nullable };
  }
  if (connectType === 'int8' || connectType === 'int16' || connectType === 'int32') {
    return { type: 'int', nullable };
  }
  if (connectType === 'int64') return { type: 'long', nullable };
  if (connectType === 'float32') return { type: 'float', nullable };
  if (connectType === 'float64') return { type: 'double', nullable };
  if (connectType === 'bytes') return { type: 'binary', nullable };

  if (
    type === undefined &&
    Array.isArray(schema['enum']) &&
    schema['enum'].every((value) => typeof value === 'string')
  ) {
    return { type: 'string', nullable };
  }
  switch (type) {
    case 'boolean':
      return { type: 'boolean', nullable };
    case 'integer':
      return { type: 'long', nullable };
    case 'number':
      return { type: 'double', nullable };
    case 'string':
      return { type: 'string', nullable };
    case 'array': {
      const item = jsonType(schema['items']);
      return {
        type: { type: 'list', element: item.type, elementRequired: !item.nullable },
        nullable,
      };
    }
    case 'object': {
      if (schema['properties'] !== undefined) {
        return { type: { type: 'struct', fields: jsonSchemaFieldDefinitions(schema) }, nullable };
      }
      const additional = schema['additionalProperties'];
      if (additional === undefined || additional === false || additional === true) {
        throw new TableflowError(
          'SCHEMA_UNSUPPORTED',
          'JSON object schemas need properties or a typed additionalProperties value',
        );
      }
      const value = jsonType(additional);
      return {
        type: { type: 'map', key: 'string', value: value.type, valueRequired: !value.nullable },
        nullable,
      };
    }
    default:
      throw new TableflowError('SCHEMA_UNSUPPORTED', `JSON Schema type '${String(type)}' is not supported`);
  }
}

export function jsonSchemaFieldDefinitions(input: unknown): FieldDefinition[] {
  const schema = object(input, 'JSON object schema');
  for (const keyword of ['allOf', 'anyOf', 'oneOf', 'if', 'then', 'else']) {
    if (schema[keyword] !== undefined) {
      throw new TableflowError(
        'SCHEMA_UNSUPPORTED',
        `JSON Schema '${keyword}' at the record root cannot be mapped to an Iceberg row`,
      );
    }
  }
  const properties = object(schema['properties'], 'JSON Schema properties');
  const required = new Set(
    Array.isArray(schema['required'])
      ? schema['required'].filter((name): name is string => typeof name === 'string')
      : [],
  );
  const names = Object.keys(properties).sort((left, right) => {
    const leftIndex = Number(object(properties[left], `Property ${left}`)['connect.index'] ?? Infinity);
    const rightIndex = Number(object(properties[right], `Property ${right}`)['connect.index'] ?? Infinity);
    return leftIndex - rightIndex || left.localeCompare(right);
  });
  return names.map((name): FieldDefinition => {
    const property = object(properties[name], `Property ${name}`);
    const mapped = jsonType(property);
    return {
      name,
      type: mapped.type,
      required: required.has(name) && !mapped.nullable,
      ...(typeof property['description'] === 'string' && { doc: property['description'] }),
    };
  });
}

function epochDay(value: string): number {
  const match = /^(\d{4})-(\d{2})-(\d{2})$/u.exec(value);
  if (!match) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'JSON date value is invalid');
  }
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  const date = new Date(0);
  date.setUTCHours(0, 0, 0, 0);
  date.setUTCFullYear(year, month - 1, day);
  if (date.getUTCFullYear() !== year || date.getUTCMonth() !== month - 1 || date.getUTCDate() !== day) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'JSON date value is invalid');
  }
  return Math.trunc(date.getTime() / 86_400_000);
}

function epochMicros(value: string): bigint {
  const match = /^(\d{4}-\d{2}-\d{2})[Tt](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?([Zz]|[+-]\d{2}:\d{2})$/u.exec(
    value,
  );
  if (!match) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'JSON date-time value is invalid');
  }
  const hour = Number(match[2]);
  const minute = Number(match[3]);
  const second = Number(match[4]);
  if (hour > 23 || minute > 59 || second > 59) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'JSON date-time value is invalid');
  }
  const fraction = match[5] ?? '';
  if (fraction.length > 6 && /[1-9]/u.test(fraction.slice(6))) {
    throw new TableflowError(
      'KAFKA_RECORD_INVALID',
      'JSON date-time value has sub-microsecond precision that Iceberg cannot represent',
    );
  }
  const offset = match[6]!;
  let offsetMinutes = 0;
  if (offset !== 'Z' && offset !== 'z') {
    const offsetHours = Number(offset.slice(1, 3));
    const offsetRemainder = Number(offset.slice(4, 6));
    if (offsetHours > 23 || offsetRemainder > 59) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'JSON date-time value is invalid');
    }
    const sign = offset[0] === '+' ? 1 : -1;
    offsetMinutes = sign * (offsetHours * 60 + offsetRemainder);
  }
  const days = BigInt(epochDay(match[1]!));
  const fractionalMicros = BigInt(fraction.slice(0, 6).padEnd(6, '0'));
  const localMicros =
    days * 86_400_000_000n +
    BigInt(hour) * 3_600_000_000n +
    BigInt(minute) * 60_000_000n +
    BigInt(second) * 1_000_000n +
    fractionalMicros;
  return localMicros - BigInt(offsetMinutes) * 60_000_000n;
}

export function normalizeJsonValue(
  value: unknown,
  input: unknown,
  suppliedOnly = false,
  deleteKey?: unknown,
): unknown {
  if (value === null || value === undefined) return value ?? null;
  const schema = typeof input === 'string' ? { type: input } : object(input, 'JSON Schema type');
  let type = schema['type'];
  if (Array.isArray(type)) {
    const branches = type.filter((branch) => branch !== 'null');
    if (branches.length !== 1) return value;
    type = branches[0];
  }
  if (type === undefined && schema['properties'] !== undefined) type = 'object';
  const title = typeof schema['title'] === 'string' ? schema['title'] : '';
  const format = typeof schema['format'] === 'string' ? schema['format'] : '';
  const connectType = schema['connect.type'];
  if ((type === 'integer' || connectType === 'int64') && value instanceof LosslessJsonNumber) {
    const integer = exactInteger(value.text);
    if (integer === undefined) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'JSON integer value is not mathematically integral');
    }
    value = integer;
  }
  const integerRange: readonly [bigint, bigint] | undefined =
    connectType === 'int8'
      ? [-128n, 127n]
      : connectType === 'int16'
        ? [-32_768n, 32_767n]
        : connectType === 'int32'
          ? [-(1n << 31n), (1n << 31n) - 1n]
          : undefined;
  if (integerRange) {
    const integer =
      typeof value === 'bigint'
        ? value
        : value instanceof LosslessJsonNumber
          ? exactInteger(value.text)
          : typeof value === 'number' && Number.isSafeInteger(value)
            ? BigInt(value)
            : undefined;
    if (integer === undefined || integer < integerRange[0] || integer > integerRange[1]) {
      throw new TableflowError(
        'KAFKA_RECORD_INVALID',
        `JSON value is outside the Connect '${String(connectType)}' integer range`,
      );
    }
    value = integer;
  }
  if (title.endsWith('.Decimal')) {
    const scale = Number(connectParameters(schema)['scale'] ?? 0);
    if (value instanceof LosslessJsonNumber) {
      try {
        return decimalStringFromNumber(value.text);
      } catch (cause) {
        throw new TableflowError('KAFKA_RECORD_INVALID', 'JSON decimal value cannot be represented exactly', {
          cause,
        });
      }
    }
    if (
      typeof value === 'number' ||
      typeof value === 'bigint' ||
      // A base64-encoded two's-complement integer can consist entirely of digits.
      (connectType !== 'bytes' && typeof value === 'string' && /^-?\d+(\.\d+)?$/u.test(value))
    ) {
      return String(value);
    }
    const bytes =
      typeof value === 'string' ? decodeBase64(value) : value instanceof Uint8Array ? value : undefined;
    if (!bytes) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'JSON decimal value must be numeric or encoded bytes');
    }
    let integer = 0n;
    for (const byte of bytes) integer = (integer << 8n) | BigInt(byte);
    if (bytes.byteLength > 0 && (bytes[0]! & 0x80) !== 0) {
      integer -= 1n << BigInt(bytes.byteLength * 8);
    }
    const negative = integer < 0n;
    const digits = (negative ? -integer : integer).toString().padStart(scale + 1, '0');
    const decimal = scale === 0 ? digits : `${digits.slice(0, -scale)}.${digits.slice(-scale)}`;
    return negative ? `-${decimal}` : decimal;
  }
  if (connectType === 'bytes' && typeof value === 'string') {
    return decodeBase64(value);
  }
  if (format === 'date' && (type === undefined || type === 'string')) {
    if (typeof value !== 'string') {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'JSON date value must be a string');
    }
    return epochDay(value);
  }
  if (format === 'date-time' && (type === undefined || type === 'string')) {
    if (typeof value !== 'string') {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'JSON date-time value must be a string');
    }
    return epochMicros(value);
  }
  const precision = Number(schema['flink.precision'] ?? 3);
  const timestampMultiplier = precision <= 3 ? 1_000n : 1n;
  if (
    (title.endsWith('.Time') ||
      title.endsWith('.Timestamp') ||
      schema['flink.type'] === 'time' ||
      schema['flink.type'] === 'timestamp') &&
    (typeof value === 'number' || typeof value === 'bigint' || value instanceof LosslessJsonNumber)
  ) {
    const integer =
      typeof value === 'bigint'
        ? value
        : value instanceof LosslessJsonNumber
          ? exactInteger(value.text)
          : Number.isSafeInteger(value)
            ? BigInt(value)
            : undefined;
    if (integer === undefined) {
      throw new TableflowError('KAFKA_RECORD_INVALID', 'JSON timestamp value must be an integer');
    }
    return integer * timestampMultiplier;
  }
  if (type === 'number' && (typeof value === 'bigint' || value instanceof LosslessJsonNumber)) {
    const number = typeof value === 'bigint' ? Number(value) : Number(value.text);
    const underflow = number === 0 && value instanceof LosslessJsonNumber && exactInteger(value.text) !== 0n;
    if (!Number.isFinite(number) || underflow) {
      throw new TableflowError(
        'KAFKA_RECORD_INVALID',
        'JSON number is outside the finite Iceberg double range',
      );
    }
    try {
      const original = typeof value === 'bigint' ? value.toString() : decimalStringFromNumber(value.text);
      if (original !== decimalStringFromNumber(number.toString())) {
        throw new TableflowError(
          'KAFKA_RECORD_INVALID',
          'JSON number would lose decimal precision when stored as an Iceberg double',
        );
      }
    } catch (cause) {
      if (cause instanceof TableflowError) throw cause;
      throw new TableflowError(
        'KAFKA_RECORD_INVALID',
        'JSON number cannot be represented without precision loss as an Iceberg double',
        { cause },
      );
    }
    return number;
  }
  if (type === 'object' && isStruct(value)) {
    const row = value;
    const properties = schema['properties'];
    if (typeof properties === 'object' && properties !== null && !Array.isArray(properties)) {
      // A before image may carry old non-key columns outside the current projection.
      const key = isStruct(deleteKey) ? deleteKey : undefined;
      const supplied = key ? Object.keys(key).filter((name) => Object.hasOwn(row, name)) : Object.keys(row);
      const unrepresented = supplied.find((name) => !Object.hasOwn(properties, name));
      if (unrepresented !== undefined) {
        throw new TableflowError(
          'KAFKA_RECORD_INVALID',
          `JSON object property '${unrepresented}' has no mapped Iceberg field`,
        );
      }
      const output: Record<string, unknown> = {};
      for (const name of suppliedOnly ? supplied : Object.keys(properties)) {
        const child = (properties as Record<string, unknown>)[name];
        setRecordValue(
          output,
          name,
          normalizeJsonValue(getRecordValue(row, name), child, suppliedOnly, key?.[name]),
        );
      }
      return output;
    }
    const additional = schema['additionalProperties'];
    if (additional && typeof additional === 'object' && !Array.isArray(additional)) {
      const entries = Object.entries(row).map(
        ([name, item]) => [name, normalizeJsonValue(item, additional)] as const,
      );
      return suppliedOnly ? new Map(entries) : Object.fromEntries(entries);
    }
  }
  if (type === 'array' && Array.isArray(value)) {
    return value.map((item) => normalizeJsonValue(item, schema['items']));
  }
  return value;
}

export function normalizeJsonRecord(
  value: unknown,
  schema: Record<string, unknown>,
  suppliedOnly = false,
): Record<string, unknown> {
  const normalized = normalizeJsonValue(value, schema, suppliedOnly);
  if (typeof normalized !== 'object' || normalized === null || Array.isArray(normalized)) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'JSON value must decode to an object');
  }
  return normalized as Record<string, unknown>;
}

function evolutionType(input: unknown, root = false): unknown {
  const schema = typeof input === 'string' ? { type: input } : object(input, 'JSON Schema type');
  let type = schema['type'];
  let nullable = schema['nullable'] === true;
  if (Array.isArray(type)) {
    const branches = type.filter((branch) => branch !== 'null');
    nullable ||= branches.length !== type.length;
    if (branches.length !== 1) return type;
    type = branches[0];
  }
  if (type === undefined && schema['properties'] !== undefined) type = 'object';
  let result: unknown = type;
  if (type === 'object' && schema['properties'] !== undefined) {
    const properties = object(schema['properties'], 'JSON Schema properties');
    const required = new Set(Array.isArray(schema['required']) ? schema['required'] : []);
    result = {
      type: 'record',
      fields: Object.entries(properties).map(([name, property]) => {
        const child = object(property, `Property ${name}`);
        const childType = evolutionType(child);
        const childNullable = Array.isArray(childType) && childType.includes('null');
        const optional = !required.has(name) || childNullable || child['nullable'] === true;
        const normalizedType = childNullable ? childType.find((branch) => branch !== 'null') : childType;
        return {
          name,
          type: optional ? ['null', normalizedType] : normalizedType,
          ...(optional && { default: null }),
        };
      }),
    };
  } else if (type === 'array') {
    result = { type: 'array', items: evolutionType(schema['items']) };
  } else if (type === 'object' && typeof schema['additionalProperties'] === 'object') {
    result = { type: 'map', values: evolutionType(schema['additionalProperties']) };
  }
  // Each materialized row is a record. Its fields retain their own nullability.
  return nullable && !root ? ['null', result] : result;
}

export function jsonSchemaForEvolution(schema: Record<string, unknown>): Record<string, unknown> {
  const normalized = evolutionType(schema, true);
  const root =
    typeof normalized === 'object' && normalized !== null
      ? (normalized as Record<string, unknown>)
      : undefined;
  if (root?.['type'] !== 'record') {
    throw new TableflowError('SCHEMA_UNSUPPORTED', 'JSON value schema root must be an object');
  }
  return root;
}
