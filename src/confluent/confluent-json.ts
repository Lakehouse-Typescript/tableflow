import { decodeConfluentFrame } from './confluent-frame.js';
import { compileJsonSchemaValidator } from '../schema/json-schema.js';
import type { JsonSchemaValidator } from '../schema/json-schema.js';
import { TableflowError } from '../errors.js';
import { exactInteger, LosslessJsonNumber } from '../json-number.js';

export interface DecodedConfluentJson {
  schema: Record<string, unknown>;
  value: unknown;
}

export interface ConfluentJsonDecoderOptions {
  schema?: Record<string, unknown>;
  validate?: JsonSchemaValidator;
}

export interface LosslessJsonOptions {
  preserveNumberLexemes?: boolean;
}

class DuplicateFieldError extends SyntaxError {}

const utf8 = new TextDecoder('utf-8', { fatal: true });

function decodeUtf8(input: Uint8Array): string {
  try {
    return utf8.decode(input);
  } catch (cause) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Kafka JSON is not valid UTF-8', { cause });
  }
}

function jsonNumber(value: number, token: string, preserve: boolean): number | bigint | LosslessJsonNumber {
  if (!/[.eE]/u.test(token)) return Number.isSafeInteger(value) ? value : BigInt(token);
  if (preserve) return new LosslessJsonNumber(token);
  const integer = exactInteger(token);
  if (integer === undefined) return new LosslessJsonNumber(token);
  return Number.isSafeInteger(value) ? value : integer;
}

export function parseLosslessJson(text: string, options: LosslessJsonOptions = {}): unknown {
  // Node 22 gives the reviver the original numeric token, even when its
  // binary64 conversion rounded or overflowed. Plain short integers need no reviver.
  const parsed: unknown = /\d[.eE]|\d{16}/u.test(text)
    ? JSON.parse(text, (_key, value: unknown, context?: { source?: string }) => {
        if (typeof value !== 'number') return value;
        if (!context?.source) throw new SyntaxError('Expected the original JSON number token');
        return jsonNumber(value, context.source, options.preserveNumberLexemes === true);
      })
    : JSON.parse(text);

  if (!text.includes(',')) return parsed;
  // Every field has one unquoted colon. Parsing collapses repeated names,
  // including escaped spellings, so a duplicate leaves an unmatched colon.
  let fields = 0;
  let quoted = false;
  for (let i = 0; i < text.length; i++) {
    if (text[i] === '\\') i++;
    else if (text[i] === '"') quoted = !quoted;
    else if (!quoted && text[i] === ':') fields++;
  }
  if (fields < 2) return parsed;

  const pending = [parsed];
  while (pending.length) {
    const node = pending.pop();
    if (!node || typeof node !== 'object' || node instanceof LosslessJsonNumber) continue;
    const children = Array.isArray(node) ? node : Object.values(node);
    if (!Array.isArray(node)) fields -= children.length;
    for (const child of children) if (child && typeof child === 'object') pending.push(child);
  }
  if (fields) throw new DuplicateFieldError('Duplicate JSON field');
  return parsed;
}

export function decodeJsonPayload(input: Uint8Array): unknown {
  try {
    return parseLosslessJson(decodeUtf8(input), { preserveNumberLexemes: true });
  } catch (cause) {
    if (cause instanceof TableflowError) throw cause;
    if (cause instanceof DuplicateFieldError) {
      throw new TableflowError('KAFKA_RECORD_INVALID', cause.message, { cause });
    }
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Kafka value is not valid JSON', { cause });
  }
}

export function decodeConfluentJson(
  input: Uint8Array,
  schemaText: string,
  framed: boolean,
  options: ConfluentJsonDecoderOptions = {},
): DecodedConfluentJson {
  let schema: unknown = options.schema;
  if (schema === undefined) {
    try {
      schema = parseLosslessJson(schemaText, { preserveNumberLexemes: true });
    } catch (cause) {
      throw new TableflowError('SCHEMA_REGISTRY_INVALID', 'Registry returned invalid JSON Schema text', {
        cause,
      });
    }
  }
  if (typeof schema !== 'object' || schema === null || Array.isArray(schema)) {
    throw new TableflowError('SCHEMA_UNSUPPORTED', 'JSON Schema root must be an object');
  }
  const validate = options.validate ?? compileJsonSchemaValidator(schema as Record<string, unknown>);
  try {
    const payload = framed ? decodeConfluentFrame(input).payload : input;
    const value = decodeJsonPayload(payload);
    validate(value);
    return {
      schema: schema as Record<string, unknown>,
      value,
    };
  } catch (cause) {
    if (cause instanceof TableflowError && cause.code === 'KAFKA_RECORD_INVALID') throw cause;
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Kafka value is not valid JSON', { cause });
  }
}
