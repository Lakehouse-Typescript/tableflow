import { randomUUID } from 'node:crypto';
import { decodeConfluentFrame } from './confluent-frame.js';
import { compileJsonSchemaValidator } from './json-schema.js';
import type { JsonSchemaValidator } from './json-schema.js';
import { TableflowError } from './errors.js';
import { exactInteger, LosslessJsonNumber } from './json-number.js';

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

function decodeUtf8(input: Uint8Array): string {
  try {
    return new TextDecoder('utf-8', { fatal: true }).decode(input);
  } catch (cause) {
    throw new TableflowError('KAFKA_RECORD_INVALID', 'Kafka JSON is not valid UTF-8', { cause });
  }
}

export function parseLosslessJson(text: string, options: LosslessJsonOptions = {}): unknown {
  const marker = `\u0000tableflow-number-${randomUUID()}-`;
  const numbers = new Map<string, bigint | LosslessJsonNumber>();
  const numberPattern = /-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/uy;
  const output: string[] = [];
  let offset = 0;
  let segmentStart = 0;
  let integerIndex = 0;
  while (offset < text.length) {
    const character = text[offset]!;
    if (character === '"') {
      offset += 1;
      while (offset < text.length) {
        if (text[offset] === '\\') {
          offset += 2;
        } else if (text[offset] === '"') {
          offset += 1;
          break;
        } else {
          offset += 1;
        }
      }
      continue;
    }
    if (character === '-' || (character >= '0' && character <= '9')) {
      numberPattern.lastIndex = offset;
      const match = numberPattern.exec(text);
      if (match) {
        const token = match[0];
        // A number cannot be an object member name. Replacing it with a
        // quoted placeholder would otherwise turn invalid JSON into valid JSON.
        let following = offset + token.length;
        while (following < text.length && /[ \t\r\n]/u.test(text[following]!)) following += 1;
        if (text[following] === ':') throw new SyntaxError('JSON object member names must be strings');
        const integer =
          options.preserveNumberLexemes && /[.eE]/u.test(token) ? undefined : exactInteger(token);
        if (
          integer !== undefined &&
          (integer > BigInt(Number.MAX_SAFE_INTEGER) || integer < BigInt(Number.MIN_SAFE_INTEGER))
        ) {
          const replacement = `${marker}${integerIndex}`;
          numbers.set(replacement, integer);
          output.push(text.slice(segmentStart, offset), JSON.stringify(replacement));
          offset += token.length;
          segmentStart = offset;
          integerIndex += 1;
          continue;
        }
        if (integer === undefined) {
          const replacement = `${marker}${integerIndex}`;
          numbers.set(replacement, new LosslessJsonNumber(token));
          output.push(text.slice(segmentStart, offset), JSON.stringify(replacement));
          offset += token.length;
          segmentStart = offset;
          integerIndex += 1;
          continue;
        }
        offset += token.length;
        continue;
      }
    }
    offset += 1;
  }
  output.push(text.slice(segmentStart));
  const parsed = JSON.parse(output.join(''), (_key, value: unknown) =>
    typeof value === 'string' ? (numbers.get(value) ?? value) : value,
  ) as unknown;
  const pending = [parsed];
  while (pending.length > 0) {
    const value = pending.pop();
    if (typeof value === 'number' && !Number.isFinite(value)) {
      throw new SyntaxError('JSON number is outside the finite numeric range');
    }
    if (Array.isArray(value)) {
      for (const child of value) pending.push(child);
    } else if (typeof value === 'object' && value !== null) {
      for (const child of Object.values(value)) pending.push(child);
    }
  }
  return parsed;
}

export function decodeJsonPayload(input: Uint8Array): unknown {
  try {
    return parseLosslessJson(decodeUtf8(input), { preserveNumberLexemes: true });
  } catch (cause) {
    if (cause instanceof TableflowError) throw cause;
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
