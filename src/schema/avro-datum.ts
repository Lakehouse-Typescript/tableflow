import { Buffer } from 'node:buffer';
import { createRequire } from 'node:module';
import { dirname, join } from 'node:path';

interface Datum {
  decode(bytes: Buffer): unknown;
}
type CompileDatum = (schema: unknown) => Datum;
interface AvroModule {
  compileAvroDatum?: CompileDatum;
}
interface InternalDatum {
  fromBuffer(bytes: Buffer): unknown;
}
interface InternalModule {
  compile(schema: unknown): InternalDatum;
}
function loadCompiler(): CompileDatum {
  const require = createRequire(import.meta.url);
  const avro = require('avro-type') as AvroModule;
  if (avro.compileAvroDatum) return avro.compileAvroDatum;

  // Version 0.1 exposes its datum compiler beside the file codecs.
  const path = join(dirname(require.resolve('avro-type')), 'avro/type.js');
  const legacy = require(path) as InternalModule;
  return (schema) => {
    const datum = legacy.compile(schema);
    return {
      decode: (bytes) => datum.fromBuffer(bytes),
    };
  };
}

let compileDatum: CompileDatum | undefined;
const cache = new Map<string, Datum>();
function compiled(text: string): Datum {
  let datum = cache.get(text);
  if (datum !== undefined) return datum;
  compileDatum ??= loadCompiler();
  datum = compileDatum(JSON.parse(text) as unknown);
  if (cache.size >= 256) cache.delete(cache.keys().next().value!);
  cache.set(text, datum);
  return datum;
}
export function validateAvroSchema(text: string): void {
  compiled(text);
}
export function decodeAvroDatum(text: string, bytes: Uint8Array): unknown {
  const buffer = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  return compiled(text).decode(buffer);
}
