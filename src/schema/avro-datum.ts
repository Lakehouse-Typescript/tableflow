import { Buffer } from 'node:buffer';
import { createRequire } from 'node:module';
import { pathToFileURL } from 'node:url';
const require = createRequire(import.meta.url);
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
const entry = pathToFileURL(require.resolve('avro-type'));
const avro = (await import(entry.href)) as AvroModule;

async function legacyCompiler(): Promise<CompileDatum> {
  // The 0.1 release exposes file codecs through its public entry point.
  const legacy = (await import(new URL('./avro/type.js', entry).href)) as InternalModule;
  return (schema) => {
    const datum = legacy.compile(schema);
    return {
      decode: (bytes) => datum.fromBuffer(bytes),
    };
  };
}

const compileDatum = avro.compileAvroDatum ?? (await legacyCompiler());
const cache = new Map<string, Datum>();
function compiled(text: string): Datum {
  let datum = cache.get(text);
  if (datum !== undefined) return datum;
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
