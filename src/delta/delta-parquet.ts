import { Buffer } from 'node:buffer';
import type { RangeFile } from 'iceberg-typescript/parquet';

// The Parquet reader gives embedded field IDs priority over name mapping.
// Delta's unmapped tables use names, even when an OPTIMIZE writer generated
// new IDs. Present a private copy of FileMetaData.schema without field_id.
// Page offsets, column bytes and the stored file stay exactly as written.
const footerWindow = 8192;
const maxFooterBytes = 256 * 1024 * 1024;
const utf8 = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

function invalid(message: string): never {
  throw new Error('Invalid Delta Parquet schema: ' + message);
}

// Only the compact Thrift fields up to and including the schema are visited.
class SchemaReader {
  constructor(
    readonly data: Buffer,
    public position: number,
  ) {}

  byte(): number {
    if (this.position >= this.data.length - 8) invalid('truncated field');
    return this.data[this.position++]!;
  }

  unsigned(): number {
    let value = 0;
    for (let shift = 0; shift <= 28; shift += 7) {
      const byte = this.byte();
      if (shift === 28 && byte > 15) invalid('oversized integer');
      value |= (byte & 127) << shift;
      if (byte < 128) return value >>> 0;
    }
    return invalid('oversized integer');
  }

  signed(): number {
    const n = this.unsigned();
    return (n >>> 1) ^ -(n & 1);
  }

  field(previous: number): { id: number; type: number; delta: number } | undefined {
    const header = this.byte();
    if (header === 0) return;
    const delta = header >>> 4;
    const id = delta ? previous + delta : this.signed();
    if (id < 1 || id > 32767) invalid('invalid field number');
    return { id, type: header & 15, delta };
  }

  list() {
    const header = this.byte();
    const size = header >>> 4;
    return { type: header & 15, count: size === 15 ? this.unsigned() : size };
  }

  skip(type: number, depth = 0): void {
    if (depth > 256) invalid('excessive nesting');
    switch (type) {
      case 1:
      case 2:
        return; // Boolean values are part of the field header.
      case 3:
        this.byte();
        return;
      case 4:
      case 5:
        this.unsigned();
        return;
      case 6:
        for (let i = 0; i < 10; i++) if (this.byte() < 128) return;
        return invalid('oversized long');
      case 7:
        this.position += 8;
        return;
      case 8: {
        const size = this.unsigned();
        this.position += size;
        return;
      }
      case 9:
      case 10: {
        const items = this.list();
        for (let i = 0; i < items.count; i++) this.skip(items.type <= 2 ? 3 : items.type, depth + 1);
        return;
      }
      case 11: {
        const count = this.unsigned();
        if (!count) return;
        const types = this.byte();
        const key = types >>> 4;
        const value = types & 15;
        for (let i = 0; i < count; i++) {
          this.skip(key <= 2 ? 3 : key, depth + 1);
          this.skip(value <= 2 ? 3 : value, depth + 1);
        }
        return;
      }
      case 12: {
        let last = 0;
        for (let field; (field = this.field(last));) {
          last = field.id;
          this.skip(field.type, depth + 1);
        }
        return;
      }
      default:
        return invalid('unknown compact type');
    }
  }
}

function nameOnlyFooter(data: Buffer, length: number): Buffer {
  const reader = new SchemaReader(data, data.length - 8 - length);
  let last = 0;
  for (;;) {
    const field = reader.field(last);
    if (!field) invalid('missing FileMetaData.schema');
    if (field.id === 2) {
      if (field.type !== 9) invalid('expected a schema list');
      break;
    }
    last = field.id;
    reader.skip(field.type);
  }
  const list = reader.list();
  if (list.type !== 12 || !list.count || list.count > length || list.count > 1_000_000)
    invalid('invalid schema elements');
  const parents = [{ remaining: 1, names: new Set<string>() }];
  let output = reader.position;
  for (let i = 0; i < list.count; i++) {
    let previous = 0;
    let emitted = 0;
    let name: string | undefined;
    let children: number | undefined;
    for (;;) {
      const start = reader.position;
      const field = reader.field(previous);
      if (!field) {
        data[output++] = 0;
        break;
      }
      const value = reader.position;
      if (field.id === 4) {
        if (name !== undefined || field.type !== 8) invalid('invalid column name');
        const size = reader.unsigned();
        if (size > data.length - 8 - reader.position) invalid('truncated column name');
        name = utf8.decode(data.subarray(reader.position, reader.position + size));
        reader.position += size;
      } else if (field.id === 5) {
        if (children !== undefined || field.type !== 5) invalid('invalid child count');
        children = reader.signed();
        if (children < 0 || children > list.count - i - 1) invalid('invalid child count');
      } else {
        reader.skip(field.type);
      }
      if (field.id === 9) {
        if (field.type !== 5) invalid('invalid field ID');
        previous = field.id;
        continue;
      }
      let copy = start;
      if (previous !== emitted && field.delta !== 0) {
        // The header following an omitted ID is relative to the last emitted
        // field. A delta from field 9 can only address fields 10 through 24.
        const delta = field.id - emitted;
        if (delta > 0 && delta <= 15) data[output++] = (delta << 4) | field.type;
        else {
          data[output++] = field.type;
          data[output++] = field.id << 1;
        }
        copy = value;
      }
      if (output !== copy) data.copyWithin(output, copy, reader.position);
      output += reader.position - copy;
      emitted = previous = field.id;
    }
    const parent = parents.at(-1);
    if (!parent || name === undefined) invalid('invalid schema tree');
    if (parent.names.has(name)) invalid(`duplicate column '${name}'`);
    parent.names.add(name);
    if (--parent.remaining === 0) parents.pop();
    if (children) parents.push({ remaining: children, names: new Set() });
  }
  if (parents.length) invalid('incomplete schema tree');
  const removed = reader.position - output;
  if (!removed) return data;
  data.copyWithin(output, reader.position);
  const result = data.subarray(0, data.length - removed);
  result.writeUInt32LE(length - removed, result.length - 8);
  return result;
}

export async function deltaParquetByName(file: RangeFile, signal?: AbortSignal): Promise<RangeFile> {
  signal?.throwIfAborted();
  if (file.size < 12) invalid('missing footer');
  const read = async (offset: number, size: number, active = signal) => {
    const bytes = await file.read(offset, size, active);
    if (bytes.byteLength !== size) invalid('truncated range');
    return bytes;
  };
  const size = Math.min(footerWindow, file.size);
  let start = file.size - size;
  let tail = Buffer.from(await read(start, size));
  const length = tail.readUInt32LE(size - 8);
  if (
    !length ||
    length > file.size - 12 ||
    length > maxFooterBytes ||
    tail.toString('ascii', size - 4) !== 'PAR1'
  )
    invalid('invalid footer');
  if (length + 8 > size) {
    const missing = length + 8 - size;
    start -= missing;
    tail = Buffer.concat([await read(start, missing), tail]);
  }
  const suffix = nameOnlyFooter(tail, length);
  return {
    size: start + suffix.length,
    async read(offset, count, active) {
      signal?.throwIfAborted();
      active?.throwIfAborted();
      if (offset >= start) return suffix.subarray(offset - start, offset - start + count);
      if (offset + count <= start) return read(offset, count, active);
      return Buffer.concat([
        await read(offset, start - offset, active),
        suffix.subarray(0, offset + count - start),
      ]);
    },
  };
}
