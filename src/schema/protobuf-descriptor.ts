import { createRequire } from 'node:module';
import protobuf from 'protobufjs';
const require = createRequire(import.meta.url);
const descriptor = require('protobufjs/ext/descriptor') as { FileDescriptorProto: protobuf.Type };
interface DescriptorFile {
  package?: string;
  syntax?: string;
  messageType?: unknown[];
  enumType?: unknown[];
}
interface DescriptorFactory<T> {
  fromDescriptor(value: unknown, context: { edition: string; keepCase: boolean }): T;
}
const messageFactory = protobuf.Type as unknown as DescriptorFactory<protobuf.Type>;
const enumFactory = protobuf.Enum as unknown as DescriptorFactory<protobuf.Enum>;
export function isProtobufDescriptor(source: string): boolean {
  const text = source.trim();
  return text.length >= 8 && text.length % 4 === 0 && /^[A-Za-z0-9+/]+={0,2}$/u.test(text);
}
export function addProtobufDescriptor(root: protobuf.Root, source: string): { package: string | undefined } {
  const file = descriptor.FileDescriptorProto.toObject(
    descriptor.FileDescriptorProto.decode(Buffer.from(source, 'base64')),
  ) as DescriptorFile;
  if (!file.messageType) throw new Error('Invalid serialized Protobuf descriptor');
  const namespace = file.package ? root.define(file.package) : root;
  const context = { edition: file.syntax || 'proto2', keepCase: true };
  for (const message of file.messageType) namespace.add(messageFactory.fromDescriptor(message, context));
  for (const enumeration of file.enumType ?? [])
    namespace.add(enumFactory.fromDescriptor(enumeration, context));
  return { package: file.package };
}
