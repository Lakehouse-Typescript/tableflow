export interface AvroReferenceDefinition {
  name: string;
  schema: unknown;
}

function avroDefinitionName(schema: Record<string, unknown>): string | undefined {
  if (typeof schema['name'] !== 'string' || !schema['name']) return undefined;
  const name = schema['name'];
  if (name.includes('.')) return name;
  return typeof schema['namespace'] === 'string' && schema['namespace']
    ? `${schema['namespace']}.${name}`
    : name;
}

export function expandAvroReferences(
  schema: unknown,
  references: readonly AvroReferenceDefinition[],
): unknown {
  const names = new Map<string, AvroReferenceDefinition>();
  const ambiguousShortNames = new Set<string>();
  for (const reference of references) {
    names.set(reference.name, reference);
    if (
      typeof reference.schema === 'object' &&
      reference.schema !== null &&
      !Array.isArray(reference.schema)
    ) {
      const definition = reference.schema as Record<string, unknown>;
      const fullName = avroDefinitionName(definition);
      if (fullName) names.set(fullName, reference);
      const shortName =
        typeof definition['name'] === 'string' ? definition['name'].split('.').at(-1)! : undefined;
      if (shortName) {
        if (names.has(shortName) && names.get(shortName) !== reference) {
          ambiguousShortNames.add(shortName);
        } else {
          names.set(shortName, reference);
        }
      }
    }
  }
  for (const shortName of ambiguousShortNames) names.delete(shortName);

  const inserted = new Set<string>();
  const expand = (input: unknown, namespace = ''): unknown => {
    if (typeof input === 'string') {
      const fullName = input.includes('.') || !namespace ? input : `${namespace}.${input}`;
      const reference = names.get(fullName) ?? (fullName === input ? names.get(input) : undefined);
      if (!reference) return input;
      if (inserted.has(reference.name)) return input;
      inserted.add(reference.name);
      const referenced = reference.schema as Record<string, unknown>;
      const childName = avroDefinitionName(referenced);
      const childNamespace = childName?.includes('.')
        ? childName.slice(0, childName.lastIndexOf('.'))
        : namespace;
      return expand(reference.schema, childNamespace);
    }
    if (Array.isArray(input)) return input.map((item) => expand(item, namespace));
    if (typeof input !== 'object' || input === null) return input;

    const source = input as Record<string, unknown>;
    const fullName = avroDefinitionName(source);
    const childNamespace = fullName?.includes('.')
      ? fullName.slice(0, fullName.lastIndexOf('.'))
      : typeof source['namespace'] === 'string'
        ? source['namespace']
        : namespace;
    const result: Record<string, unknown> = { ...source };
    if (Array.isArray(source['fields'])) {
      result['fields'] = source['fields'].map((rawField) => {
        if (typeof rawField !== 'object' || rawField === null || Array.isArray(rawField)) return rawField;
        const field = rawField as Record<string, unknown>;
        return { ...field, type: expand(field['type'], childNamespace) };
      });
    }
    if (source['items'] !== undefined) result['items'] = expand(source['items'], childNamespace);
    if (source['values'] !== undefined) result['values'] = expand(source['values'], childNamespace);
    if (typeof source['type'] === 'object' && source['type'] !== null) {
      result['type'] = expand(source['type'], childNamespace);
    }
    return result;
  };
  return expand(schema);
}
