// Avro union tags and these small nonnegative integer fields use zigzag encoding.
export function change(key, op, id, version = 1, note = null) {
  const value =
    op === null
      ? null
      : Buffer.from([
          0,
          0,
          0,
          0,
          version,
          0, // before
          ...(id === null
            ? [0]
            : [
                2,
                2 * id,
                ...(version === 1
                  ? []
                  : note === null
                    ? [0]
                    : [2, Buffer.byteLength(note) * 2, ...Buffer.from(note)]),
              ]),
          2,
          op.charCodeAt(0),
        ]);
  return () => ({ key: Buffer.from([0, 0, 0, 0, 9, key.length * 2, ...Buffer.from(key)]), value });
}

export function envelope(version) {
  const fields = [{ name: 'id', type: 'long' }];
  if (version > 1) fields.push({ name: 'note', type: ['null', 'string'], default: null });
  const schema = JSON.stringify({
    type: 'record',
    name: 'Envelope',
    namespace: 'db.public.orders',
    fields: [
      { name: 'before', type: ['null', { type: 'record', name: 'Value', fields }], default: null },
      { name: 'after', type: ['null', 'db.public.orders.Value'], default: null },
      { name: 'op', type: 'string' },
    ],
  });
  return { schema, subject: 'orders-value', version, schemaType: 'AVRO', id: version };
}

export function keySchema() {
  return {
    schema: JSON.stringify({
      type: 'record',
      name: 'Key',
      namespace: 'db.public.orders',
      fields: [{ name: 'order_key', type: 'string' }],
    }),
    subject: 'orders-key',
    version: 1,
    schemaType: 'AVRO',
    id: 9,
  };
}

export function registry(latest = 2) {
  const key = keySchema();
  return {
    baseUrl: 'http://registry.test',
    async fetch(input) {
      const path = new URL(input.url ?? input).pathname;
      if (path === '/schemas/ids/9/versions') return Response.json([{ subject: key.subject, version: 1 }]);
      if (
        path === '/schemas/ids/9' ||
        path === '/subjects/orders-key/versions/latest' ||
        path === '/subjects/orders-key/versions/1'
      )
        return Response.json(key);
      const subject = 'orders-value';
      const version = Number(path.split('/').at(-1));
      if (path === '/subjects/orders-value/versions/latest') return Response.json(envelope(latest));
      if (path === '/subjects/orders-value/versions') return Response.json([1, 2].slice(0, latest));
      if (path === '/compatibility/subjects/orders-value/versions/1')
        return Response.json({ is_compatible: true });
      if (path.startsWith('/subjects/orders-value/versions/')) return Response.json(envelope(version));
      if (path.startsWith('/schemas/ids/') && path.endsWith('/versions'))
        return Response.json([{ subject, version: Number(path.split('/')[3]) }]);
      if (path.startsWith('/schemas/ids/')) return Response.json(envelope(version));
      throw new Error('Unexpected registry path: ' + path);
    },
  };
}
