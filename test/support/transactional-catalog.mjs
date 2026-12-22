/** Adapt the in-memory catalog fixtures to the Iceberg transaction API. */
export function mockCatalogConnect(t, RestCatalog, connect) {
  return t.mock.method(RestCatalog, 'connect', async function (...args) {
    const catalog = await connect.apply(this, args);
    if (typeof catalog.transaction === 'function') return catalog;
    let table;
    for (const method of ['createTable', 'loadTable']) {
      if (typeof catalog[method] !== 'function') continue;
      const original = catalog[method].bind(catalog);
      catalog[method] = async (...parameters) => {
        table = await original(...parameters);
        return table;
      };
    }
    catalog.transaction = async (_identifier, work, transactionOptions = {}) => {
      if (!table) throw new Error('The fixture table has not been loaded');
      if (!table.currentSnapshot) {
        table.currentSnapshot = () => {
          const snapshots = table.metadata?.snapshots ?? [];
          const head = table.metadata?.['current-snapshot-id'];
          return snapshots.find((snapshot) => snapshot['snapshot-id'] === head) ?? snapshots.at(-1);
        };
      }
      const head =
        table.metadata?.['current-snapshot-id'] ?? table.currentSnapshot()?.['snapshot-id'] ?? null;
      const transaction = { table };
      for (const method of ['append', 'mergeInto', 'deleteEqual']) {
        if (typeof table[method] === 'function') {
          transaction[method] = (rows, options = {}) =>
            table[method](rows, {
              ...options,
              retries: transactionOptions.retries ?? 0,
              expectedSnapshotId: head,
            });
        }
      }
      return work(transaction);
    };
    return catalog;
  });
}
