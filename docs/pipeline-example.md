# Local Iceberg pipeline

From the Tableflow checkout, run `npm ci` and then `npm run example:iceberg`.
The example requires Node.js 22.15 or later, npm, OpenSSL, Python 3 with
`venv`, and network access to install the isolated catalog and PyIceberg.
Kafka, the catalog, the warehouse, and the Python environment live in a
temporary directory that is removed when the example exits.

The example produces 1,000 orders across three partitions, writes them to
Iceberg, produces 500 more, and resumes from the saved snapshot offsets.
Both readers check each order, its Kafka partition and offset, and the sum of
amounts. Amounts are integer cents. The output includes commit counts, data
files, elapsed time, and peak memory for the Node process hosting Kafka and
Tableflow.

For a larger run, use `TABLEFLOW_BATCH_SIZE=10000 npm run example:iceberg -- --records 100000`.
The example reports production and materialization times separately. Use
`--typescript-reader-only` to run with the TypeScript reader alone. Set
`PYICEBERG_PYTHON` to an existing Python executable with PyIceberg and PyArrow,
or `ICEBERG_CATALOG_CLI` to an existing catalog CLI, to reuse those installations.

Run `npm run test:integration:recovery` to exercise real process crashes before
and after catalog commits and before Kafka offset commits. The run also checks
group rebalances, concurrent workers, schema evolution, and skipped malformed
JSON records.
