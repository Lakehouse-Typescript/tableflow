# PostgreSQL changes to Iceberg

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](usage.md)

Use a disposable PostgreSQL database with logical replication enabled, Kafka,
a Confluent-compatible Schema Registry, Kafka Connect with the Debezium
PostgreSQL connector and Confluent Avro converters, and an Iceberg REST
catalog. The sample uses a local warehouse accessible to both the catalog
and Tableflow. Adjust service addresses for your network.

## Create the source

In the `shop` database, run the following as a role that owns the table.
Give the connector role replication and read access and permission to use
the publication.

```sql
CREATE TABLE public.orders (id bigint PRIMARY KEY, status text);
CREATE PUBLICATION shop_orders FOR TABLE public.orders;
INSERT INTO public.orders VALUES (1, 'open'), (2, 'open');
```

Register this connector with Kafka Connect through
`PUT /connectors/shop-orders/config`. Provide connection credentials using
your worker's configured secret provider. The example uses the worker's
environment provider named `env`.

```json
{
  "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
  "database.hostname": "localhost",
  "database.port": "5432",
  "database.dbname": "shop",
  "database.user": "${env:PGUSER}",
  "database.password": "${env:PGPASSWORD}",
  "plugin.name": "pgoutput",
  "slot.name": "shop_orders",
  "publication.name": "shop_orders",
  "publication.autocreate.mode": "disabled",
  "topic.prefix": "shop",
  "table.include.list": "public.orders",
  "key.converter": "io.confluent.connect.avro.AvroConverter",
  "key.converter.schema.registry.url": "http://localhost:8081",
  "value.converter": "io.confluent.connect.avro.AvroConverter",
  "value.converter.schema.registry.url": "http://localhost:8081"
}
```

## Start the materializer

From this checkout run the following commands.

```sh
npm ci
npm run build
node dist/cli.js --config examples/postgres-iceberg.json
```

Tableflow reads the complete Avro envelope using its writer schema. The
`after` record supplies the table columns. It may refer to the named record
defined by `before`. Snapshot and create operations insert a row, updates
replace its value, and a delete and its optional tombstone share one key.
Keep key serialization and partition routing stable.

For a delete, Tableflow compares each key field present in `before` with
the decoded Kafka key. It uses each Avro record's own logical types, so a
timestamp of 1 millisecond matches 1,000 microseconds. A conflicting field
follows the configured [record failure strategy](configuration.md#dead-letter-topic).

## Check schema evolution and replay

After both initial rows appear in `analytics.orders`, run the following SQL
in PostgreSQL. The new optional column has a null default.

```sql
ALTER TABLE public.orders ADD COLUMN note text;
UPDATE public.orders SET status = 'paid', note = 'settled' WHERE id = 1;
DELETE FROM public.orders WHERE id = 2;
```

Query the Iceberg table with your catalog's SQL client.

```sql
SELECT id, status, note, cflt_metadata_offset FROM analytics.orders ORDER BY id;
```

Expect a single row with `1`, `paid`, and `settled`. Restart the same
materializer with the same configuration and rerun the query. The row and
source offset stay stable. To exercise replay locally with generated Avro
frames and real table files, run
`node --test --test-name-pattern='registered Avro' test/materializer-partitions.test.mjs`.

## Verify a local deployment

Run `npm run test:integration:debezium` from the checkout. This starts a
temporary Kafka broker, HTTP Schema Registry and Iceberg REST catalog on
loopback. The test publishes generated Debezium Avro frames, restarts the
materializer between batches, evolves the schema, mixes historical and
current records and checks both delete forms. It verifies the final row
and the next Kafka offset in Iceberg. Set `ICEBERG_CATALOG_CLI` to an
existing catalog CLI file to use a local build.
