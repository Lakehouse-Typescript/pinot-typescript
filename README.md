# Pinot TypeScript

Query Kafka events and local rows with SQL in a single Node.js process. This independent TypeScript database implements [Apache Pinot](https://pinot.apache.org/) concepts including columnar segments, star-tree aggregation, inverted and range indexes, and full and partial upserts.

Node.js 22.15+ · [Quick start](#try-it-locally) · [Install from source](#install-from-source) · [CLI](#command-line) · [Guide](https://github.com/Lakehouse-Typescript/pinot-typescript/blob/main/GUIDE.md) · [Table configuration](examples/orders.json) · [Live Kafka example](examples/live.mjs) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Try it locally

From the project directory, install the development tools and run the orders example.

```sh
npm ci
npm run demo
```

Five events describe three orders. An update changes the price of order A, then an older version arrives. The query keeps the newer price, giving EU revenue of 800 cents and US revenue of 500 cents. The second query combines a region lookup and a price range to find one order.

## Embed the database

[Install from source](#install-from-source) to use this checkout in another project. The embedded engine uses zero runtime dependencies.

```js
import { Pinot } from 'pinot-typescript';

const db = new Pinot();
db.createTable({
  tableName: 'orders',
  columns: { id: 'STRING', version: 'LONG', region: 'STRING', cents: 'INT' },
  primaryKeyColumns: ['id'],
  upsertConfig: { mode: 'FULL', comparisonColumns: ['version'] },
  tableIndexConfig: {
    invertedIndexColumns: ['region'],
    rangeIndexColumns: ['cents'],
    starTreeIndexConfigs: [{
      dimensionsSplitOrder: ['region'],
      functionColumnPairs: ['COUNT__*', 'SUM__cents'],
    }],
  },
});

db.insert('orders', [
  { id: 'A', version: 1, region: 'EU', cents: 400 },
  { id: 'A', version: 3, region: 'EU', cents: 450 },
  { id: 'A', version: 2, region: 'EU', cents: 425 },
  { id: 'B', version: 1, region: 'EU', cents: 350 },
]);
db.flush('orders');

const { rows, stats } = db.query(
  'SELECT region, COUNT(*) AS orders, SUM(cents) AS revenue FROM orders GROUP BY region',
);
console.log(rows);               // [{ region: 'EU', orders: 2, revenue: 800 }]
console.log(stats.indexesUsed);  // ['star-tree:0']

console.log(db.query(
  'SELECT id FROM orders WHERE region = ? AND cents BETWEEN ? AND ?',
  { parameters: ['EU', 400, 499] },
).rows);                         // [{ id: 'A' }]
db.close();
```

Each successful write is immediately queryable. `flush` seals a segment and warms its star-trees. For restart recovery, use `openPinot('orders.db')` from `pinot-typescript/node` and create each table once. The file stores schemas, current rows, deletion versions, and Kafka checkpoints.

## Query a Kafka topic

The [live service](examples/live.mjs) consumes UTF-8 JSON records from an existing topic. Use the order ID as the Kafka message key. The [example schema](examples/orders.json) accepts events like this one.

```json
{"id":"A","version":3,"region":"EU","product":"tea","cents":450}
```

Run the following commands from this checkout after `npm run build`. The service uses a local database file and a read-only HTTP endpoint.

```sh
KAFKA_BROKERS=127.0.0.1:9092 KAFKA_TOPIC=orders node examples/live.mjs
```

In a second terminal, query the current revenue by region.

```sh
curl -s http://127.0.0.1:8099/query/sql \
  -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT region, SUM(cents) AS revenue FROM orders GROUP BY region ORDER BY revenue DESC"}'
```

See the [guide](GUIDE.md) for Kafka Platform and KafkaJS, checkpoint recovery, partial upserts, SQL profiles, and local verification.

## Command line

After `npm run build`, use `node dist/cli.js --help` for options or `node dist/cli.js --version` to check the version. The installed command is `pinot-typescript`.

Try `node dist/cli.js serve --port 0` to start an in-memory server on a free loopback port. Use the printed address for HTTP requests. Add `--db` when you want to query the same tables after a restart.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `pinot-typescript`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `pinot-typescript` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/pinot-typescript" --version
```
