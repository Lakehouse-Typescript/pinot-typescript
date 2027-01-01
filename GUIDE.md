# Operating Pinot TypeScript

[Project overview](README.md) · [Quick start](README.md#try-it-locally) · [CLI](README.md#command-line)

[Choose a storage mode](#choose-a-storage-mode) · [Define a table](#define-a-table) · [Stream Kafka records](#stream-kafka-records) · [Upserts](#upserts) · [Indexes and SQL](#indexes-and-sql) · [Local HTTP and CLI](#local-http-and-cli) · [Verify locally](#verify-locally) · [Apache Pinot references](#apache-pinot-references)

## Choose a storage mode

| Entry point | Use |
| --- | --- |
| `new Pinot()` from `pinot-typescript` | In-memory tables for an application or a test |
| `openPinot(path)` from `pinot-typescript/node` | Local database file with synchronous commits and recovery |
| `runKafkaPlatform` or `runKafkaJS` from `pinot-typescript/kafka` | Continuous ingestion using an existing client |
| `createPinotServer(db)` from `pinot-typescript/server` | Node HTTP access to that same database |

Use one owning process per database file. Node's built-in SQLite stores the durable catalog, latest merged rows, tombstones, and offsets under an exclusive lock. A write validates the whole batch, commits rows and offsets together, then publishes the changes synchronously. Reopening reads the stored data in pages and reconstructs the TypeScript column and index structures. All analytical queries run on these in-memory structures.

Size memory for the working set, indexes and grouping state. Operations run on the calling thread. Keep write batches small enough for the Kafka heartbeat interval. For application isolation, run the database in its own process and query it over loopback HTTP.

## Define a table

Use `db.createTable(config)` with the [orders config](examples/orders.json), or pass `fromPinot(schema, tableConfig)` for separate Apache Pinot field specs and table settings. The converter reads dimension, metric and date-time field specs, primary keys, time column, upsert configuration, field indexes and table indexes. Supply date-time values in the underlying column type. Kafka connections are configured through the client APIs below.

Table and column names are case-sensitive. Start with a letter or underscore and continue with letters, digits, underscores or dollar signs. Supply a type string or a field object such as `{ dataType: 'INT', nullable: false, defaultNullValue: 0 }`.

| Field | Input and result |
| --- | --- |
| `STRING`, `BOOLEAN` | Strings and booleans |
| `INT` | Signed 32-bit integers |
| `LONG` | Signed 64-bit integers supplied as bigint, safe integer, or decimal string. Results use bigint |
| `FLOAT`, `DOUBLE` | Finite numbers stored at single or double precision |
| `TIMESTAMP` | Epoch milliseconds or ISO timestamps with a zone. Results use epoch milliseconds |
| `singleValueField: false` | An array of values of the field type. Equality and `IN` match any element |

Missing fields and explicit nulls follow SQL null semantics by default. Use `nullable: false` to require a value after merging and applying defaults. The HTTP and CLI JSON encoders use decimal strings for bigint results.

Call `db.listTables()` for names, `db.describe(name)` for a copy of table metadata, and `db.dropTable(name)` to remove a table and its checkpoints. `db.close()` releases the file lock and in-memory tables.

## Stream Kafka records

Install the client you use with `npm install kafka-platform` or `npm install kafkajs`. The runners accept clients configured by the caller. A dedicated group per database and topic lets each database consume the complete stream.

```js
import { Kafka } from 'kafkajs';
import { openPinot } from 'pinot-typescript/node';
import { runKafkaJS } from 'pinot-typescript/kafka';

const db = openPinot('orders.db');
const client = new Kafka({ brokers: ['127.0.0.1:9092'] });
const control = new AbortController();
process.once('SIGINT', () => control.abort());
try {
  if (!db.listTables().includes('orders')) {
    db.createTable({
      tableName: 'orders',
      columns: { id: 'STRING', version: 'LONG', cents: 'INT', region: 'STRING',
                 product: 'STRING', deleted: 'BOOLEAN' },
      primaryKeyColumns: ['id'],
      upsertConfig: { mode: 'FULL', comparisonColumns: ['version'], deleteRecordColumn: 'deleted' },
    });
  }
  await runKafkaJS(db, client, {
    table: 'orders', topic: 'orders', groupId: 'orders-report',
    sourceId: 'warehouse/orders-v1', signal: control.signal,
    onBatch(result) { console.log(result.checkpoints); },
  });
} finally {
  db.close();
}
```

The [Kafka Platform example](examples/live.mjs) shows the equivalent setup with a running HTTP server. It accepts `KAFKA_BROKERS`, `KAFKA_TOPIC`, `KAFKA_GROUP_ID`, `PINOT_PATH` and `PORT`. Stop with Ctrl+C. The caller owns the Kafka Platform client and closes it with `disconnectAsync()`.

Both runners use committed records and explicit group commits. A new group begins at the earliest available offset by default. Set `fromBeginning: false` to start a new group at the latest position. Existing groups resume from their broker commits. Set a stable `sourceId` per cluster and topic generation. Its default is the topic name. Keep each key in one partition and source for its lifetime.

### Process an existing batch

```js
const batch = [{
  topic: 'orders', partition: 0, offset: '42',
  value: '{"id":"A","version":3,"region":"EU","product":"tea","cents":450}',
}];
const result = db.ingestKafka('orders', batch);
console.log(result.checkpoints[0].nextOffset); // 43n
console.log(db.ingestKafka('orders', batch).duplicates); // 1
```

Provide ascending offsets within each partition. Gaps are supported for compacted topics. A checkpoint records the next offset for a table, source, topic and partition. Replayed records below the checkpoint bypass decoding, including after a successful local commit followed by a broker commit failure. This protects partial increments as well as append-only tables. `db.checkpoints(table)` returns the current table watermarks. A batch result describes the delivered offsets for that batch.

For a custom format, supply a synchronous `decode(record)` that returns an input row or `null` to skip a record and advance the checkpoint. A decoding or schema error rejects the batch with the record location. Restart the consumer after resolving the input error. Pair each durable database with its group and source identity. When rebuilding from an empty file, use a fresh group with the retained history.

The default decoder treats a null Kafka value as a request for an explicit policy. Use `tombstones: 'skip'` or `tombstones: 'delete'`. The latter reads a single primary key from the message key and uses the Kafka timestamp as the comparison value. Use a custom decoder for composite keys or a separate application version clock.

### Decode with a schema registry

Use `decodeAsync` with either Kafka runner or `db.ingestKafkaAsync` for an
existing batch. The following example uses a shared
`SchemaRegistrySerde` instance named `serde` from
`schema-registry-kafka/serde`. The registry resolves both writer versions
into the same table columns.

```js
const reader = { subject: 'orders-value', version: 2 };
const result = await db.ingestKafkaAsync('orders', batch, {
  decodeConcurrency: 4,
  async decodeAsync(record) {
    if (record.value === null) return null;
    const message = await serde.decode(record.value, { reader });
    return message.value;
  },
});
```

The decoder handles tombstones and returns a row or `null` to skip.
One decoder runs at a time by default. Set `decodeConcurrency` to a
positive integer to overlap independent requests. Results apply in delivery
order. Replays skip decoding, and every partition advances together after
successful decoding, validation and storage. An error drains outstanding
calls and keeps the previous batch visible. A supplied `signal` can cancel
publication. For an existing batch, `beforeWrite` can check ownership after
decoding and throw to discard the batch.

While decoding, queries read the last committed state and other tables
remain writable. Await the batch before writing to that table again or
closing the database. For local Avro schemas, use a synchronous
`decode(record)` with `compileAvroDatum(schema, { plainRecords: true })`
from `avro-type` to return plain rows directly from the binary payload.

## Upserts

Append rows by default. For upserts, define `primaryKeyColumns` and choose `FULL` or `PARTIAL` in `upsertConfig.mode`. Set `comparisonColumns` or supply `timeColumnName` as the default version. Multiple comparison columns support independent producers. Supply exactly one version per event. The engine compares that column with its own prior value and retains the other clocks.

A higher version wins. A tie on a live key uses arrival order. A record with `deleteRecordColumn` set to true hides the key and retains its version through compaction and restart. Revival takes a higher version for the same clock and starts a fresh row. Batch counts include inserts, updates, deletes and stale events.

```js
db.createTable({
  tableName: 'visits',
  columns: {
    userId: 'STRING', version: 'LONG', visits: 'INT', country: 'STRING',
    tags: { dataType: 'STRING', singleValueField: false },
  },
  primaryKeyColumns: ['userId'],
  upsertConfig: {
    mode: 'PARTIAL',
    comparisonColumns: ['version'],
    partialUpsertStrategies: { visits: 'INCREMENT', tags: 'UNION' },
  },
});
db.insert('visits', [
  { userId: 'A', version: 1, visits: 2, country: 'DE', tags: ['web'] },
  { userId: 'A', version: 2, visits: 1, tags: ['web', 'mobile'] },
]);
```

The row now holds three visits, country DE, and the two distinct tags.

| Strategy | Merge rule |
| --- | --- |
| `OVERWRITE` | Keep the latest provided non-null value. This is the default |
| `FORCE_OVERWRITE` | Use the incoming value, including null for an omitted field |
| `IGNORE` | Keep the first non-null value |
| `INCREMENT` | Add numeric inputs with field bounds checked |
| `MIN`, `MAX` | Keep the smaller or larger value |
| `APPEND`, `UNION` | Concatenate arrays or retain unique elements in arrival order |

Use `db.compact(name)` between batches to reclaim superseded documents. It returns the number removed and preserves query visibility, latest deletion versions and offsets. The durable store keeps the latest state per key during each write.

## Indexes and SQL

Each segment holds up to `segmentRows` physical documents, default 50,000. Live-document bitmaps keep superseded versions out of query results. Configure indexes in `tableIndexConfig` or use `fieldConfigList` with `indexes.inverted` and `indexes.range`.

| Index | How it works |
| --- | --- |
| `invertedIndexColumns` | Sparse posting lists promote to bitmaps. Equality, membership and null tests narrow the candidate set |
| `rangeIndexColumns` | Sorted runs of document IDs merge during ingestion. Binary searches locate inclusive and exclusive endpoints |
| `starTreeIndexConfigs` | Dimension tuples store aggregate states. Value branches split in `dimensionsSplitOrder`. Star branches roll up dimensions the query can skip |

Star-trees accept `functionColumnPairs` such as `SUM__price` or `aggregationConfigs` with `aggregationFunction` and `columnName`. Configure `COUNT`, `SUM`, `MIN`, `MAX` and `AVG`. `maxLeafRecords` defaults to 10,000. `skipStarNodeCreationForDimensions` lets you control rollup size. The builder bounds extra star paths and keeps the complete value branches. The planner requires every grouping and filter column and every aggregate to be covered by one tree. Other queries use secondary indexes or a forward scan.

The first eligible query builds a tree on demand. `db.flush(name)` warms all trees and starts a new segment on the next write. Subsequent writes update dimension tuples. Invalidations refresh the affected tuples before the next read, including extrema and weighted averages.

The SQL surface covers single-table `SELECT`, `DISTINCT`, aliases, `WHERE`, comparisons, `IN`, `BETWEEN`, `LIKE`, null tests, `AND`, `OR`, `NOT`, `GROUP BY`, `HAVING`, `ORDER BY`, null placement, `LIMIT` and `OFFSET`. In addition to the star-tree aggregates, `COUNT(DISTINCT column)` and `DISTINCTCOUNT(column)` compute exact cardinality. Supply positional parameters with `db.query(sql, { parameters: [...] })`. Specify a complete sort order for stable pagination.

The embedded profile returns all matching rows by default and applies offsets to grouped and plain results. The HTTP endpoint uses the Pinot single-stage profile, with a default limit of ten and grouped results starting at the first group. Set `profile` to `'embedded'` or `'pinot'` in either API to select the behavior. These profiles share SQL null handling and exact LONG values.

Inspect `result.stats.indexesUsed`, `numDocsScanned`, `numStarTreeRecordsScanned`, `numStarTreeBuildDocs`, and `numSegmentsPruned`. The embedded count tracks raw documents. HTTP reports raw plus aggregate records in `numDocsScanned` and raw documents separately in `numRawDocsScanned`. Set `useIndexes: false` to compare with a full scan, or `useStarTree: false` to keep secondary indexes active.

## Local HTTP and CLI

After `npm run build`, launch the server on loopback. Use `--write` for local table management and JSON ingestion. The default mode serves reads.

```sh
node dist/cli.js serve --db local.db --config examples/orders.json --write
```

```sh
curl -s http://127.0.0.1:8099/tables/orders/rows \
  -H 'Content-Type: application/json' \
  -d '[{"id":"A","version":1,"region":"EU","product":"tea","cents":450}]'

curl -s http://127.0.0.1:8099/query/sql \
  -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT id, cents FROM orders WHERE region = ?","parameters":["EU"]}'
```

After stopping the server, run `node dist/cli.js query --db local.db "SELECT * FROM orders"` to read the same file.

| Route | Result or JSON input |
| --- | --- |
| `GET /health`, `GET /tables` | Health and catalog |
| `GET /tables/:name` | Config, segment statistics, visible row count and checkpoints |
| `POST /query/sql` | Supply `sql` and optional `parameters`, `profile`, `useIndexes`, `useStarTree`. Read `resultTable.dataSchema`, `resultTable.rows`, `exceptions` and query statistics |
| `POST /tables` | Send a table config or an object containing `schema` and `tableConfig` |
| `POST /tables/:name/rows` | Send an array of input rows |
| `POST /tables/:name/flush`, `POST /tables/:name/compact` | Send `{}` to warm indexes or reclaim superseded rows |

Use these endpoints on a trusted local interface. The service relies on the host for access control. Request bodies default to 8 MiB. Pass `{ allowWrites: true, maxBodyBytes: ... }` to `createPinotServer` to customize the service.

## Verify locally

```sh
npm ci
npm run check
npm run test:package
npm run bench
```

The main check formats, lints, builds, verifies TypeScript client contracts, runs generated comparisons against SQLite and full scans, exercises restart recovery and HTTP, and runs the orders example. The package check installs the tarball offline in a temporary project. The benchmark compares indexed and scan results on 100,000 rows and prints median query times. Set `ROWS` for another input size.

Run the integration suites separately. With Apache Kafka 3.9 and a matching Java runtime, `KAFKA_HOME=/path/to/kafka ./scripts/local-kafka.sh` creates a temporary loopback broker. To use an existing test cluster, run `KAFKA_BROKERS=127.0.0.1:9092 npm run test:kafka`. The suite creates and removes unique topics.

For the Java comparison, use JDK 25 and the [Apache Pinot 1.6.1 shaded distribution](https://repo.maven.apache.org/maven2/org/apache/pinot/pinot-distribution/1.6.1/). Run `PINOT_JAR=/path/to/pinot-distribution-1.6.1-shaded.jar npm run test:pinot`. The reference builds an immutable segment, runs server plans and reduces results with the broker. It compares the projected names, types and rows against this engine.

## Apache Pinot references

The implementation follows the [star-tree design](https://docs.pinot.apache.org/release-1.3.0/basics/indexing/star-tree-index), [range indexing](https://docs.pinot.apache.org/build-with-pinot/indexing/range-index), [streaming upsert semantics](https://docs.pinot.apache.org/build-with-pinot/ingestion/upsert-dedup/upsert) and [SQL reference](https://docs.pinot.apache.org/build-with-pinot/querying-and-sql/sql-syntax/sql-reference). It uses a local file format and in-process query execution. Apache Pinot and Apache Kafka are projects of the Apache Software Foundation.
