import assert from 'node:assert/strict';
import { Pinot } from 'pinot-typescript';

const n = Number(process.env.ROWS ?? 100000);
const db = new Pinot();
db.createTable({
  tableName: 'events',
  columns: { id: 'INT', region: 'STRING', product: 'STRING', hour: 'INT', amount: 'INT' },
  tableIndexConfig: {
    invertedIndexColumns: ['region'],
    rangeIndexColumns: ['amount'],
    starTreeIndexConfigs: [
      {
        dimensionsSplitOrder: ['region', 'product', 'hour'],
        functionColumnPairs: ['COUNT__*', 'SUM__amount'],
        maxLeafRecords: 12,
      },
    ],
  },
});
let seed = 42;
function random(bound) {
  seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
  return (seed >>> 8) % bound;
}
const data = Array.from({ length: n }, (_, id) => ({
  id,
  region: `r${random(16)}`,
  product: `p${random(10)}`,
  hour: random(24),
  amount: random(100000),
}));
const start = performance.now();
for (let i = 0; i < n; i += 1000) db.insert('events', data.slice(i, i + 1000));
const endWrite = performance.now();
db.flush('events');
console.log({
  rows: n,
  ingestMs: Math.round(endWrite - start),
  starTreeBuildMs: Math.round(performance.now() - endWrite),
});
for (const sql of [
  "SELECT id FROM events WHERE region='r4' AND amount BETWEEN 5000 AND 5500 ORDER BY id",
  'SELECT count(*) n FROM events WHERE amount BETWEEN 8000 AND 8100',
  "SELECT hour, sum(amount) total, count(*) n FROM events WHERE product='p2' GROUP BY hour ORDER BY hour",
]) {
  const { rows, stats } = db.query(sql);
  const scan = db.query(sql, { useIndexes: false });
  assert.deepEqual(rows, scan.rows);
  function median(useIndexes) {
    const times = Array.from({ length: 11 }, () => db.query(sql, { useIndexes }).stats.timeUsedMs);
    return Number(times.sort((a, b) => a - b)[5].toFixed(3));
  }
  console.log(sql, {
    indexes: stats.indexesUsed,
    docsRead: stats.numDocsScanned,
    aggregateRecords: stats.numStarTreeRecordsScanned,
    indexedMs: median(true),
    scanMs: median(false),
  });
}
db.close();
