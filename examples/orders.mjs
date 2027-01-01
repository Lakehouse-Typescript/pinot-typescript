// Run `npm run demo` from the repository root.

import { Pinot } from 'pinot-typescript';

import orders from './orders.json' with { type: 'json' };

const db = new Pinot();
db.createTable(orders);

const rows = [
  { id: 'a', region: 'EU', product: 'tea', cents: 400, version: 1 },
  { id: 'b', region: 'US', product: 'coffee', cents: 500, version: 1 },
  { id: 'a', region: 'EU', product: 'tea', cents: 450, version: 3 },
  { id: 'a', region: 'EU', product: 'tea', cents: 425, version: 2 },
  { id: 'c', region: 'EU', product: 'coffee', cents: 350, version: 1 },
];
const batch = rows.map((row, offset) => ({
  topic: 'orders',
  partition: 0,
  offset,
  value: JSON.stringify(row),
}));
const write = db.ingestKafka('orders', batch);
db.flush('orders');
console.log('Late events ignored', write.stale);
for (const sql of [
  'SELECT region, count(*) AS orders, sum(cents) AS revenue FROM orders GROUP BY region ORDER BY revenue DESC',
  "SELECT id, cents FROM orders WHERE region = 'EU' AND cents BETWEEN 400 AND 499",
]) {
  const { rows, stats } = db.query(sql);
  console.log(stats.indexesUsed, rows);
}
db.close();
