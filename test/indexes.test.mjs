import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { Pinot } from 'pinot-typescript';

const dimensions = ['region', 'device', 'day'];
const measures = ['COUNT__*', 'COUNT__price', 'SUM__price', 'MAX__price', 'MIN__price', 'AVG__price'];
function create(overrides = {}) {
  const db = new Pinot();
  db.createTable({
    tableName: 'sales',
    segmentRows: 197,
    columns: { id: 'INT', region: 'STRING', device: 'STRING', day: 'INT', price: 'INT', tag: 'STRING' },
    tableIndexConfig: {
      invertedIndexColumns: ['region', 'device', 'day'],
      rangeIndexColumns: ['day', 'price'],
      starTreeIndexConfigs: [
        { dimensionsSplitOrder: dimensions, functionColumnPairs: measures, maxLeafRecords: 2 },
      ],
    },
    ...overrides,
  });
  return db;
}

function data(size) {
  let seed = 123;
  const rand = (n) => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return (seed >>> 8) % n;
  };
  return Array.from({ length: size }, (_, id) => ({
    id,
    region: ['UK', 'DE', null, 'FR', '*'][rand(5)],
    device: ['web', 'mobile', 'tablet', null][rand(4)],
    day: rand(5),
    price: rand(10) === 0 ? null : rand(201) - 90,
    tag: ['discount', 'full', null][rand(3)],
  }));
}

test('mixed boolean filters use exact candidates or fall back to the complete set', () => {
  const db = create();
  db.insert('sales', data(2000));
  const select = (filter) => `SELECT id FROM sales WHERE ${filter} ORDER BY id`;
  const q = select("region IN ('DE','UK') AND price BETWEEN 88 AND 100");
  const r = db.query(q);
  assert.deepEqual(r.stats.indexesUsed, ['inverted:region', 'range:price']);
  assert.ok(r.rows.length > 10);
  assert.equal(r.stats.numDocsScanned, r.rows.length);
  const missed = db.query(select("region='nowhere'"));
  assert.equal(missed.stats.numDocsScanned, 0);
  assert.equal(missed.stats.numSegmentsPruned, 11);
  const or = db.query(select("region='DE' OR tag='full'"));
  assert.deepEqual(or.stats.indexesUsed, []);
  assert.equal(or.stats.numDocsScanned, 2000);
  for (const filter of [
    "region='FR' OR day>2",
    'region IS NULL OR (price >= 5.25 AND day < 2)',
    "region != 'DE' AND tag='full'",
    "region IS NOT NULL AND NOT (day=3 OR tag LIKE 'dis%')",
    'price BETWEEN -1 AND -2',
    'price BETWEEN -10 AND 0',
    'price=22',
    'region <> NULL',
    "day=1 OR (tag='full' AND price < -20)",
    'price>NULL',
    'price IS NULL',
    'day IN (3,3,NULL)',
    "region NOT IN ('UK', NULL)",
    "tag='full' OR (region='DE' AND day < 3)",
    "(device='mobile' OR price > 100) AND (region IS NULL OR region = '*')",
  ]) {
    assert.deepEqual(
      db.query(select(filter)).rows,
      db.query(select(filter), { useIndexes: false }).rows,
      filter,
    );
  }
});

test('SQL for indexes and star-tree matches independent SQLite results on generated records', () => {
  const db = create();
  const rows = data(1000);
  db.insert('sales', rows);
  db.flush('sales');
  const oracle = new DatabaseSync(':memory:');
  try {
    oracle.exec(
      'CREATE TABLE sales(id INTEGER, region TEXT, device TEXT, day INTEGER, price INTEGER, tag TEXT)',
    );
    const insert = oracle.prepare('INSERT INTO sales VALUES(?,?,?,?,?,?)');
    for (const row of rows) insert.run(...Object.values(row));
    const filters = [
      "region = 'UK'",
      'region IS NULL',
      "region IN ('UK','FR',NULL)",
      'day >= 3',
      'day < 3',
      "device = 'web'",
      "NOT (region = 'FR')",
      'device IS NOT NULL',
      "region <> '*'",
      'price BETWEEN -13 AND 29',
      'tag IS NULL',
      'price < 0',
      'price >= 84.5',
      'price = -90',
    ];
    for (let i = 0; i < filters.length; i++)
      for (let j = 0; j < filters.length; j++) {
        const condition = `(${filters[i]}${i % 2 ? ' AND ' : ' OR '}${filters[j]})`;
        const query =
          'SELECT day, COUNT(*) AS n, COUNT(price) AS np, SUM(price) AS total, ' +
          'MIN(price) AS low, MAX(price) AS high, AVG(price) AS mean FROM sales WHERE ' +
          condition +
          ' GROUP BY day HAVING count(*) > 1 ORDER BY day';
        const expected = oracle
          .prepare(query)
          .all()
          .map((row) => ({ ...row }));
        assert.deepEqual(db.query(query).rows, expected, query);
        assert.deepEqual(db.query(query, { useIndexes: false }).rows, expected, query);
      }
  } finally {
    oracle.close();
  }
});

test('star branches skip leading dimensions and merge weighted numeric states across segments', () => {
  const db = create({ segmentRows: 5000 });
  db.insert('sales', data(5000));
  db.flush('sales');
  const tree = db.describe('sales').segments[0].starTrees[0];
  assert.equal(tree.records, 100);
  assert.ok(tree.starNodes > 0);
  const query =
    'SELECT day, count(*) AS n, avg(price) AS mean, sum(price) AS total FROM sales GROUP BY day ORDER BY day';
  const result = db.query(query);
  assert.deepEqual(result.rows, db.query(query, { useStarTree: false }).rows);
  assert.equal(result.stats.numDocsScanned, 0);
  assert.equal(result.stats.numStarTreeRecordsScanned, 5);
  assert.equal(result.stats.numStarTreeBuildDocs, 0);
  assert.equal(db.query('SELECT count(*) FROM sales').stats.numStarTreeRecordsScanned, 1);
  assert.equal(db.query("SELECT sum(price) FROM sales WHERE region='UK'").stats.numStarTreeRecordsScanned, 1);
  for (const sql of [
    'SELECT region, device, count(*) n FROM sales WHERE day IN (2,4) GROUP BY 1,2 ORDER BY 1,2',
    "SELECT device, day, sum(price) total FROM sales WHERE (region='UK' OR day=4) AND device IS NOT NULL GROUP BY device,day ORDER BY 1,2",
    'SELECT region, count(*) FROM sales WHERE device IS NULL GROUP BY region ORDER BY region',
    'SELECT max(price) FROM sales WHERE day > 100',
    'SELECT count(*), avg(price), min(price), sum(price) FROM sales WHERE day = 3',
    "SELECT day AS d, count(*) AS n FROM sales WHERE region='*' GROUP BY d HAVING n > 2 ORDER BY n, d",
  ]) {
    const indexed = db.query(sql);
    assert.deepEqual(indexed.stats.indexesUsed, ['star-tree:0']);
    assert.deepEqual(indexed.rows, db.query(sql, { useIndexes: false }).rows, sql);
  }
  assert.deepEqual(db.query('SELECT count(distinct device) n FROM sales').stats.indexesUsed, []);
  assert.deepEqual(db.query('SELECT count(*) FROM sales WHERE price>3').stats.indexesUsed, ['range:price']);
});

test('multiple trees, skip lists, null measures, leaf thresholds and cache invalidation', () => {
  const db = create({
    tableIndexConfig: {
      starTreeIndexConfigs: [
        {
          dimensionsSplitOrder: dimensions,
          skipStarNodeCreationForDimensions: dimensions,
          maxLeafRecords: 1,
          functionColumnPairs: ['COUNT__*'],
        },
        {
          dimensionsSplitOrder: ['day'],
          aggregationConfigs: [{ aggregationFunction: 'SUM', columnName: 'price' }],
          maxLeafRecords: 10,
        },
      ],
    },
  });
  const input = data(130).map((row) => ({ ...row, price: null }));
  db.insert('sales', input);
  db.flush('sales');
  assert.equal(db.describe('sales').segments[0].starTrees[0].starNodes, 0);
  const q = 'SELECT day,sum(price) total FROM sales GROUP BY day ORDER BY day';
  assert.deepEqual(db.query(q).stats.indexesUsed, ['star-tree:1']);
  assert.deepEqual(db.query(q).rows, db.query(q, { useIndexes: false }).rows);
  assert.ok(db.query(q).rows.every((row) => row.total === null));
  db.insert('sales', [{ day: 2, price: 55 }]);
  assert.equal(db.query(q).stats.numStarTreeBuildDocs, 1);
  assert.equal(db.query(q).stats.numStarTreeBuildDocs, 0);
  assert.equal(db.query(q).rows[2].total, 55);
  db.insert('sales', [{ day: 2, price: 5 }]);
  assert.equal(db.query(q).rows[2].total, 60);
});

test('range runs and promoted bitmap postings are correct at word and segment boundaries', () => {
  const db = create({ segmentRows: 129 });
  const rows = Array.from({ length: 384 }, (_, id) => ({
    id,
    region: id % 32 === 31 ? 'edge' : 'mid',
    price: id % 13 === 0 ? null : id - 150,
  }));
  for (let i = 0; i < rows.length; i += 17) {
    db.insert('sales', rows.slice(i, i + 17));
    for (const op of ['>', '>=', '<', '<=', '=']) {
      const q = `SELECT id FROM sales WHERE region != 'edge' AND price ${op} ? ORDER BY id`;
      const parameters = [i - 160];
      assert.deepEqual(db.query(q, { parameters }).rows, db.query(q, { parameters, useIndexes: false }).rows);
    }
    const edge = db.query("SELECT id FROM sales WHERE region='edge' ORDER BY id").rows;
    assert.deepEqual(
      edge,
      rows
        .slice(0, i + 17)
        .filter((r) => r.id % 32 === 31)
        .map(({ id }) => ({ id })),
    );
  }
});

test('cached star-trees refresh touched dimension tuples and reuse unrelated aggregates', () => {
  const db = new Pinot();
  db.createTable({
    tableName: 'readings',
    columns: { id: 'INT', seq: 'LONG', sensor: 'INT', value: 'INT' },
    primaryKeyColumns: ['id'],
    timeColumnName: 'seq',
    upsertConfig: { mode: 'FULL' },
    tableIndexConfig: {
      starTreeIndexConfigs: [
        {
          dimensionsSplitOrder: ['sensor'],
          maxLeafRecords: 1,
          functionColumnPairs: ['COUNT__*', 'MIN__value', 'MAX__value', 'SUM__value'],
        },
      ],
    },
  });
  db.insert(
    'readings',
    Array.from({ length: 10000 }, (_, id) => ({ id, seq: 1, sensor: id % 100, value: id })),
  );
  db.flush('readings');
  const q =
    'SELECT sensor, count(*) n, min(value) lo, max(value) hi, sum(value) total FROM readings GROUP BY sensor ORDER BY sensor';
  db.insert('readings', [
    { id: 0, seq: 2, sensor: 3, value: 14000 },
    { id: 9900, seq: 2, sensor: 4, value: 17 },
  ]);
  const r = db.query(q);
  assert.equal(r.stats.numStarTreeBuildDocs, 100);
  assert.equal(r.rows[0].lo, 100);
  assert.equal(r.rows[0].hi, 9800);
  assert.equal(r.rows[3].hi, 14000);
  assert.deepEqual(r.rows, db.query(q, { useIndexes: false }).rows);
  db.insert('readings', [{ id: 10001, seq: 3, sensor: 4, value: 41 }]);
  assert.equal(db.query(q).stats.numStarTreeBuildDocs, 0);
  assert.deepEqual(db.query(q).rows, db.query(q, { useIndexes: false }).rows);
});
