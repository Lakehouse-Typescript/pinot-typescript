import assert from 'node:assert/strict';
import test from 'node:test';
import { Pinot, fromPinot, PinotError } from 'pinot-typescript';

function orders(mode = 'PARTIAL') {
  const db = new Pinot();
  db.createTable({
    tableName: 'orders',
    segmentRows: 2,
    columns: {
      tenant: 'STRING',
      id: 'STRING',
      version: 'LONG',
      area: 'STRING',
      amount: 'INT',
      removed: 'BOOLEAN',
    },
    primaryKeyColumns: ['tenant', 'id'],
    timeColumnName: 'version',
    upsertConfig: {
      mode,
      deleteRecordColumn: 'removed',
      ...(mode === 'PARTIAL' ? { partialUpsertStrategies: { amount: 'INCREMENT' } } : {}),
    },
    tableIndexConfig: {
      invertedIndexColumns: ['area'],
      rangeIndexColumns: ['amount'],
      starTreeIndexConfigs: [
        {
          dimensionsSplitOrder: ['tenant', 'area'],
          functionColumnPairs: ['COUNT__*', 'SUM__amount'],
          maxLeafRecords: 1,
        },
      ],
    },
  });
  return db;
}

test('composite keys, equal versions, deletes, stale records and revival keep one visible row', () => {
  const db = orders('FULL');
  const a = { tenant: 'a|b', id: 'c' },
    b = { tenant: 'a', id: 'b|c' };
  const write = (...rows) => db.insert('orders', rows);
  assert.deepEqual(
    write({ ...a, version: 1, amount: 5, area: 'east' }, { ...b, version: 1, amount: 100, area: 'west' }),
    { inserted: 2, updated: 0, deleted: 0, stale: 0 },
  );
  db.flush('orders');
  const summary = 'SELECT area,count(*) n,sum(amount) total FROM orders GROUP BY area ORDER BY area';
  assert.equal(db.query(summary).rows.length, 2);
  assert.deepEqual(
    write(
      { ...a, version: 3, amount: 10, area: 'north' },
      { ...a, version: 2, amount: 50 },
      { ...a, version: 3, amount: 15, area: 'west' },
    ),
    { inserted: 0, updated: 2, deleted: 0, stale: 1 },
  );
  assert.deepEqual(db.query("SELECT * FROM orders WHERE area IN ('east','north') OR amount=5").rows, []);
  assert.deepEqual(db.query(summary).rows, [{ area: 'west', n: 2, total: 115 }]);
  assert.equal(write({ ...a, version: 4, removed: true }).deleted, 1);
  assert.deepEqual(db.query(summary).rows, [{ area: 'west', n: 1, total: 100 }]);
  assert.equal(db.compact('orders'), 3);
  assert.equal(write({ ...a, version: 4, amount: 80 }, { ...a, version: 2, amount: 90 }).stale, 2);
  assert.equal(write({ ...a, version: 5, amount: 25 }).inserted, 1);
  assert.deepEqual(db.query('SELECT area,amount FROM orders WHERE amount < 100').rows, [
    { area: null, amount: 25 },
  ]);
  assert.deepEqual(db.query(summary).rows, db.query(summary, { useIndexes: false }).rows);
  assert.equal(db.describe('orders').rowCount, 2);
});

test('partial changes are staged in order, validated as a batch and keep deletion fences', () => {
  const db = orders();
  const key = { tenant: 'org', id: 'order' };
  const change = (version, amount, area) => ({ ...key, version, amount, area });
  db.insert('orders', [change(1, 1, 'US'), change(2, 2, null), change(4, 4), change(3, 3, 'EU')]);
  const read = () => db.query('SELECT area,version,amount FROM orders').rows;
  assert.deepEqual(read(), [{ area: 'US', version: 4n, amount: 7 }]);
  assert.throws(() => db.insert('orders', [change(5, 10), change(6, 2147483647)]), /INT/);
  assert.throws(() => db.insert('orders', [change(6, 5), { ...key, version: 7, id: null }]), /Primary/);
  assert.throws(() => db.insert('orders', [change(7, 10), { ...key }]), /comparison/);
  assert.deepEqual(read(), [{ area: 'US', version: 4n, amount: 7 }]);
  db.insert('orders', [{ ...key, version: 8, removed: true }, change(9, 20)]);
  assert.deepEqual(read(), [{ area: null, version: 9n, amount: 20 }]);
});

test('independent version columns and all merge strategies, including array membership', () => {
  const db = new Pinot();
  const strategies = {
    lo: 'MIN',
    hi: 'MAX',
    title: 'IGNORE',
    tags: 'UNION',
    history: 'APPEND',
    detail: 'FORCE_OVERWRITE',
    total: 'INCREMENT',
  };
  const config = {
    tableName: 'events',
    columns: {
      id: 'INT',
      a: 'INT',
      b: 'LONG',
      title: 'STRING',
      lo: 'INT',
      hi: 'INT',
      detail: 'STRING',
      tags: { dataType: 'STRING', singleValueField: false },
      history: { dataType: 'LONG', singleValueField: false },
      total: 'LONG',
    },
    primaryKeyColumns: ['id'],
    upsertConfig: { mode: 'PARTIAL', comparisonColumns: ['a', 'b'], partialUpsertStrategies: strategies },
    fieldConfigList: [{ name: 'tags', indexes: { inverted: {} } }],
  };
  db.createTable(config);
  strategies.total = 'IGNORE';
  const tags = ['blue'];
  const result = db.insert('events', [
    {
      id: 1,
      a: 8,
      lo: 1,
      hi: 2,
      title: 'first',
      detail: 'obsolete',
      tags,
      history: [1],
      total: '9007199254740993',
    },
    { id: 1, b: 1, lo: -1, hi: 1, title: 'second', tags: ['blue', 'green'], history: ['2', '2'], total: 5 },
    { id: 1, a: 7, lo: -9, hi: 100, total: 3 },
    { id: 1, b: 2, hi: 7, title: null, tags: null, history: [3], total: 1 },
  ]);
  tags.push('red');
  assert.equal(result.stale, 1);
  assert.throws(() => db.insert('events', [{ id: 1, a: 9, b: 3 }]), /exactly one/);
  const query = "SELECT * FROM events WHERE tags IN ('green','orange')";
  const { rows, stats } = db.query(query);
  assert.deepEqual(stats.indexesUsed, ['inverted:tags']);
  assert.deepEqual(rows, [
    {
      id: 1,
      a: 8,
      b: 2n,
      title: 'first',
      lo: -1,
      hi: 7,
      detail: null,
      tags: ['blue', 'green'],
      history: [1n, 2n, 2n, 3n],
      total: 9007199254740999n,
    },
  ]);
  rows[0].tags.length = 0;
  assert.deepEqual(db.query(query).rows[0].tags, ['blue', 'green']);
  assert.deepEqual(db.query("SELECT * FROM events WHERE tags='red'").rows, []);
  assert.throws(() => db.insert('events', [{ id: 1, b: 3, total: '9223372036854775807' }]), /LONG/);
});

test('generated update stream agrees with a simple primary key model through repeated compaction', () => {
  const db = orders();
  const model = new Map();
  let state = 42;
  const random = (n) => {
    state = (Math.imul(1103515245, state) + 12345) >>> 0;
    return (state >>> 10) % n;
  };
  for (let batch = 0; batch < 80; batch++) {
    const rows = [];
    for (let i = 0; i < 40; i++) {
      const id = String(random(80));
      const previous = model.get(id);
      const version = batch * 10 + random(30);
      const row = {
        id,
        tenant: 'test',
        version,
        amount: random(20),
        area: ['EU', 'APAC', null][random(3)],
        removed: random(7) === 0,
      };
      rows.push(row);
      if (previous && (previous.version > version || (previous.version === version && previous.removed)))
        continue;
      const old = previous?.removed ? undefined : previous;
      model.set(id, { ...row, amount: row.amount + (old?.amount ?? 0), area: row.area ?? old?.area ?? null });
    }
    db.insert('orders', rows);
    if (batch % 4 === 0) db.compact('orders');
    if (batch % 5 === 0) db.flush('orders');
    const live = Array.from(model.values()).filter((v) => !v.removed);
    const totals = new Map();
    for (const row of live) totals.set(row.area, (totals.get(row.area) ?? 0) + row.amount);
    const agg = db.query('SELECT area, sum(amount) total FROM orders GROUP BY area');
    assert.deepEqual(new Map(agg.rows.map((row) => [row.area, row.total])), totals);
    const expected = live
      .filter((row) => row.area === 'EU' && row.amount >= 10)
      .map((row) => row.id)
      .sort();
    assert.deepEqual(
      db.query("SELECT id FROM orders WHERE area='EU' AND amount>=10 ORDER BY id").rows.map((row) => row.id),
      expected,
    );
  }
});

test('Pinot schema and table config import uses time fallback, dimensions, metrics and field indexes', () => {
  const db = new Pinot();
  const config = fromPinot(
    {
      schemaName: 'track',
      primaryKeyColumns: ['id'],
      dimensionFieldSpecs: [{ name: 'id', dataType: 'STRING' }],
      metricFieldSpecs: [{ name: 'score', dataType: 'DOUBLE' }],
      dateTimeFieldSpecs: [{ name: 'ts', dataType: 'TIMESTAMP' }],
    },
    {
      tableName: 'track',
      tableType: 'REALTIME',
      segmentsConfig: { timeColumnName: 'ts' },
      upsertConfig: { mode: 'FULL' },
      fieldConfigList: [
        { name: 'id', indexes: { inverted: {} } },
        { name: 'score', indexes: { range: {} } },
      ],
    },
  );
  db.createTable(config);
  db.insert('track', [
    { id: 'a', score: 30.5, ts: '2026-01-01T00:00:00Z' },
    { id: 'a', score: 1, ts: 1000 },
  ]);
  const r = db.query("SELECT score FROM track WHERE id='a' AND score>20");
  assert.deepEqual(r.rows, [{ score: 30.5 }]);
  assert.deepEqual(r.stats.indexesUsed, ['inverted:id', 'range:score']);
});

test('configuration failures leave the catalog unchanged', () => {
  const db = new Pinot();
  const upsert = { mode: 'PARTIAL', comparisonColumns: ['v'] };
  for (const extra of [
    { columns: {} },
    { columns: { a: 'BAD' } },
    { segmentRows: 0 },
    { primaryKeyColumns: ['unknown'] },
    { upsertConfig: upsert, primaryKeyColumns: [] },
    { upsertConfig: { ...upsert, comparisonColumns: ['id'] } },
    { upsertConfig: { ...upsert, partialUpsertStrategies: { id: 'IGNORE' } } },
    { upsertConfig: { ...upsert, partialUpsertStrategies: { s: 'INCREMENT' } } },
    { upsertConfig: { ...upsert, deleteRecordColumn: 'v' } },
    { tableIndexConfig: { rangeIndexColumns: ['arr'] } },
    { tableIndexConfig: { invertedIndexColumns: ['missing'] } },
    {
      tableIndexConfig: {
        starTreeIndexConfigs: [{ dimensionsSplitOrder: ['v'], functionColumnPairs: ['SUM__s'] }],
      },
    },
    {
      tableIndexConfig: {
        starTreeIndexConfigs: [{ dimensionsSplitOrder: ['v', 'v'], functionColumnPairs: ['COUNT__*'] }],
      },
    },
    {
      tableIndexConfig: { starTreeIndexConfigs: [{ dimensionsSplitOrder: ['v'], functionColumnPairs: [] }] },
    },
  ]) {
    assert.throws(
      () =>
        db.createTable({
          tableName: 'bad',
          columns: { id: 'INT', v: 'INT', s: 'STRING', arr: { dataType: 'STRING', singleValueField: false } },
          primaryKeyColumns: ['id'],
          ...extra,
        }),
      PinotError,
    );
    assert.deepEqual(db.listTables(), []);
  }
});
