import assert from 'node:assert/strict';
import test from 'node:test';
import { Pinot, PinotError } from 'pinot-typescript';

function create() {
  const db = new Pinot();
  db.createTable({
    tableName: 'visits',
    columns: {
      id: 'LONG',
      name: 'STRING',
      valid: 'BOOLEAN',
      score: 'DOUBLE',
      ts: 'TIMESTAMP',
      level: { dataType: 'INT', nullable: false, defaultNullValue: 5 },
    },
    tableIndexConfig: { invertedIndexColumns: ['name', 'valid'], rangeIndexColumns: ['id', 'ts', 'name'] },
  });
  db.insert('visits', [
    { id: '-9223372036854775808', name: "O'Brien", valid: true, score: 2.5, ts: '2026-01-01T12:00:00Z' },
    { id: '9007199254740993', name: 'Jack', valid: false, score: -3.5, ts: '2026-01-01T13:00:00Z' },
    { id: '9007199254740994', name: 'Jack', score: 3.5, ts: 0 },
    { id: 0, valid: true },
  ]);
  return db;
}

test('typed placeholders, quoted text, comments, exact range bounds and SQL null logic', () => {
  const db = create();
  const read = (sql, ...parameters) => db.query(sql, { parameters }).rows;
  assert.deepEqual(read("/*shop*/ SELECT \"name\" display FROM visits WHERE name='O''Brien' -- ok\n;"), [
    { display: "O'Brien" },
  ]);
  assert.deepEqual(
    read('SELECT id FROM visits WHERE id BETWEEN 9007199254740993 AND ? ORDER BY 1', 9007199254740994n),
    [{ id: 9007199254740993n }, { id: 9007199254740994n }],
  );
  assert.deepEqual(read('SELECT name FROM visits WHERE id = -9223372036854775808'), [{ name: "O'Brien" }]);
  assert.deepEqual(read("SELECT name FROM visits WHERE valid = TRUE AND name LIKE 'O%_en'"), [
    { name: "O'Brien" },
  ]);
  assert.deepEqual(read('SELECT name FROM visits WHERE name=?', "Jack' OR valid=true --"), []);
  assert.deepEqual(read('SELECT id FROM visits WHERE NOT(valid=false OR name IS NULL)'), [
    { id: -9223372036854775808n },
  ]);
  assert.deepEqual(read('SELECT id FROM visits WHERE NOT(score BETWEEN NULL AND 0) ORDER BY id'), [
    { id: -9223372036854775808n },
    { id: 9007199254740994n },
  ]);
  assert.deepEqual(read("SELECT name FROM visits WHERE ts >= '2026-01-01T14:00:00+01:00'"), [
    { name: 'Jack' },
  ]);
  assert.deepEqual(read("SELECT name FROM visits WHERE name >= 'K' AND name < 'Z'"), [{ name: "O'Brien" }]);
  assert.deepEqual(read('SELECT DISTINCT level FROM visits'), [{ level: 5 }]);
});

test('SQL projection, order, pagination, aliases, empty aggregates, HAVING and hidden sort expressions', () => {
  const db = create();
  const q = (sql) => db.query(sql).rows;
  assert.deepEqual(q('SELECT DISTINCT name FROM visits ORDER BY 1 NULLS FIRST LIMIT 1,2'), [
    { name: 'Jack' },
    { name: "O'Brien" },
  ]);
  assert.deepEqual(q('SELECT name FROM visits ORDER BY score DESC NULLS LAST LIMIT 1 OFFSET 1'), [
    { name: "O'Brien" },
  ]);
  assert.deepEqual(
    q('SELECT name, COUNT(*) n FROM visits GROUP BY 1 HAVING sum(score) >= 0 ORDER BY avg(score) DESC'),
    [
      { name: "O'Brien", n: 1 },
      { name: 'Jack', n: 2 },
    ],
  );
  assert.deepEqual(
    q(
      'SELECT count(*) n, count(score) s, count(distinct name) names, distinctCount(valid) flags FROM visits',
    ),
    [{ n: 4, s: 3, names: 2, flags: 2 }],
  );
  assert.deepEqual(
    q(
      'SELECT COUNT(*) n, MIN(id) lo, MAX(id) hi, SUM(id) total, AVG(score) mean FROM visits WHERE score > 5',
    ),
    [{ n: 0, lo: null, hi: null, total: null, mean: null }],
  );
  assert.deepEqual(q('SELECT name, COUNT(*) n FROM visits WHERE score > 5 GROUP BY name'), []);
  assert.deepEqual(q('SELECT COUNT(*) FROM visits LIMIT 0'), []);
  assert.deepEqual(q('SELECT name FROM visits WHERE score <= -3.5e0'), [{ name: 'Jack' }]);
  assert.deepEqual(q('SELECT sum(id) AS total FROM visits WHERE id>0'), [{ total: 18014398509481987n }]);
  assert.equal(db.query('SELECT * FROM visits LIMIT 1').stats.numDocsScanned, 1);
  assert.deepEqual(
    db.query('SELECT name FROM visits ORDER BY id LIMIT ? OFFSET ?', { parameters: [1, 1] }).rows,
    [{ name: null }],
  );
});

test('SQL diagnostics reject invalid or unsupported statements before scanning', () => {
  const db = create();
  for (const sql of [
    'DROP TABLE visits',
    'SELECT * FROM visits; SELECT * FROM visits',
    'select unknown from visits',
    'select * from visits where valid=1',
    'SELECT id,id FROM visits',
    'SELECT name, max(id) FROM visits',
    'SELECT max(*) FROM visits',
    'SELECT sum(name) FROM visits',
    'SELECT count(*) FROM visits ORDER BY 2',
    'SELECT name FROM visits WHERE score > ?',
    'SELECT id FROM visits WHERE score IN ()',
    "SELECT id FROM visits WHERE score LIKE '%'",
    'SELECT id FROM visits LIMIT -1',
    "SELECT name FROM visits WHERE name='open",
    'SELECT nope(score) FROM visits',
    `SELECT * FROM visits WHERE ${'('.repeat(100)}id=0${')'.repeat(100)}`,
  ])
    assert.throws(() => db.query(sql), PinotError, sql);
  assert.throws(() => db.query('SELECT id FROM visits', { parameters: [1] }), PinotError);
  assert.throws(() => db.createTable({ tableName: 'visits', columns: { id: 'INT' } }), {
    code: 'TABLE_EXISTS',
  });
  for (const bad of [
    { id: 9007199254740992 },
    { id: '9223372036854775808' },
    { id: '1e4' },
    { valid: 1 },
    { level: 1.5 },
    { ts: 'invalid' },
    { score: Infinity },
    { extra: 1 },
  ])
    assert.throws(() => db.insert('visits', [bad]), PinotError);
  assert.equal(db.describe('visits').rowCount, 4);
});

test('bounded sorting preserves ties, null placement, multi-column ordering and distinct pages', () => {
  const db = new Pinot();
  db.createTable({ tableName: 't', columns: { id: 'INT', rank: 'INT', team: 'STRING' }, segmentRows: 91 });
  const rows = Array.from({ length: 1600 }, (_, id) => ({
    id,
    rank: id % 11 === 0 ? null : (id * 37) % 59,
    team: `t${id % 7}`,
  }));
  db.insert('t', rows);
  const expected = [...rows].sort((a, b) => a.team.localeCompare(b.team) || (b.rank ?? -1) - (a.rank ?? -1));
  for (const [limit, offset] of [
    [1, 0],
    [1, 1],
    [10, 100],
    [16, 1590],
    [50, 2000],
    [0, 5],
  ]) {
    const sql = 'SELECT * FROM t ORDER BY team, rank DESC NULLS LAST LIMIT ? OFFSET ?';
    assert.deepEqual(
      db.query(sql, { parameters: [limit, offset] }).rows,
      expected.slice(offset, offset + limit),
    );
  }
  assert.deepEqual(db.query('SELECT DISTINCT team FROM t ORDER BY 1 DESC LIMIT 2 OFFSET 2').rows, [
    { team: 't4' },
    { team: 't3' },
  ]);
});

test('compensated sums preserve small terms across star-tree branches and segments', () => {
  const db = new Pinot();
  db.createTable({
    tableName: 't',
    columns: { k: 'INT', v: 'DOUBLE' },
    segmentRows: 3,
    tableIndexConfig: {
      starTreeIndexConfigs: [
        { dimensionsSplitOrder: ['k'], functionColumnPairs: ['SUM__v', 'AVG__v'], maxLeafRecords: 1 },
      ],
    },
  });
  db.insert('t', [
    { k: 1, v: 1e20 },
    { k: 2, v: 1 },
    { k: 2, v: 2 },
    { k: 1, v: -1e20 },
  ]);
  const sql = 'SELECT sum(v) total, avg(v) mean FROM t';
  for (const useIndexes of [true, false])
    assert.deepEqual(db.query(sql, { useIndexes }).rows, [{ total: 3, mean: 0.75 }]);
});

test('integer bounds, aggregate membership and Unicode LIKE preserve values', () => {
  const db = create();
  assert.deepEqual(db.query('SELECT id FROM visits WHERE id BETWEEN -0.1 AND 0.1').rows, [{ id: 0n }]);
  assert.deepEqual(db.query('SELECT sum(id) n FROM visits WHERE id=0 HAVING n IN (0,1)').rows, [{ n: 0n }]);
  assert.deepEqual(db.query('SELECT name FROM visits GROUP BY name HAVING MAX(id) IN (0,3)').rows, [
    { name: null },
  ]);
  assert.throws(() => db.query("SELECT COUNT(*) n FROM visits HAVING n LIKE '%'"), PinotError);
  db.insert('visits', [{ name: '🌊s' }]);
  assert.deepEqual(db.query("SELECT name FROM visits WHERE name LIKE '_s'").rows, [{ name: '🌊s' }]);
  assert.throws(() => db.insert('visits', [{ ts: '2025-02-29T12:00:00Z' }]), PinotError);
});
