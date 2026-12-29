import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { openPinot } from 'pinot-typescript/node';

const config = {
  tableName: 'usage',
  columns: {
    id: 'STRING',
    version: 'LONG',
    qty: 'LONG',
    removed: 'BOOLEAN',
    updates: { dataType: 'LONG', singleValueField: false },
  },
  primaryKeyColumns: ['id'],
  upsertConfig: {
    mode: 'PARTIAL',
    comparisonColumns: ['version'],
    deleteRecordColumn: 'removed',
    partialUpsertStrategies: { qty: 'INCREMENT', updates: 'APPEND' },
  },
  tableIndexConfig: {
    invertedIndexColumns: ['id'],
    rangeIndexColumns: ['qty'],
    starTreeIndexConfigs: [{ dimensionsSplitOrder: ['id'], functionColumnPairs: ['SUM__qty', 'COUNT__*'] }],
  },
};
function fileFor(t) {
  const dir = mkdtempSync(join(tmpdir(), 'pinot-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return join(dir, 'db.sqlite');
}
const record = (offset, value) => ({ topic: 'changes', partition: 0, offset, value: JSON.stringify(value) });
const batch = [
  record('9007199254740993', { id: '1', version: 1, qty: 4, updates: [2] }),
  record('9007199254740994', {
    id: '1',
    version: 2,
    qty: '9007199254740995',
    updates: ['9223372036854775807'],
  }),
  record('9007199254740995', { id: '2', version: 8, removed: true }),
];
test('abrupt process exit preserves exact rows, checkpoints and delete fences', (t) => {
  const file = fileFor(t);
  const result = spawnSync(
    process.execPath,
    [
      '--input-type=module',
      '-e',
      `
    import {openPinot} from 'pinot-typescript/node';
    const db = openPinot(${JSON.stringify(file)});
    db.createTable(${JSON.stringify(config)});
    db.ingestKafka('usage',${JSON.stringify(batch)});
    process.exit(23);
  `,
    ],
    { encoding: 'utf8' },
  );
  assert.equal(result.status, 23, result.stderr);
  const db = openPinot(file);
  try {
    assert.deepEqual(db.listTables(), ['usage']);
    assert.throws(() => openPinot(file), /locked/);
    assert.equal(db.ingestKafka('usage', batch).duplicates, 3);
    assert.equal(db.checkpoints('usage')[0].nextOffset, 9007199254740996n);
    assert.equal(db.insert('usage', [{ id: '2', version: 7, qty: 40 }]).stale, 1);
    const r = db.query("SELECT qty,updates FROM usage WHERE id='1' AND qty>9007199254740997");
    assert.deepEqual(r.rows, [{ qty: 9007199254740999n, updates: [2n, 9223372036854775807n] }]);
    assert.deepEqual(r.stats.indexesUsed, ['inverted:id', 'range:qty']);
    assert.deepEqual(db.query('SELECT sum(qty) total FROM usage').rows, [{ total: 9007199254740999n }]);
    db.dropTable('usage');
    db.createTable(config);
  } finally {
    db.close();
  }
  const empty = openPinot(file);
  assert.deepEqual(empty.checkpoints('usage'), []);
  assert.equal(empty.describe('usage').rowCount, 0);
  empty.close();
});

test('a failed offset update rolls back earlier document writes in the same transaction', (t) => {
  const file = fileFor(t);
  let db = openPinot(file);
  db.createTable(config);
  db.ingestKafka('usage', [batch[0]]);
  db.close();
  const raw = new DatabaseSync(file);
  raw.exec(
    "CREATE TRIGGER fail_commit BEFORE INSERT ON offsets BEGIN SELECT RAISE(ABORT,'simulated write failure'); END",
  );
  raw.close();
  for (let pass = 0; pass < 2; pass++) {
    db = openPinot(file);
    try {
      if (!pass) assert.throws(() => db.ingestKafka('usage', batch), /simulated write failure/);
      assert.deepEqual(db.query('SELECT qty FROM usage').rows, [{ qty: 4n }]);
      assert.equal(db.checkpoints('usage')[0].nextOffset, 9007199254740994n);
      db.insert('usage', [{ id: '1', version: 0, qty: 3 }]);
    } finally {
      db.close();
    }
  }
});

test('append tables retain identical events and multiple independent sources after reopen', (t) => {
  const path = fileFor(t);
  let db = openPinot(path);
  db.createTable({ tableName: 'log', columns: { qty: 'INT' } });
  const events = [record(0, { qty: 1 }), record(5, { qty: 1 })];
  for (const sourceId of ['alpha', 'beta']) db.ingestKafka('log', events, { sourceId });
  db.close();
  db = openPinot(path);
  assert.deepEqual(db.query('select count(*) n from log').rows, [{ n: 4 }]);
  assert.equal(db.ingestKafka('log', events, { sourceId: 'beta' }).duplicates, 2);
  assert.deepEqual(
    db.checkpoints('log').map((c) => c.nextOffset),
    [6n, 6n],
  );
  db.close();
  db.close();
  assert.throws(() => db.query('SELECT * FROM log'), { code: 'CLOSED' });
});

test('opening an unrelated SQLite file leaves its content intact', (t) => {
  const path = fileFor(t);
  const raw = new DatabaseSync(path);
  raw.exec('CREATE TABLE demo(id); INSERT INTO demo VALUES(1)');
  raw.close();
  assert.throws(() => openPinot(path), { code: 'STORAGE' });
  const check = new DatabaseSync(path);
  assert.deepEqual(
    check
      .prepare('SELECT name FROM sqlite_schema')
      .all()
      .map((item) => item.name),
    ['demo'],
  );
  check.close();
});

test('recovery crosses page boundaries, gaps and tables in insertion order', (t) => {
  const file = fileFor(t);
  let db = openPinot(file);
  try {
    for (const tableName of ['a', 'b'])
      db.createTable({
        tableName,
        columns: { id: 'INT', seq: 'INT' },
        primaryKeyColumns: ['id'],
        timeColumnName: 'seq',
        upsertConfig: { mode: 'FULL' },
      });
    for (let i = 0; i < 5; i++) {
      for (const tableName of ['a', 'b']) {
        db.insert(
          tableName,
          Array.from({ length: 500 }, (_, j) => ({ id: i * 500 + j, seq: 1 })),
        );
      }
    }
    db.insert('a', [
      { id: 1023, seq: 2 },
      { id: 2047, seq: 2 },
    ]);
  } finally {
    db.close();
  }
  db = openPinot(file);
  try {
    const ids = Array.from({ length: 2500 }, (_, id) => id);
    const read = (table) => db.query(`SELECT id FROM ${table}`).rows.map((row) => row.id);
    assert.deepEqual(read('b'), ids);
    assert.deepEqual(read('a'), [...ids.filter((id) => id !== 1023 && id !== 2047), 1023, 2047]);
  } finally {
    db.close();
  }
});
