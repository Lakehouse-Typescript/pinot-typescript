import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { Pinot } from 'pinot-typescript';
import { createPinotServer } from 'pinot-typescript/server';

function request(base) {
  return async (path, body, status = 200) => {
    const resp = await fetch(
      base + path,
      body === undefined
        ? {}
        : {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: typeof body === 'string' ? body : JSON.stringify(body),
          },
    );
    const json = await resp.json();
    assert.equal(resp.status, status, JSON.stringify(json));
    return json;
  };
}

async function service(t, options) {
  const db = new Pinot();
  const server = createPinotServer(db, options);
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(async () => {
    server.close();
    await once(server, 'close');
    db.close();
  });
  return { db, get: request(`http://127.0.0.1:${server.address().port}`) };
}

test('server imports Pinot schema, accepts upserts and returns broker-style indexed query results', async (t) => {
  const { get } = await service(t, { allowWrites: true });
  assert.deepEqual(await get('/health'), { status: 'ok' });
  const spec = {
    schema: {
      schemaName: 'views',
      dimensionFieldSpecs: [
        { name: 'id', dataType: 'INT' },
        { name: 'region', dataType: 'STRING' },
      ],
      metricFieldSpecs: [{ name: 'qty', dataType: 'LONG' }],
      dateTimeFieldSpecs: [{ name: 'ts', dataType: 'LONG' }],
      primaryKeyColumns: ['id'],
    },
    tableConfig: {
      tableName: 'views',
      segmentsConfig: { timeColumnName: 'ts' },
      upsertConfig: { mode: 'FULL' },
      tableIndexConfig: {
        starTreeIndexConfigs: [{ dimensionsSplitOrder: ['region'], functionColumnPairs: ['SUM__qty'] }],
      },
    },
  };
  await get('/tables', spec, 201);
  await get('/tables', spec, 409);
  assert.deepEqual(await get('/tables'), { tables: ['views'] });
  await get(
    '/tables/views/rows',
    '[{"id":1,"ts":1,"region":"DE","qty":2},{"id":1,"ts":2,"region":"DE","qty":9007199254740993}]',
  );
  await get(
    '/tables/views/rows',
    [
      { id: 2, ts: 1 },
      { id: 3, ts: 'broken' },
    ],
    400,
  );
  assert.equal((await get('/tables/views')).rowCount, 1);
  await get('/tables/views/flush', {});
  const result = await get('/query/sql', {
    sql: 'SELECT region, SUM(qty) total FROM views WHERE region = ? GROUP BY region',
    parameters: ['DE'],
  });
  assert.deepEqual(result.resultTable, {
    dataSchema: { columnNames: ['region', 'total'], columnDataTypes: ['STRING', 'LONG'] },
    rows: [['DE', '9007199254740993']],
  });
  assert.deepEqual(result.indexesUsed, ['star-tree:0']);
  assert.deepEqual(result.exceptions, []);
  assert.equal(result.numStarTreeBuildDocs, 0);
  assert.deepEqual(await get('/tables/views/compact', {}), { removed: 1 });
  assert.equal((await get('/query/sql', { sql: 'select unknown from views' }, 400)).code, 'SCHEMA');
  await get('/query/sql', { sql: 'select * from missing' }, 404);
  await get('/query/sql', '{', 400);
  await get('/absent', undefined, 404);
});

test('read-only default and body cap', async (t) => {
  const { get, db } = await service(t, { maxBodyBytes: 100 });
  db.createTable({ tableName: 'events', columns: { id: 'INT' } });
  await get('/tables/events/rows', [{ id: 1 }], 403);
  await get('/query/sql', { sql: 'x'.repeat(101) }, 413);
  const result = await get('/query/sql', { sql: 'select count(*) AS n from events' });
  assert.deepEqual(result.resultTable.rows, [[0]]);
});

test('CLI writes over loopback, shuts down cleanly, and queries the file', { timeout: 12000 }, async () => {
  const dir = mkdtempSync(join(tmpdir(), 'pinot-cli-'));
  const file = join(dir, 'events.db');
  const child = spawn(process.execPath, ['dist/cli.js', 'serve', '--write', '--port', '0', '--db', file], {
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  try {
    const [line] = await once(child.stdout, 'data', { signal: AbortSignal.timeout(5000) });
    const url = String(line).match(/http:\/\/127\.0\.0\.1:\d+/)[0];
    const get = request(url);
    await get('/tables', { tableName: 'events', columns: { id: 'INT' } }, 201);
    await get('/tables/events/rows', [{ id: 11 }]);
    child.kill('SIGTERM');
    const [status] = await once(child, 'exit');
    assert.equal(status, 0);
    const result = spawnSync(
      process.execPath,
      ['dist/cli.js', 'query', '--db', file, 'SELECT * FROM events'],
      { encoding: 'utf8' },
    );
    assert.equal(result.status, 0, result.stderr);
    assert.deepEqual(JSON.parse(result.stdout).rows, [{ id: 11 }]);
  } finally {
    if (child.exitCode === null) child.kill();
    rmSync(dir, { recursive: true, force: true });
  }
});

test('broker and embedded profiles expose their own pagination defaults', async (t) => {
  const { get, db } = await service(t);
  db.createTable({ tableName: 'parts', columns: { id: 'INT' } });
  db.insert(
    'parts',
    Array.from({ length: 20 }, (_, id) => ({ id })),
  );
  const query = (sql, profile) => get('/query/sql', { sql, profile });
  assert.equal((await query('SELECT * FROM parts')).numRowsResultSet, 10);
  assert.equal((await query('SELECT * FROM parts', 'embedded')).numRowsResultSet, 20);
  assert.deepEqual((await query('SELECT id FROM parts ORDER BY id LIMIT 1 OFFSET 3')).resultTable.rows, [
    [3],
  ]);
  const sql = 'SELECT id, COUNT(*) AS n FROM parts GROUP BY id ORDER BY id LIMIT 1 OFFSET 3';
  assert.deepEqual((await query(sql)).resultTable.rows, [[0, 1]]);
  assert.deepEqual(db.query(sql).rows, [{ id: 3, n: 1 }]);
  assert.deepEqual((await query(sql, 'embedded')).resultTable.rows, [[3, 1]]);
});
