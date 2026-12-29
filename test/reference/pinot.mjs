import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, join, resolve } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { Pinot } from 'pinot-typescript';

const queries = [
  'SELECT bucket, SUM(price) AS total FROM sales GROUP BY bucket ORDER BY bucket LIMIT 100',
  'SELECT region, COUNT(*) AS n, SUM(price) AS total FROM sales GROUP BY region ORDER BY total DESC LIMIT 100',
  "SELECT device, COUNT(*) AS n FROM sales WHERE region IN ('r0','r1') GROUP BY device ORDER BY device LIMIT 100",
  "SELECT region, bucket, SUM(price) AS total FROM sales WHERE device='d1' GROUP BY region,bucket ORDER BY region,bucket LIMIT 100",
  'SELECT MIN(price) AS low, MAX(price) AS high, COUNT(*) AS n FROM sales WHERE bucket BETWEEN 2 AND 4',
  'SELECT region, COUNT(*) AS n, AVG(price) AS mean FROM sales WHERE price BETWEEN 10 AND 25 GROUP BY region ORDER BY region LIMIT 100',
  "SELECT COUNT(*) AS n, SUM(price) AS total FROM sales WHERE region='r3' AND price >= 20 AND price < 60",
  "SELECT DISTINCTCOUNT(device) AS devices FROM sales WHERE region='r2'",
  "SELECT region,device,bucket,price FROM sales WHERE price>90 AND region='r1' ORDER BY price,device,bucket LIMIT 10",
  'SELECT COUNT(*) AS n FROM sales WHERE price <= 2 OR price > 99',
  'SELECT region, device, SUM(price) AS total FROM sales WHERE bucket=4 GROUP BY region,device HAVING SUM(price)>900 ORDER BY region,device LIMIT 100',
  'SELECT bucket, SUM(price) AS total FROM sales GROUP BY bucket ORDER BY total DESC LIMIT 3 OFFSET 1',
  'SELECT region,device,count(*) FROM sales GROUP BY region,device ORDER BY region,device',
  'SELECT region,device,price FROM sales WHERE price>=0 ORDER BY price,region,device LIMIT 2 OFFSET 150',
];

test('indexed queries match Apache Pinot 1.6.1 on a real immutable segment', () => {
  assert.ok(process.env.PINOT_JAR, 'Set PINOT_JAR to pinot-distribution-1.6.1-shaded.jar');
  const jar = resolve(process.env.PINOT_JAR);
  const work = mkdtempSync(join(tmpdir(), 'pinot-reference-'));
  const javaFile = fileURLToPath(new URL('PinotReference.java', import.meta.url));
  const run = (command, args) =>
    execFileSync(command, args, { cwd: work, encoding: 'utf8', timeout: 120000 });
  const db = new Pinot();
  try {
    db.createTable({
      tableName: 'sales',
      columns: { region: 'STRING', device: 'STRING', bucket: 'INT', price: 'INT' },
      tableIndexConfig: {
        invertedIndexColumns: ['region'],
        rangeIndexColumns: ['price'],
        starTreeIndexConfigs: [
          {
            dimensionsSplitOrder: ['region', 'device', 'bucket'],
            functionColumnPairs: ['COUNT__*', 'SUM__price', 'MIN__price', 'MAX__price'],
            maxLeafRecords: 2,
          },
        ],
      },
    });
    db.insert(
      'sales',
      Array.from({ length: 2000 }, (_, i) => ({
        region: `r${i % 5}`,
        device: `d${i % 3}`,
        bucket: i % 7,
        price: (i * 17) % 101,
      })),
    );
    db.flush('sales');
    run('javac', ['-proc:none', '-cp', jar, '-d', work, javaFile]);
    const output = run('java', [
      '-Xmx640m',
      '-XX:ActiveProcessorCount=2',
      '-cp',
      jar + delimiter + work,
      'PinotReference',
      work,
      ...queries,
    ]);
    const results = output
      .split('\n')
      .filter((line) => line.startsWith('RESULT '))
      .map((line) => JSON.parse(line.slice(7)));
    assert.equal(results.length, queries.length);
    for (const [i, sql] of queries.entries()) {
      const expected = results[i];
      assert.deepEqual(expected.exceptions, [], sql);
      const actual = db.query(sql, { profile: 'pinot' });
      assert.deepEqual(actual.columnTypes, expected.resultTable.dataSchema.columnDataTypes, sql);
      assert.deepEqual(actual.columns, expected.resultTable.dataSchema.columnNames, sql);
      assert.deepEqual(
        actual.rows.map((row) => actual.columns.map((key) => row[key])),
        expected.resultTable.rows,
        sql,
      );
      assert.ok(actual.stats.indexesUsed.length > 0, sql);
      assert.equal(actual.stats.totalDocs, expected.totalDocs);
      if (i === 0) assert.equal(actual.stats.numStarTreeRecordsScanned, expected.numDocsScanned);
    }
  } finally {
    db.close();
    rmSync(work, { recursive: true, force: true });
  }
});
