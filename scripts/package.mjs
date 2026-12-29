import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

const dir = mkdtempSync(join(tmpdir(), 'pinot-consumer-'));
try {
  const pkg = JSON.parse(
    execFileSync('npm', ['pack', '--ignore-scripts', '--json', '--pack-destination', dir], {
      encoding: 'utf8',
    }),
  )[0];
  assert.ok(
    pkg.files.every((file) => !file.path.startsWith('test/') && !file.path.startsWith('node_modules/')),
  );
  const run = (cmd, args) => execFileSync(cmd, args, { cwd: dir, encoding: 'utf8' });
  writeFileSync(
    join(dir, 'package.json'),
    JSON.stringify({ name: 'analytics-consumer', type: 'module', private: true }),
  );
  run('npm', [
    'install',
    '--offline',
    '--ignore-scripts',
    '--no-audit',
    '--no-fund',
    '--no-save',
    join(dir, pkg.filename),
  ]);
  const consumer = `
    import { Pinot, fromPinot } from 'pinot-typescript';
    import { openPinot } from 'pinot-typescript/node';
    import { createPinotServer } from 'pinot-typescript/server';
    import { runKafkaPlatform, runKafkaJS } from 'pinot-typescript/kafka';
    for (const value of [Pinot, fromPinot, runKafkaPlatform, runKafkaJS, createPinotServer])
      if (typeof value !== 'function') throw new Error('Expected a function');
    const db = openPinot(':memory:');
    db.createTable({tableName:'data',columns:{cents:'LONG'}});
    db.insert('data',[{cents:10n}]);
    const rows = db.query('SELECT sum(cents) AS amount FROM data').rows;
    if (rows[0].amount !== 10n) throw new Error('Unexpected result');
    db.close();
  `;
  writeFileSync(join(dir, 'consumer.mts'), consumer);
  run(resolve('node_modules/.bin/tsc'), [
    '--noEmit',
    '--module',
    'nodenext',
    '--target',
    'es2023',
    '--strict',
    '--types',
    'node',
    '--typeRoots',
    resolve('node_modules/@types'),
    'consumer.mts',
  ]);
  run(process.execPath, ['--experimental-strip-types', 'consumer.mts']);
  assert.match(run(process.execPath, ['node_modules/pinot-typescript/examples/orders.mjs']), /revenue: 800/);
  assert.match(run(join(dir, 'node_modules/.bin/pinot-typescript'), ['--help']), /pinot-typescript serve/);
  console.log(`Verified ${pkg.filename} (${pkg.size} bytes) from a clean offline install`);
} finally {
  rmSync(dir, { recursive: true, force: true });
}
