#!/usr/bin/env node
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import { parseArgs } from 'node:util';
import { Pinot } from './database.js';
import { createPinotServer } from './server.js';
import type { TableConfig } from './types.js';
import { check, parseJson, stringify } from './values.js';

async function main() {
  const { values, positionals } = parseArgs({
    allowPositionals: true,
    options: {
      db: { type: 'string' },
      port: { type: 'string', default: '8099' },
      config: { type: 'string' },
      write: { type: 'boolean' },
      help: { type: 'boolean', short: 'h' },
    },
  });
  const [command, sql] = positionals;
  if (values.help || !command) {
    console.log(
      'pinot-typescript serve [--db FILE] [--config TABLE.json] [--port 8099] [--write]\n' +
        'pinot-typescript query --db FILE "SELECT ..."',
    );
    return;
  }
  check(command === 'serve' || command === 'query', 'CONFIG', 'Choose serve or query');
  const port = Number(values.port);
  check(Number.isInteger(port) && port >= 0 && port <= 65535, 'CONFIG', 'Invalid port');
  const db = values.db ? (await import('./node.js')).openPinot(values.db) : new Pinot();
  try {
    if (command === 'query') {
      check(values.db && sql && positionals.length === 2, 'CONFIG', 'Specify --db and a SQL query');
      console.log(stringify(db.query(sql)));
      return;
    }
    if (values.config) {
      const config = parseJson(readFileSync(values.config, 'utf8')) as TableConfig;
      if (!db.listTables().includes(config.tableName)) db.createTable(config);
    }
    const server = createPinotServer(db, { allowWrites: values.write });
    server.listen(port, '127.0.0.1');
    await once(server, 'listening');
    const address = server.address();
    if (address && typeof address === 'object') console.log(`Listening at http://127.0.0.1:${address.port}`);
    const stop = () => server.close();
    process.once('SIGINT', stop);
    process.once('SIGTERM', stop);
    await once(server, 'close');
  } finally {
    db.close();
  }
}
main().catch((error) => {
  console.error(error.message);
  process.exitCode = 1;
});
