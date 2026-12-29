import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { Pinot } from './database.js';
import { fromPinot } from './schema.js';
import type { PinotSchema, PinotTableSpec, QueryOptions, TableConfig } from './types.js';
import { check, object, parseJson, PinotError, stringify } from './values.js';

export interface ServerOptions {
  /** Enable local administration and row ingestion. */
  allowWrites?: boolean;
  maxBodyBytes?: number;
}

async function readJson(req: IncomingMessage, limit: number) {
  const chunks: Buffer[] = [];
  let length = 0;
  for await (const chunk of req.iterator({ destroyOnReturn: false })) {
    length += chunk.length;
    if (length > limit) {
      req.resume();
      throw new PinotError('LIMIT', 'Request exceeds body limit');
    }
    chunks.push(chunk);
  }
  try {
    return parseJson(new TextDecoder('utf-8', { fatal: true }).decode(Buffer.concat(chunks)));
  } catch {
    throw new PinotError('ROW', 'Expected a UTF-8 JSON body');
  }
}

function send(res: ServerResponse, status: number, body: unknown) {
  const json = stringify(body);
  res.writeHead(status, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' });
  res.end(json);
}

function route(db: Pinot, options: ServerOptions) {
  const limit = options.maxBodyBytes ?? 8 * 1024 * 1024;
  check(Number.isSafeInteger(limit) && limit > 0, 'CONFIG', 'Choose a positive body limit');
  return async (req: IncomingMessage, res: ServerResponse) => {
    const path = req.url?.split('?')[0] ?? '';
    const resource = /^\/tables\/([\w$]+)(?:\/(rows|flush|compact))?$/.exec(path);
    if (req.method === 'GET') {
      if (path === '/health') return send(res, 200, { status: 'ok' });
      if (path === '/tables') return send(res, 200, { tables: db.listTables() });
      if (resource && !resource[2]) return send(res, 200, db.describe(resource[1]!));
    }
    if (req.method === 'POST' && path === '/query/sql') {
      const body = await readJson(req, limit);
      check(object(body) && typeof body.sql === 'string', 'SQL', 'Expected a sql string');
      check(
        body.parameters === undefined || Array.isArray(body.parameters),
        'SQL',
        'Expected parameters array',
      );
      check(
        body.profile === undefined || body.profile === 'pinot' || body.profile === 'embedded',
        'SQL',
        'Unknown query profile',
      );
      const result = db.query(body.sql, {
        profile: body.profile ?? 'pinot',
        parameters: body.parameters as QueryOptions['parameters'],
        useIndexes: body.useIndexes !== false,
        useStarTree: body.useStarTree !== false,
      });
      return send(res, 200, {
        resultTable: {
          dataSchema: { columnNames: result.columns, columnDataTypes: result.columnTypes },
          rows: result.rows.map((row) => result.columns.map((column) => row[column])),
        },
        exceptions: [],
        numRowsResultSet: result.rows.length,
        partialResult: false,
        ...result.stats,
        numRawDocsScanned: result.stats.numDocsScanned,
        numDocsScanned: result.stats.numDocsScanned + result.stats.numStarTreeRecordsScanned,
      });
    }
    if (req.method === 'POST' && (path === '/tables' || resource?.[2])) {
      if (!options.allowWrites) return send(res, 403, { error: 'Read-only server' });
      check(
        req.headers['content-type']?.split(';')[0]?.trim().toLowerCase() === 'application/json',
        'ROW',
        'Expected application/json',
      );
      const body = await readJson(req, limit);
      if (path === '/tables') {
        check(object(body), 'CONFIG', 'Expected table configuration');
        const config =
          'schema' in body
            ? fromPinot(body.schema as PinotSchema, body.tableConfig as PinotTableSpec)
            : (body as unknown as TableConfig);
        db.createTable(config);
        return send(res, 201, { tableName: config.tableName });
      }
      const name = resource![1]!;
      if (resource![2] === 'rows') {
        check(Array.isArray(body), 'ROW', 'Expected an array of rows');
        return send(res, 200, db.insert(name, body));
      }
      if (resource![2] === 'compact') return send(res, 200, { removed: db.compact(name) });
      db.flush(name);
      return send(res, 200, db.describe(name));
    }
    send(res, 404, { error: 'Unknown route' });
  };
}

/** Returns an unbound Node HTTP server. Call listen on the desired loopback address. */
export function createPinotServer(db: Pinot, options: ServerOptions = {}) {
  const handler = route(db, options);
  return createServer((req, res) => {
    handler(req, res).catch((error) => {
      if (res.destroyed || res.headersSent) return;
      if (error instanceof PinotError) {
        const status =
          error.code === 'TABLE_NOT_FOUND'
            ? 404
            : error.code === 'TABLE_EXISTS'
              ? 409
              : error.code === 'LIMIT'
                ? 413
                : error.code === 'CLOSED'
                  ? 503
                  : 400;
        send(res, status, { exceptions: [{ errorCode: status, message: error.message }], code: error.code });
      } else send(res, 500, { exceptions: [{ errorCode: 500, message: 'Internal database error' }] });
    });
  });
}
