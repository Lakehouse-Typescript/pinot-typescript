import { execute } from './query/execute.js';
import { parse } from './query/sql.js';
import {
  ingest,
  ingestAsync,
  type AsyncIngestionOptions,
  type IngestionOptions,
  type KafkaRecord,
} from './records.js';
import type { Checkpoint, Storage } from './storage.js';
import { Table } from './table.js';
import type { InputRow, QueryOptions, QueryResult, Row, TableConfig } from './types.js';
import { check } from './values.js';

export class Pinot {
  private readonly tables = new Map<string, Table>();
  private readonly storage?: Storage;
  private closed = false;
  private writing = false;
  private readonly decoding = new Set<string>();

  constructor(storage?: Storage) {
    this.storage = storage;
    if (storage) {
      for (const { config, rows, offsets } of storage.load()) {
        const table = new Table(config, storage);
        table.apply(rows, offsets);
        this.tables.set(config.tableName, table);
      }
    }
  }

  private ensureOpen() {
    check(!this.closed, 'CLOSED', 'Database is closed');
  }

  private write<T>(action: () => T): T {
    this.ensureOpen();
    check(!this.writing, 'ROW', 'A write is already in progress');
    this.writing = true;
    try {
      return action();
    } finally {
      this.writing = false;
    }
  }

  private table(name: string) {
    this.ensureOpen();
    const table = this.tables.get(name);
    check(table, 'TABLE_NOT_FOUND', `Unknown table ${name}`);
    return table;
  }

  private writableTable(name: string) {
    check(!this.decoding.has(name), 'ROW', `A write is already in progress on ${name}`);
    return this.table(name);
  }

  createTable(config: TableConfig) {
    return this.write(() => {
      const table = new Table(config, this.storage);
      const name = table.schema.config.tableName;
      check(!this.tables.has(name), 'TABLE_EXISTS', `Table already exists: ${name}`);
      this.storage?.create(table.schema.config);
      this.tables.set(name, table);
    });
  }

  dropTable(name: string) {
    this.write(() => {
      this.writableTable(name);
      this.storage?.drop(name);
      this.tables.delete(name);
    });
  }

  listTables() {
    this.ensureOpen();
    return [...this.tables.keys()];
  }

  describe(name: string) {
    const table = this.table(name);
    return {
      config: structuredClone(table.schema.config),
      rowCount: table.count,
      segments: table.segments.map((s) => s.stats()),
      checkpoints: this.checkpoints(name),
    };
  }

  insert(name: string, rows: readonly InputRow[]) {
    return this.write(() => this.writableTable(name).write(rows));
  }

  ingestKafka(name: string, records: readonly KafkaRecord[], options: IngestionOptions = {}) {
    return this.write(() => ingest(this.writableTable(name), records, options));
  }

  async ingestKafkaAsync(name: string, records: readonly KafkaRecord[], options: AsyncIngestionOptions) {
    const table = this.write(() => this.writableTable(name));
    this.decoding.add(name);
    try {
      return await ingestAsync(table, records, options);
    } finally {
      this.decoding.delete(name);
    }
  }

  checkpoints(name: string): Checkpoint[] {
    return Array.from(this.table(name).offsets.values(), (offset) => ({ ...offset }));
  }

  query<T = Row>(sql: string, options: QueryOptions = {}): QueryResult<T> {
    this.ensureOpen();
    check(
      options.profile === undefined || options.profile === 'embedded' || options.profile === 'pinot',
      'SQL',
      'Unknown query profile',
    );
    check(
      options.parameters === undefined || Array.isArray(options.parameters),
      'SQL',
      'Expected an array of parameters',
    );
    const query = parse(sql, options.parameters, options.profile === 'pinot' ? 10 : undefined);
    return execute(this.table(query.table), query, options) as QueryResult<T>;
  }

  /** Seal the current segment and precompute configured star-trees. */
  flush(name: string) {
    this.write(() => this.writableTable(name).seal());
  }

  /** Reclaim superseded documents while keeping the latest tombstone per deleted key. */
  compact(name: string) {
    return this.write(() => this.writableTable(name).compact());
  }

  close() {
    if (this.closed) return;
    this.write(() => {
      check(!this.decoding.size, 'ROW', 'A write is already in progress');
      this.storage?.close();
      this.tables.clear();
      this.closed = true;
    });
  }

  [Symbol.dispose]() {
    this.close();
  }
}

export type TableDescription = ReturnType<Pinot['describe']>;
export type SegmentStats = TableDescription['segments'][number];
