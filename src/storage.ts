import type { Row, TableConfig } from './types.js';

export interface Checkpoint {
  topic: string;
  partition: number;
  nextOffset: bigint;
  sourceId: string;
}

export interface Mutation {
  key: string | null;
  row: Row;
  deleted: boolean;
  partitionKey?: string;
}

export interface StoredTable {
  config: TableConfig;
  rows: Iterable<Mutation>;
  offsets: Iterable<Checkpoint>;
}

export interface Storage {
  load(): Iterable<StoredTable>;
  create(config: TableConfig): void;
  drop(name: string): void;
  write(table: string, changes: readonly Mutation[], offsets: readonly Checkpoint[]): void;
  close(): void;
}
