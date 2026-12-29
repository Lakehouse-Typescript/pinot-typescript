import { StarSpec } from './indexes/star-tree.js';
import { Schema } from './schema.js';
import { Segment } from './segment.js';
import type { Checkpoint, Mutation, Storage } from './storage.js';
import type { Atom, Cell, InputRow, Row, Strategy, TableConfig, WriteResult } from './types.js';
import { atom, cell, check, compare, object, PinotError, scalar, tuple } from './values.js';

interface Location {
  segment: Segment;
  id: number;
  partitionKey?: string;
}

function merge(old: Cell, value: Cell, strategy: Strategy): Cell {
  if (old === null || strategy === 'FORCE_OVERWRITE') return value;
  if (value === null || strategy === 'IGNORE') return old;
  switch (strategy) {
    case 'INCREMENT':
      return typeof value === 'bigint' ? value + (old as bigint) : Number(old) + Number(value);
    case 'MIN':
      return compare(scalar(value), scalar(old)) < 0 ? value : old;
    case 'MAX':
      return compare(scalar(value), scalar(old)) > 0 ? value : old;
    case 'APPEND':
    case 'UNION': {
      const joined = [...(old as Atom[]), ...(value as Atom[])];
      return strategy === 'APPEND' ? joined : [...new Set(joined)];
    }
    default:
      return value;
  }
}

export function checkpointKey(topic: string, partition: number, sourceId: string) {
  return tuple([sourceId, topic, partition]);
}

export class Table {
  readonly schema: Schema;
  readonly specs: StarSpec[];
  readonly offsets = new Map<string, Checkpoint>();
  private readonly storage?: Storage;
  private current = new Map<string, Location>();
  segments: Segment[] = [];
  count = 0;

  constructor(config: TableConfig, storage?: Storage) {
    this.schema = new Schema(config);
    this.specs = this.schema.trees.map((tree) => new StarSpec(tree, this.schema));
    this.storage = storage;
  }

  private previous(key: string): Mutation | undefined {
    const ref = this.current.get(key);
    if (!ref) return;
    const { segment, id, partitionKey } = ref;
    return { key, row: segment.row(id), deleted: !segment.live.has(id), partitionKey };
  }

  private prepare(
    input: InputRow,
    pending: Map<string, Mutation>,
    result: WriteResult,
    source?: string,
  ): Mutation | undefined {
    const { schema } = this;
    check(object(input), 'ROW', 'Expected a row object');
    for (const name of Object.keys(input)) schema.column(name);
    const row: Row = {};
    for (const [name, col] of schema.columns)
      row[name] = cell(col, Object.hasOwn(input, name) ? input[name] : null, name);
    const upsert = schema.config.upsertConfig;
    let key = null;
    let deleted = false;
    let previous: Mutation | undefined;
    if (upsert && upsert.mode !== 'NONE') {
      const pk: Cell[] = schema.primary.map((name) => row[name]!);
      check(!pk.includes(null), 'ROW', 'Primary key columns are required');
      key = tuple(pk);
      const versions = schema.versions.filter((name) => row[name] !== null);
      check(versions.length === 1, 'ROW', 'Provide exactly one comparison value');
      const version = versions[0]!;
      previous = pending.get(key) ?? this.previous(key);
      if (previous) {
        check(
          !source || !previous.partitionKey || source === previous.partitionKey,
          'KAFKA',
          'A primary key must stay in the same source partition',
        );
        const order = compare(scalar(row[version]!), scalar(previous.row[version]!));
        if (order < 0 || (order === 0 && previous.deleted)) {
          result.stale++;
          return;
        }
      }
      const del = upsert.deleteRecordColumn;
      deleted = del !== undefined && row[del] === true;
      if (previous) {
        for (const name of schema.versions) row[name] ??= previous.row[name]!;
        if (upsert.mode === 'PARTIAL' && !previous.deleted && !deleted) {
          for (const [name, col] of schema.columns) {
            if (schema.primary.includes(name) || schema.versions.includes(name) || name === del) continue;
            const strategy = schema.strategy(name);
            row[name] = merge(previous.row[name]!, row[name]!, strategy);
            if (strategy === 'INCREMENT' && row[name] !== null)
              row[name] = atom(col.dataType, row[name], name);
          }
        }
      }
    }
    for (const [name, col] of schema.columns) {
      row[name] ??= col.defaultNullValue ?? null;
      check(
        deleted || col.nullable !== false || row[name] !== null,
        'ROW',
        `Required column ${name} is missing`,
      );
    }
    const change = { key, row, deleted, partitionKey: source ?? previous?.partitionKey };
    if (key !== null) pending.set(key, change);
    if (deleted) result.deleted++;
    else if (previous && !previous.deleted) result.updated++;
    else result.inserted++;
    return change;
  }

  write(
    rows: readonly InputRow[],
    offsets: readonly Checkpoint[] = [],
    sources?: readonly { key: string; location: string }[],
  ): WriteResult {
    check(Array.isArray(rows), 'ROW', 'Expected an array of rows');
    const pending = new Map<string, Mutation>();
    const changes: Mutation[] = [];
    const result = { inserted: 0, updated: 0, deleted: 0, stale: 0 };
    for (let i = 0; i < rows.length; i++) {
      const source = sources?.[i];
      try {
        const change = this.prepare(rows[i]!, pending, result, source?.key);
        if (change) changes.push(change);
      } catch (cause) {
        if (!(cause instanceof PinotError)) throw cause;
        const where = source?.location ?? `row ${i + 1}`;
        throw new PinotError(cause.code, `Invalid data at ${where}: ${cause.message}`, { cause });
      }
    }
    if (changes.length || offsets.length) {
      // Validate the entire batch and persist the merged rows with the offsets
      // before making either one visible to readers.
      this.storage?.write(this.schema.config.tableName, changes, offsets);
      this.apply(changes, offsets);
    }
    return result;
  }

  apply(changes: Iterable<Mutation>, offsets: Iterable<Checkpoint>) {
    for (const { key, row, deleted, partitionKey } of changes) {
      if (key !== null) {
        const ref = this.current.get(key);
        if (ref?.segment.live.has(ref.id)) {
          ref.segment.invalidate(ref.id);
          this.count--;
        }
      }
      let segment = this.segments.at(-1);
      if (!segment || segment.sealed) {
        segment = new Segment(this.schema);
        this.segments.push(segment);
      }
      const id = segment.append(row, deleted);
      if (!deleted) this.count++;
      if (key !== null) this.current.set(key, { segment, id, partitionKey });
      if (segment.size >= this.schema.segmentRows) segment.sealed = true;
    }
    for (const cp of offsets) this.offsets.set(checkpointKey(cp.topic, cp.partition, cp.sourceId), cp);
  }

  seal() {
    const last = this.segments.at(-1);
    if (last) last.sealed = true;
    for (const segment of this.segments)
      if (segment.visible) for (const spec of this.specs) segment.tree(spec);
  }

  compact() {
    const before = this.segments.reduce((n, s) => n + s.size, 0);
    if (!this.schema.versions.length) return 0;
    const retained = new Map<Segment, Map<number, string>>();
    for (const [key, { segment, id }] of this.current) {
      let keys = retained.get(segment);
      if (!keys) {
        keys = new Map();
        retained.set(segment, keys);
      }
      keys.set(id, key);
    }
    const next = new Table(this.schema.config);
    for (const segment of this.segments) {
      const keys = retained.get(segment);
      if (!keys) continue;
      for (let id = 0; id < segment.size; id++) {
        const key = keys.get(id);
        if (key !== undefined) next.apply([this.previous(key)!], []);
      }
    }
    this.segments = next.segments;
    this.current = next.current;
    return before - this.current.size;
  }
}
