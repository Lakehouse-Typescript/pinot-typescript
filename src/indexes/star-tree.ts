import { State, validateAggregate } from '../query/aggregate.js';
import { evaluate, matches, type Filter, type Predicate, type Read } from '../query/filter.js';
import { label, type Aggregate } from '../query/sql.js';
import type { Schema } from '../schema.js';
import type { AggregateFunction, QueryStats, Row, Scalar, StarTreeConfig } from '../types.js';
import { check, object, scalar, tuple } from '../values.js';

export class StarSpec {
  readonly dims: readonly string[];
  readonly skip: Set<string>;
  readonly measures = new Map<string, Aggregate>();
  readonly leafSize: number;

  constructor(config: StarTreeConfig, schema: Schema) {
    this.dims = config.dimensionsSplitOrder;
    check(this.dims.length <= 32, 'CONFIG', 'Use up to 32 star-tree dimensions');
    this.skip = new Set(config.skipStarNodeCreationForDimensions);
    this.leafSize = config.maxLeafRecords ?? 10000;
    const add = (fn: string, name: string) => {
      check(
        typeof fn === 'string' && ['COUNT', 'SUM', 'MIN', 'MAX', 'AVG'].includes(fn.toUpperCase()),
        'CONFIG',
        `Invalid star-tree aggregate ${fn}`,
      );
      const agg = { fn: fn.toUpperCase() as AggregateFunction, name };
      validateAggregate(agg, schema);
      this.measures.set(label(agg), agg);
    };
    check(
      Array.isArray(config.functionColumnPairs ?? []) && Array.isArray(config.aggregationConfigs ?? []),
      'CONFIG',
      'Expected star-tree aggregate lists',
    );
    for (const pair of config.functionColumnPairs ?? []) {
      check(typeof pair === 'string' && pair.indexOf('__') > 0, 'CONFIG', 'Expected FUNCTION__column');
      const split = pair.indexOf('__');
      add(pair.slice(0, split), pair.slice(split + 2));
    }
    for (const configItem of config.aggregationConfigs ?? []) {
      check(object(configItem as unknown), 'CONFIG', 'Expected a star-tree aggregation config');
      add(configItem.aggregationFunction, configItem.columnName);
    }
    check(this.measures.size, 'CONFIG', 'Define at least one star-tree aggregate');
  }

  covers(dimensions: Set<string>, measures: Iterable<string>) {
    for (const name of dimensions) if (!this.dims.includes(name)) return false;
    for (const name of measures) if (!this.measures.has(name)) return false;
    return true;
  }
}

interface Bucket {
  values: Row;
  states: Map<string, State>;
}

interface Node {
  total: Bucket;
  leaf?: Bucket[];
  children?: Map<Scalar, Node>;
  star?: Node;
}

function bucket(spec: StarSpec, values: Row): Bucket {
  const states = new Map<string, State>();
  for (const [name, agg] of spec.measures) states.set(name, new State(agg));
  return { values, states };
}

function merge(to: Bucket, from: Bucket) {
  for (const [name, state] of to.states) state.merge(from.states.get(name)!);
}

function conjuncts(filter: Filter, out: Predicate[]) {
  if (filter.kind === 'and') {
    conjuncts(filter.left, out);
    conjuncts(filter.right, out);
  } else if (filter.kind === 'predicate') out.push(filter);
}

export class StarTree {
  private readonly spec: StarSpec;
  private root?: Node;
  private budget = 0;
  private readonly leaves = new Map<string, Bucket>();
  private readonly members?: Map<string, Set<number>>;
  private readonly dirty = new Set<string>();
  private readonly read: (id: number, column: string) => Scalar;
  nodes = 0;
  stars = 0;

  constructor(spec: StarSpec, read: (id: number, column: string) => Scalar, upsert: boolean) {
    this.spec = spec;
    this.read = read;
    if (upsert) this.members = new Map();
  }

  get records() {
    return this.leaves.size;
  }

  private accumulate(item: Bucket, id: number) {
    const read = (name: string) => this.read(id, name);
    for (const state of item.states.values()) state.add(read);
  }

  private invalidate() {
    this.root = undefined;
    this.nodes = 0;
    this.stars = 0;
  }

  add(id: number) {
    const dims = this.spec.dims.map((name) => this.read(id, name));
    const key = tuple(dims);
    let item = this.leaves.get(key);
    if (!item) {
      item = bucket(this.spec, Object.fromEntries(this.spec.dims.map((name, i) => [name, dims[i]!])));
      this.leaves.set(key, item);
      this.members?.set(key, new Set());
    }
    if (this.members) this.members.get(key)!.add(id);
    if (!this.dirty.has(key)) this.accumulate(item, id);
    this.invalidate();
  }

  remove(id: number) {
    const key = tuple(this.spec.dims.map((name) => this.read(id, name)));
    const members = this.members!.get(key)!;
    members.delete(id);
    if (members.size) this.dirty.add(key);
    else {
      this.members!.delete(key);
      this.dirty.delete(key);
      this.leaves.delete(key);
    }
    this.invalidate();
  }

  // Deletions can change MIN and MAX. Refresh each affected tuple once per
  // batch, then rebuild branch totals from aggregate states rather than rows.
  refresh(onBuild?: (rows: number) => void) {
    if (this.root) return;
    for (const key of this.dirty) {
      const item = bucket(this.spec, this.leaves.get(key)!.values);
      const members = this.members!.get(key)!;
      onBuild?.(members.size);
      for (const id of members) this.accumulate(item, id);
      this.leaves.set(key, item);
    }
    this.dirty.clear();
    // Limit extra star paths for highly independent dimensions. Ordinary
    // children still cover all data once the budget runs out.
    this.budget = Math.max(256, this.records * 4);
    this.root = this.build([...this.leaves.values()], 0);
  }

  private build(rows: Bucket[], level: number): Node {
    this.nodes++;
    const total = rows.length === 1 ? rows[0]! : bucket(this.spec, rows[0]?.values ?? {});
    if (rows.length !== 1) for (const row of rows) merge(total, row);
    const dim = this.spec.dims[level];
    if (!dim || rows.length <= this.spec.leafSize) return { total, leaf: rows };
    const byValue = new Map<Scalar, Bucket[]>();
    for (const row of rows) {
      const key = scalar(row.values[dim]!);
      let group = byValue.get(key);
      if (!group) {
        group = [];
        byValue.set(key, group);
      }
      group.push(row);
    }
    const children = new Map<Scalar, Node>();
    for (const [value, group] of byValue) children.set(value, this.build(group, level + 1));
    const node: Node = { total, children };
    if (byValue.size > 1 && !this.spec.skip.has(dim) && this.budget >= rows.length) {
      this.budget -= rows.length;
      const groups = new Map<string, Bucket>();
      const suffix = this.spec.dims.slice(level + 1);
      for (const row of rows) {
        const key = tuple(suffix.map((name) => row.values[name]!));
        let group = groups.get(key);
        if (!group) {
          group = bucket(this.spec, row.values);
          groups.set(key, group);
        }
        merge(group, row);
      }
      this.stars++;
      node.star = this.build([...groups.values()], level + 1);
    }
    return node;
  }

  scan(
    required: Set<string>,
    filter: Filter | undefined,
    stats: QueryStats,
    emit: (read: Read, states: Map<string, State>) => void,
  ) {
    if (!this.records) return;
    const direct: Predicate[] = [];
    if (filter) conjuncts(filter, direct);
    const end = this.spec.dims.reduce((last, name, i) => (required.has(name) ? i + 1 : last), 0);
    const accept = (item: Bucket) => {
      stats.numStarTreeRecordsScanned++;
      const read = (name: string) => item.values[name]!;
      if (!filter || evaluate(filter, read)) emit(read, item.states);
    };
    const walk = (node: Node, level: number) => {
      stats.numStarTreeNodesVisited++;
      if (level === end) return accept(node.total);
      if (node.leaf) {
        for (const item of node.leaf) accept(item);
        return;
      }
      const name = this.spec.dims[level]!;
      if (!required.has(name) && node.star) {
        walk(node.star, level + 1);
        return;
      }
      const tests = direct.filter((p) => p.name === name);
      const point = tests.find((p) => p.op === '=' || p.op === 'IN' || p.op === 'IS NULL');
      if (point) {
        for (const v of new Set(point.op === 'IS NULL' ? [null] : point.values)) {
          const child = node.children!.get(v);
          if (child && tests.every((p) => matches(p, v))) walk(child, level + 1);
        }
      } else {
        for (const [value, child] of node.children!)
          if (tests.every((p) => matches(p, value))) walk(child, level + 1);
      }
    };
    walk(this.root!, 0);
  }
}
