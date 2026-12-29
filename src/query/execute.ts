import type { Table } from '../table.js';
import type { Cell, QueryOptions, QueryResult, QueryStats, Row } from '../types.js';
import { check, numeric, tuple } from '../values.js';
import { State, validateAggregate } from './aggregate.js';
import { bindFilter, evaluate, visit, type Read } from './filter.js';
import { Results } from './results.js';
import { label, type Aggregate, type Select, type SelectItem } from './sql.js';

interface Group {
  values: Row;
  states: Map<string, State>;
}

function bind(table: Table, query: Select, opts: QueryOptions) {
  const { schema } = table;
  if (query.where) bindFilter(query.where, schema);
  const items: SelectItem[] = [];
  for (const item of query.items) {
    if (item.name === '*') {
      check(item.alias === undefined, 'SQL', 'A wildcard cannot have an alias');
      for (const name of schema.names) items.push({ name });
    } else items.push(item);
  }
  const names = items.map((item) => item.alias ?? item.name);
  check(
    names.every((name) => name.length > 0) && new Set(names).size === names.length,
    'SQL',
    'Select unique column names or use aliases',
  );
  const aliases = new Map(names.map((name, i) => [name, items[i]!]));
  function resolve(ref: string | number) {
    if (typeof ref === 'string') return aliases.get(ref)?.name ?? ref;
    check(ref >= 1 && ref <= items.length, 'SQL', 'Position outside SELECT list');
    return items[ref - 1]!.name;
  }
  const group = query.group.map(resolve);
  for (const name of group) schema.single(name);
  const order = query.order.map((o) => ({
    ...o,
    name:
      typeof o.item === 'number' ? resolve(o.item) : o.item.aggregate ? o.item.name : resolve(o.item.name),
  }));
  const aggs = new Map<string, Aggregate>();
  function register(agg: Aggregate) {
    validateAggregate(agg, schema);
    aggs.set(label(agg), agg);
  }
  for (const item of items) if (item.aggregate) register(item.aggregate);
  for (const { item } of order) if (typeof item !== 'number' && item.aggregate) register(item.aggregate);
  for (const agg of query.havingAggregates) register(agg);
  const grouped = aggs.size > 0 || group.length > 0;
  function validate(name: string) {
    if (aggs.has(name)) return;
    schema.column(name);
    check(!grouped || group.includes(name), 'SQL', `Add ${name} to GROUP BY or aggregate it`);
  }
  for (const item of items) validate(item.name);
  for (const { name } of order) {
    validate(name);
    if (!aggs.has(name)) schema.single(name);
    check(
      !query.distinct || items.some((item) => item.name === name),
      'SQL',
      'DISTINCT requires sort columns in SELECT',
    );
  }
  if (query.having) {
    check(grouped, 'SQL', 'HAVING requires grouping or aggregation');
    visit(query.having, (p) => {
      p.name = resolve(p.name);
      validate(p.name);
      const agg = aggs.get(p.name);
      if (!agg) bindFilter(p, schema);
      else if (agg.fn === 'MIN' || agg.fn === 'MAX') {
        const source = { ...p, name: agg.name };
        bindFilter(source, schema);
        p.values = source.values;
      } else {
        check(p.op !== 'LIKE', 'SQL', 'LIKE requires a string');
        for (const value of p.values)
          check(
            value === null || typeof value === 'number' || typeof value === 'bigint',
            'SQL',
            'Expected a numeric HAVING value',
          );
      }
    });
  }
  const dimensions = new Set(group);
  if (query.where) visit(query.where, (p) => dimensions.add(p.name));
  const star =
    grouped && aggs.size && opts.useStarTree !== false && opts.useIndexes !== false
      ? table.specs.find((spec) => spec.covers(dimensions, aggs.keys()))
      : undefined;
  const columnTypes = items.map(({ name, aggregate: agg }) => {
    if (!agg) {
      const col = schema.column(name);
      return col.dataType + (col.singleValueField === false ? '_ARRAY' : '');
    }
    if (agg.fn === 'DISTINCTCOUNT') return 'INT';
    if (agg.fn === 'COUNT') return 'LONG';
    const input = schema.column(agg.name).dataType;
    if (
      opts.profile === 'pinot' &&
      (agg.fn === 'MIN' || agg.fn === 'MAX') &&
      numeric(input) &&
      input !== 'LONG'
    )
      return 'DOUBLE';
    if (agg.fn === 'SUM') return input === 'LONG' ? 'LONG' : 'DOUBLE';
    return agg.fn === 'AVG' ? 'DOUBLE' : input;
  });
  return { names, items, group, order, aggs, grouped, dimensions, star, columnTypes };
}

export function execute(table: Table, query: Select, options: QueryOptions): QueryResult {
  const start = performance.now();
  const { names, items, group, order, aggs, grouped, dimensions, star, columnTypes } = bind(
    table,
    query,
    options,
  );
  // The single-stage GroupByDataTableReducer applies LIMIT to the first groups.
  const offset = options.profile === 'pinot' && grouped ? 0 : query.offset;
  const stats: QueryStats = {
    totalDocs: table.count,
    numDocsScanned: 0,
    numSegmentsQueried: 0,
    numSegmentsPruned: 0,
    numStarTreeRecordsScanned: 0,
    numStarTreeBuildDocs: 0,
    numStarTreeNodesVisited: 0,
    indexesUsed: [],
    timeUsedMs: 0,
  };
  const indexes = new Set<string>();
  const groups = new Map<string, Group>();
  const result = new Results(items, order, query.distinct, query.limit ? offset + query.limit : 0);

  function getGroup(values: Cell[]) {
    const key = group.length ? tuple(values) : '';
    let entry = groups.get(key);
    if (!entry) {
      const states = new Map<string, State>();
      for (const [name, agg] of aggs) states.set(name, new State(agg));
      entry = { values: Object.fromEntries(group.map((name, i) => [name, values[i]!])), states };
      groups.set(key, entry);
    }
    return entry;
  }
  if (grouped && !group.length) getGroup([]);
  const collect = (read: Read, precomputed?: Map<string, State>) => {
    if (!grouped) return result.add(read);
    const entry = getGroup(group.map(read));
    for (const [name, state] of entry.states) {
      if (precomputed) state.merge(precomputed.get(name)!);
      else state.add(read);
    }
  };

  if (query.limit)
    for (const segment of table.segments) {
      if (!segment.visible) {
        stats.numSegmentsPruned++;
        continue;
      }
      stats.numSegmentsQueried++;
      if (star) {
        indexes.add(`star-tree:${table.specs.indexOf(star)}`);
        segment
          .tree(star, (n) => {
            stats.numStarTreeBuildDocs += n;
          })
          .scan(dimensions, query.where, stats, collect);
        continue;
      }
      const selection =
        query.where && options.useIndexes !== false
          ? segment.indexes.select(query.where, segment.live, indexes)?.and(segment.live)
          : undefined;
      const before = stats.numDocsScanned;
      for (const id of selection ?? segment.live) {
        stats.numDocsScanned++;
        const read = (name: string) => segment.value(id, name);
        if (!query.where || evaluate(query.where, read)) collect(read);
        if (!grouped && result.full) break;
      }
      if (before === stats.numDocsScanned) {
        stats.numSegmentsQueried--;
        stats.numSegmentsPruned++;
      }
      if (!grouped && result.full) break;
    }

  for (const { values, states } of groups.values()) {
    const read = (name: string) => (states.has(name) ? states.get(name)!.finish() : values[name]!);
    if (!query.having || evaluate(query.having, read)) result.add(read);
    if (result.full) break;
  }
  const rows = result.finish(names, offset);
  stats.timeUsedMs = performance.now() - start;
  stats.indexesUsed = [...indexes];
  return { rows, columns: names, columnTypes, stats };
}
