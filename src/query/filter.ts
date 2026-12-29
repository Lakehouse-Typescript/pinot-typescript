import type { Schema } from '../schema.js';
import type { Cell, Scalar } from '../types.js';
import { atom, check, compare } from '../values.js';

export type Read = (name: string) => Cell;
export type Operator =
  '=' | '!=' | '>' | '>=' | '<' | '<=' | 'BETWEEN' | 'IN' | 'IS NULL' | 'IS NOT NULL' | 'LIKE';
export interface Predicate {
  kind: 'predicate';
  name: string;
  op: Operator;
  values: Scalar[];
  members?: Set<Scalar>;
}

export type Filter =
  Predicate | { kind: 'and' | 'or'; left: Filter; right: Filter } | { kind: 'not'; child: Filter };
export type Truth = boolean | null;

export function visit(filter: Filter, cb: (p: Predicate) => void) {
  if (filter.kind === 'predicate') cb(filter);
  else if (filter.kind === 'not') visit(filter.child, cb);
  else {
    visit(filter.left, cb);
    visit(filter.right, cb);
  }
}

export function bindFilter(filter: Filter, schema: Schema) {
  visit(filter, (p) => {
    const col = schema.column(p.name);
    if (col.singleValueField === false)
      check(
        ['=', 'IN', 'IS NULL', 'IS NOT NULL'].includes(p.op),
        'SQL',
        'Use equality or IN with array columns',
      );
    if (p.op === 'LIKE') check(col.dataType === 'STRING', 'SQL', 'LIKE requires a string');
    p.values = p.values.map((v) => {
      if (v === null) return null;
      // Fractional bounds are useful on integer columns.
      if (col.dataType === 'INT' && typeof v === 'number' && Number.isFinite(v)) return v;
      if (col.dataType === 'LONG' && typeof v === 'number' && !Number.isInteger(v)) return v;
      return atom(col.dataType, v, p.name, 'SQL');
    });
    if (p.op === 'IN') p.members = new Set(p.values);
  });
}

function like(input: string, expression: string) {
  const text = Array.from(input);
  const pattern = Array.from(expression);
  let i = 0,
    j = 0,
    wild = -1,
    resume = 0;
  while (i < text.length) {
    if (pattern[j] === '%') {
      wild = j++;
      resume = i;
    } else if (pattern[j] === '_' || pattern[j] === text[i]) {
      i++;
      j++;
    } else if (wild >= 0) {
      j = wild + 1;
      i = ++resume;
    } else return false;
  }
  while (pattern[j] === '%') j++;
  return j === pattern.length;
}

export function matches(p: Predicate, cell: Cell): Truth {
  if (p.op === 'IS NULL') return cell === null;
  if (p.op === 'IS NOT NULL') return cell !== null;
  if (cell === null) return null;
  if (Array.isArray(cell)) {
    if (cell.some((value) => p.members?.has(value) ?? p.values.includes(value))) return true;
    return p.values.includes(null) ? null : false;
  }
  if (p.op === 'IN') {
    if (p.members) return p.members.has(cell) ? true : p.members.has(null) ? null : false;
    if (p.values.some((value) => value !== null && compare(cell, value) === 0)) return true;
    return p.values.includes(null) ? null : false;
  }
  const a = p.values[0]!;
  if (p.op === 'BETWEEN') {
    const b = p.values[1]!;
    if ((a !== null && compare(cell, a) < 0) || (b !== null && compare(cell, b) > 0)) return false;
    return a === null || b === null ? null : true;
  }
  if (a === null) return null;
  switch (p.op) {
    case '=':
      return compare(cell, a) === 0;
    case '!=':
      return compare(cell, a) !== 0;
    case '>':
      return compare(cell, a) > 0;
    case '>=':
      return compare(cell, a) >= 0;
    case '<':
      return compare(cell, a) < 0;
    case '<=':
      return compare(cell, a) <= 0;
    case 'LIKE':
      return like(String(cell), String(a));
  }
}

export function evaluate(filter: Filter, read: Read): Truth {
  switch (filter.kind) {
    case 'predicate':
      return matches(filter, read(filter.name));
    case 'not': {
      const v = evaluate(filter.child, read);
      return v === null ? null : !v;
    }
    case 'and': {
      const a = evaluate(filter.left, read);
      if (a === false) return false;
      const b = evaluate(filter.right, read);
      return b === false ? false : a === null ? null : b;
    }
    case 'or': {
      const a = evaluate(filter.left, read);
      if (a) return true;
      const b = evaluate(filter.right, read);
      return b ? true : a === null ? null : b;
    }
  }
}
