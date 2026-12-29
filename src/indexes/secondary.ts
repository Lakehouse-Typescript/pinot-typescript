import type { Filter, Predicate } from '../query/filter.js';
import type { Atom, Cell, Scalar } from '../types.js';
import { compare } from '../values.js';
import { Bitmap, Posting } from './bitmap.js';

export class InvertedIndex {
  private readonly postings = new Map<Scalar, Posting>();

  add(value: Cell, id: number) {
    if (Array.isArray(value)) {
      for (const atom of new Set(value)) this.post(atom, id);
    } else this.post(value, id);
  }

  private post(value: Scalar, id: number) {
    let posting = this.postings.get(value);
    if (!posting) {
      posting = new Posting();
      this.postings.set(value, posting);
    }
    posting.add(id);
  }

  lookup(p: Predicate, live: Bitmap) {
    const out = new Bitmap();
    if (p.op === 'IS NULL' || p.op === 'IS NOT NULL' || p.op === '!=')
      this.postings.get(null)?.unionInto(out);
    if (p.op === 'IS NULL') return out;
    if (p.op === 'IS NOT NULL') return new Bitmap().or(live).minus(out);
    if (p.op === '!=' && p.values[0] === null) return new Bitmap();
    if (p.op !== '=' && p.op !== 'IN' && p.op !== '!=') return undefined;
    for (const v of p.values) if (v !== null) this.postings.get(v)?.unionInto(out);
    return p.op === '!=' ? new Bitmap().or(live).minus(out) : out;
  }
}

// Each run holds document ids sorted by the forward column. Binary search finds both
// range boundaries. Equal sized runs merge so appends keep logarithmically many runs.
export class RangeIndex {
  private readonly runs: number[][] = [];
  private readonly column: Cell[];
  constructor(column: Cell[]) {
    this.column = column;
  }

  add(id: number) {
    if (this.column[id] === null) return;
    let run = [id];
    while (this.runs.at(-1)?.length === run.length) {
      const other = this.runs.pop()!;
      const next: number[] = [];
      let i = 0,
        j = 0;
      while (i < other.length || j < run.length) {
        if (
          j === run.length ||
          (i < other.length && compare(this.value(other[i]!), this.value(run[j]!)) <= 0)
        )
          next.push(other[i++]!);
        else next.push(run[j++]!);
      }
      run = next;
    }
    this.runs.push(run);
  }

  private value(id: number): Atom {
    return this.column[id] as Atom;
  }

  private bound(run: number[], value: Atom, after: boolean) {
    let lo = 0,
      hi = run.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      const c = compare(this.value(run[mid]!), value);
      if (c < 0 || (after && c === 0)) lo = mid + 1;
      else hi = mid;
    }
    return lo;
  }

  lookup(p: Predicate) {
    if (!['=', '>', '>=', '<', '<=', 'BETWEEN'].includes(p.op)) return undefined;
    const out = new Bitmap();
    if (p.values.includes(null)) return out;
    const value = p.values[0]!;
    for (const run of this.runs) {
      const start = p.op === '<' || p.op === '<=' ? 0 : this.bound(run, value, p.op === '>');
      const end =
        p.op === '>' || p.op === '>=' ? run.length : this.bound(run, p.values[1] ?? value, p.op !== '<');
      for (let i = start; i < end; i++) out.add(run[i]!);
    }
    return out;
  }
}

export class SecondaryIndexes {
  readonly inverted = new Map<string, InvertedIndex>();
  readonly ranges = new Map<string, RangeIndex>();

  // An unindexed OR branch makes every live row a candidate. An indexed AND
  // branch still limits the scan. Residual predicates preserve SQL null semantics.
  select(filter: Filter, live: Bitmap, used: Set<string>): Bitmap | undefined {
    if (filter.kind === 'not') return undefined;
    if (filter.kind === 'predicate') {
      const inverted = this.inverted.get(filter.name)?.lookup(filter, live);
      if (inverted) {
        used.add(`inverted:${filter.name}`);
        return inverted;
      }
      const range = this.ranges.get(filter.name)?.lookup(filter);
      if (range) used.add(`range:${filter.name}`);
      return range;
    }
    const local = new Set<string>();
    const left = this.select(filter.left, live, local);
    const right = this.select(filter.right, live, local);
    if (filter.kind === 'or' && (!left || !right)) return undefined;
    for (const name of local) used.add(name);
    if (!left || !right) return left ?? right;
    return filter.kind === 'and' ? left.and(right) : left.or(right);
  }
}
