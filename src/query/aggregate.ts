import type { Schema } from '../schema.js';
import type { Atom, Scalar } from '../types.js';
import { check, compare, numeric, scalar } from '../values.js';
import type { Read } from './filter.js';
import type { Aggregate } from './sql.js';

export function validateAggregate(agg: Aggregate, schema: Schema) {
  if (agg.name === '*') {
    check(agg.fn === 'COUNT', 'SQL', 'Only COUNT accepts *');
    return;
  }
  const col = schema.single(agg.name);
  if (agg.fn === 'AVG' || agg.fn === 'SUM')
    check(numeric(col.dataType), 'SQL', `${agg.fn} requires numeric input`);
}

export class State {
  readonly agg: Aggregate;
  private value: Scalar = null;
  private count = 0;
  private correction = 0;
  private readonly distinct?: Set<Atom>;

  constructor(agg: Aggregate) {
    this.agg = agg;
    if (agg.fn === 'DISTINCTCOUNT') this.distinct = new Set();
  }

  private fold(v: Atom) {
    switch (this.agg.fn) {
      case 'MAX':
        if (this.value === null || compare(v, this.value) > 0) this.value = v;
        break;
      case 'MIN':
        if (this.value === null || compare(v, this.value) < 0) this.value = v;
        break;
      case 'AVG':
      case 'SUM':
        if (typeof v === 'bigint') this.value = ((this.value as bigint) ?? 0n) + v;
        else {
          // Preserve low-order terms when the same inputs are grouped into
          // different star paths or divided across segment boundaries.
          const a = Number(this.value);
          const b = Number(v);
          const sum = a + b;
          this.correction += Math.abs(a) >= Math.abs(b) ? a - sum + b : b - sum + a;
          this.value = sum;
        }
        break;
      case 'DISTINCTCOUNT':
        this.distinct!.add(v);
        break;
    }
  }

  add(read: Read) {
    const v = this.agg.name === '*' ? 1 : scalar(read(this.agg.name));
    if (v === null) return;
    this.count++;
    this.fold(v);
  }

  merge(other: State) {
    this.count += other.count;
    if (other.value !== null) this.fold(other.value);
    if (other.correction) this.fold(other.correction);
    if (other.distinct) for (const value of other.distinct) this.distinct!.add(value);
  }

  finish(): Scalar {
    switch (this.agg.fn) {
      case 'COUNT':
        return this.count;
      case 'DISTINCTCOUNT':
        return this.distinct!.size;
      case 'SUM':
      case 'AVG': {
        if (!this.count) return null;
        if (this.agg.fn === 'SUM' && typeof this.value === 'bigint') return this.value;
        const sum = Number(this.value) + this.correction;
        check(Number.isFinite(sum), 'SQL', 'Aggregate overflow');
        return this.agg.fn === 'AVG' ? sum / this.count : sum;
      }
      default:
        return this.value;
    }
  }
}
