import type { Cell, Row, Scalar } from '../types.js';
import { compare, copy, scalar, tuple } from '../values.js';
import type { Read } from './filter.js';
import type { SelectItem } from './sql.js';

interface SortKey {
  name: string;
  desc: boolean;
  nullsFirst: boolean;
}

interface Entry {
  position: number;
  sort: Scalar[];
  values: Cell[];
}

// For ORDER BY with a finite page, retain the best offset + limit rows. A max
// heap puts the worst retained entry at the root. Position breaks ties stably.
export class Results {
  private readonly entries: Entry[] = [];
  private readonly distinct?: Set<string>;
  private readonly keys: SortKey[];
  private readonly items: SelectItem[];
  private readonly capacity: number;
  private position = 0;
  private heap = false;

  constructor(items: SelectItem[], keys: SortKey[], distinct: boolean, capacity: number) {
    this.items = items;
    this.keys = keys;
    this.capacity = capacity;
    if (distinct) this.distinct = new Set();
  }

  get full() {
    return !this.keys.length && this.entries.length >= this.capacity;
  }

  private compare(a: Entry, b: Entry) {
    for (let i = 0; i < this.keys.length; i++) {
      const key = this.keys[i]!;
      const x = a.sort[i]!,
        y = b.sort[i]!;
      if (x === y) continue;
      if (x === null || y === null) return (x === null) === key.nullsFirst ? -1 : 1;
      const cmp = compare(x, y);
      if (cmp) return key.desc ? -cmp : cmp;
    }
    return a.position - b.position;
  }

  private sink(i: number) {
    const a = this.entries;
    const entry = a[i]!;
    while (2 * i + 1 < a.length) {
      let child = 2 * i + 1;
      if (child + 1 < a.length && this.compare(a[child + 1]!, a[child]!) > 0) child++;
      if (this.compare(entry, a[child]!) >= 0) break;
      a[i] = a[child]!;
      i = child;
    }
    a[i] = entry;
  }

  add(read: Read) {
    if (!this.capacity || this.full) return;
    const entry: Entry = {
      position: this.position++,
      sort: this.keys.map((key) => scalar(read(key.name))),
      values: [],
    };
    const atCapacity = this.entries.length === this.capacity;
    if (atCapacity) {
      if (!this.heap) {
        for (let i = (this.entries.length >>> 1) - 1; i >= 0; i--) this.sink(i);
        this.heap = true;
      }
      if (this.compare(entry, this.entries[0]!) >= 0) return;
    }
    entry.values = this.items.map((item) => read(item.name));
    if (this.distinct) {
      const key = tuple(entry.values);
      if (this.distinct.has(key)) return;
      this.distinct.add(key);
    }
    if (atCapacity) {
      // DISTINCT sort keys are projected, so an evicted value can never
      // outrank any future retained entry.
      this.distinct?.delete(tuple(this.entries[0]!.values));
      this.entries[0] = entry;
      this.sink(0);
    } else this.entries.push(entry);
  }

  finish(names: string[], offset: number): Row[] {
    if (this.keys.length) this.entries.sort((a, b) => this.compare(a, b));
    return this.entries
      .slice(offset)
      .map((entry) => Object.fromEntries(names.map((name, i) => [name, copy(entry.values[i]!)])));
  }
}
