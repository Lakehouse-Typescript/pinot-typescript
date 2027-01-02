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
  private spare: Entry | undefined;

  constructor(items: SelectItem[], keys: SortKey[], distinct: boolean, capacity: number) {
    this.items = items;
    this.keys = keys;
    this.capacity = capacity;
    if (distinct) this.distinct = new Set();
  }

  get full() {
    return !this.keys.length && this.entries.length >= this.capacity;
  }

  private compareKey(key: SortKey, x: Scalar, y: Scalar) {
    if (x === y) return 0;
    if (x === null || y === null) return (x === null) === key.nullsFirst ? -1 : 1;
    return key.desc ? compare(y, x) : compare(x, y);
  }

  private compare(a: Entry, b: Entry) {
    for (let i = 0; i < this.keys.length; i++) {
      const cmp = this.compareKey(this.keys[i]!, a.sort[i]!, b.sort[i]!);
      if (cmp) return cmp;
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
    const atCapacity = this.entries.length === this.capacity;
    // Once the page is full, reuse rejected or evicted entries for later rows.
    const entry: Entry = this.spare ?? { position: 0, sort: [], values: [] };
    entry.position = this.position++;
    if (atCapacity && !this.heap) {
      for (let i = (this.entries.length >>> 1) - 1; i >= 0; i--) this.sink(i);
      this.heap = true;
    }
    if (atCapacity) this.spare = entry;
    // Stop reading keys once a row loses. A full tie loses on insertion order.
    let tied = atCapacity;
    for (let i = 0; i < this.keys.length; i++) {
      const key = this.keys[i]!;
      const value = scalar(read(key.name));
      entry.sort[i] = value;
      if (tied) {
        const cmp = this.compareKey(key, value, this.entries[0]!.sort[i]!);
        if (cmp > 0) return;
        tied = cmp === 0;
      }
    }
    if (tied) return;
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
      this.spare = this.entries[0];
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
