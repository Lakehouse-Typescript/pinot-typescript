import { Bitmap } from './indexes/bitmap.js';
import { InvertedIndex, RangeIndex, SecondaryIndexes } from './indexes/secondary.js';
import { StarTree, type StarSpec } from './indexes/star-tree.js';
import type { Schema } from './schema.js';
import type { Cell, Row } from './types.js';
import { scalar } from './values.js';

export class Segment {
  private readonly upsert: boolean;
  private readonly columns = new Map<string, Cell[]>();
  private readonly trees = new Map<StarSpec, StarTree>();
  readonly indexes = new SecondaryIndexes();
  readonly live = new Bitmap();
  size = 0;
  visible = 0;
  sealed = false;

  constructor(schema: Schema) {
    this.upsert = schema.versions.length > 0;
    for (const name of schema.names) this.columns.set(name, []);
    for (const name of schema.inverted) this.indexes.inverted.set(name, new InvertedIndex());
    for (const name of schema.ranges) this.indexes.ranges.set(name, new RangeIndex(this.columns.get(name)!));
  }

  append(row: Row, deleted: boolean) {
    const id = this.size++;
    for (const [name, values] of this.columns) values.push(row[name]!);
    if (!deleted) {
      this.live.add(id);
      this.visible++;
      for (const [name, index] of this.indexes.inverted) index.add(row[name]!, id);
      for (const index of this.indexes.ranges.values()) index.add(id);
      for (const tree of this.trees.values()) tree.add(id);
    }
    return id;
  }

  invalidate(id: number) {
    if (this.live.has(id)) {
      this.live.remove(id);
      this.visible--;
      for (const tree of this.trees.values()) tree.remove(id);
    }
  }

  value(id: number, name: string) {
    return this.columns.get(name)![id]!;
  }

  row(id: number) {
    const row: Row = {};
    for (const [name, values] of this.columns) row[name] = values[id]!;
    return row;
  }

  tree(spec: StarSpec, onBuild?: (rows: number) => void) {
    let index = this.trees.get(spec);
    if (!index) {
      onBuild?.(this.visible);
      index = new StarTree(spec, (id, name) => scalar(this.value(id, name)), this.upsert);
      for (const id of this.live) index.add(id);
      this.trees.set(spec, index);
    }
    index.refresh(onBuild);
    return index;
  }

  stats() {
    return {
      rows: this.size,
      visible: this.visible,
      sealed: this.sealed,
      starTrees: [...this.trees.values()].map((t) => ({
        records: t.records,
        nodes: t.nodes,
        starNodes: t.stars,
      })),
    };
  }
}
