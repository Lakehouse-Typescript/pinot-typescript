// Dense word operations for candidate sets. Inverted lists stay sparse until a bitmap costs less.
export class Bitmap {
  private words = new Uint32Array(0);

  add(id: number) {
    const w = id >>> 5;
    if (this.words.length <= w) {
      const grown = new Uint32Array(Math.max(w + 1, this.words.length * 2));
      grown.set(this.words);
      this.words = grown;
    }
    this.words[w] = this.words[w]! | (1 << (id & 31));
  }

  remove(id: number) {
    const w = id >>> 5;
    if (w < this.words.length) this.words[w] = this.words[w]! & ~(1 << (id & 31));
  }

  has(id: number) {
    return ((this.words[id >>> 5] ?? 0) & (1 << (id & 31))) !== 0;
  }

  and(other: Bitmap) {
    for (let i = 0; i < this.words.length; i++) this.words[i] = this.words[i]! & (other.words[i] ?? 0);
    return this;
  }

  or(other: Bitmap) {
    if (this.words.length < other.words.length) {
      const grown = new Uint32Array(other.words.length);
      grown.set(this.words);
      this.words = grown;
    }
    for (let i = 0; i < other.words.length; i++) this.words[i] = this.words[i]! | other.words[i]!;
    return this;
  }

  minus(other: Bitmap) {
    const len = Math.min(this.words.length, other.words.length);
    for (let i = 0; i < len; i++) this.words[i] = this.words[i]! & ~other.words[i]!;
    return this;
  }

  *[Symbol.iterator]() {
    for (let i = 0; i < this.words.length; i++) {
      let word = this.words[i]!;
      while (word) {
        yield i * 32 + (31 - Math.clz32(word & -word));
        word &= word - 1;
      }
    }
  }
}

export class Posting {
  private sparse: number[] = [];
  private dense?: Bitmap;

  add(id: number) {
    if (this.dense) return this.dense.add(id);
    this.sparse.push(id);
    if (this.sparse.length > 32 && this.sparse.length * 32 > id) {
      this.dense = new Bitmap();
      for (const doc of this.sparse) this.dense.add(doc);
      this.sparse = [];
    }
  }

  unionInto(output: Bitmap) {
    if (this.dense) output.or(this.dense);
    else for (const doc of this.sparse) output.add(doc);
  }
}
