import type { AggregateFunction, Scalar } from '../types.js';
import { check, PinotError } from '../values.js';
import type { Filter, Operator } from './filter.js';

export interface Aggregate {
  fn: AggregateFunction;
  name: string;
}
export interface SelectItem {
  name: string;
  aggregate?: Aggregate;
  alias?: string;
}
export interface Order {
  item: SelectItem | number;
  desc: boolean;
  nullsFirst: boolean;
}
export interface Select {
  table: string;
  distinct: boolean;
  items: SelectItem[];
  where?: Filter;
  group: (string | number)[];
  having?: Filter;
  havingAggregates: Aggregate[];
  order: Order[];
  limit: number;
  offset: number;
}

export function label(agg: Aggregate) {
  return `${agg.fn.toLowerCase()}(${agg.name})`;
}

type Token = { kind: 'word' | 'quoted' | 'string' | 'number' | 'punct' | 'end'; text: string; pos: number };

function tokenize(sql: string): Token[] {
  check(typeof sql === 'string' && sql.length <= 1_000_000, 'SQL', 'Expected SQL up to 1 MB');
  const tokens: Token[] = [];
  const re =
    /\s+|--[^\n]*|\/\*[\s\S]*?\*\/|'(?:''|[^'])*'|"(?:""|[^"])*"|`(?:``|[^`])*`|[a-zA-Z_][\w$]*|(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?|<>|!=|<=|>=|[=<>*?,;()+-]/gy;
  let pos = 0;
  while (pos < sql.length) {
    const match = re.exec(sql);
    check(match, 'SQL', `Unexpected token at character ${pos + 1}`);
    const raw = match[0];
    const c = raw[0]!;
    if (c === "'" || c === '"' || c === '`') {
      tokens.push({
        kind: c === "'" ? 'string' : 'quoted',
        text: raw.slice(1, -1).replaceAll(c + c, c),
        pos,
      });
    } else if (!/^\s|^--|^\/\*/.test(raw)) {
      tokens.push({
        kind: /[A-Za-z_]/.test(c) ? 'word' : /[.\d]/.test(c) ? 'number' : 'punct',
        text: raw,
        pos,
      });
    }
    pos = re.lastIndex;
  }
  tokens.push({ kind: 'end', text: '', pos });
  return tokens;
}

class Parser {
  private readonly tokens: Token[];
  private readonly params: readonly Scalar[];
  private index = 0;
  private param = 0;
  private predicates = 0;
  private havingAggregates: Aggregate[] = [];

  constructor(sql: string, params: readonly Scalar[]) {
    this.tokens = tokenize(sql);
    this.params = params;
  }

  private get token() {
    return this.tokens[this.index]!;
  }
  private get keyword() {
    const { kind, text } = this.token;
    return kind === 'word' || kind === 'punct' ? text.toUpperCase() : '';
  }
  private take(text: string) {
    if (this.keyword !== text) return false;
    this.index++;
    return true;
  }
  private expect(text: string) {
    if (!this.take(text)) this.fail(text);
  }
  private fail(expected: string): never {
    throw new PinotError('SQL', `Expected ${expected} at character ${this.token.pos + 1}`);
  }
  private id() {
    const t = this.token;
    if (t.kind !== 'word' && t.kind !== 'quoted') this.fail('identifier');
    this.index++;
    return t.text;
  }
  private list<T>(parse: () => T) {
    const items: T[] = [];
    do items.push(parse());
    while (this.take(','));
    return items;
  }
  private literal(): Scalar {
    if (this.take('?')) {
      const v = this.params[this.param++];
      check(
        v === null ||
          ['string', 'boolean', 'bigint'].includes(typeof v) ||
          (typeof v === 'number' && Number.isFinite(v)),
        'SQL',
        `Missing or invalid parameter ${this.param}`,
      );
      return v!;
    }
    if (this.take('NULL')) return null;
    if (this.take('TRUE')) return true;
    if (this.take('FALSE')) return false;
    if (this.token.kind === 'string') return this.tokens[this.index++]!.text;
    const minus = this.take('-');
    if (!minus) this.take('+');
    const t = this.token;
    if (t.kind !== 'number') this.fail('literal');
    this.index++;
    const text = (minus ? '-' : '') + t.text;
    const n = Number(text);
    if (!Number.isSafeInteger(n) && /^-?\d+$/.test(text)) {
      check(text.length <= 21, 'SQL', 'Integer literal is too large');
      return BigInt(text);
    }
    check(Number.isFinite(n), 'SQL', 'Number is out of range');
    return n;
  }
  private uint() {
    const n = this.literal();
    check(typeof n === 'number' && Number.isSafeInteger(n) && n >= 0, 'SQL', 'Expected nonnegative integer');
    return n;
  }
  private item(): SelectItem {
    if (this.take('*')) return { name: '*' };
    const name = this.id();
    if (!this.take('(')) return { name };
    let fn = name.toUpperCase();
    if (fn === 'COUNT' && this.take('DISTINCT')) fn = 'DISTINCTCOUNT';
    check(
      ['COUNT', 'SUM', 'MIN', 'MAX', 'AVG', 'DISTINCTCOUNT'].includes(fn),
      'SQL',
      `Unknown function ${name}`,
    );
    const column = this.take('*') ? '*' : this.id();
    this.expect(')');
    check(column !== '*' || fn === 'COUNT', 'SQL', 'Use * with COUNT');
    const aggregate = { fn: fn as AggregateFunction, name: column };
    return { name: label(aggregate), aggregate };
  }
  private predicate(having: boolean, depth: number): Filter {
    check(depth <= 64 && ++this.predicates <= 512, 'SQL', 'Filter is too complex');
    if (this.take('NOT')) return { kind: 'not', child: this.predicate(having, depth + 1) };
    if (this.take('(')) {
      const filter = this.condition(having, depth + 1);
      this.expect(')');
      return filter;
    }
    const item = having ? this.item() : { name: this.id() };
    if (item.aggregate) this.havingAggregates.push(item.aggregate);
    const name = item.name;
    let op: Operator;
    let values: Scalar[] = [];
    const negate = this.take('NOT');
    if (this.take('BETWEEN')) {
      op = 'BETWEEN';
      values.push(this.literal());
      this.expect('AND');
      values.push(this.literal());
    } else if (this.take('IN')) {
      op = 'IN';
      this.expect('(');
      values = this.list(() => this.literal());
      this.expect(')');
    } else if (this.take('LIKE')) {
      op = 'LIKE';
      values.push(this.literal());
    } else if (negate) this.fail('IN, BETWEEN or LIKE');
    else if (this.take('IS')) {
      op = this.take('NOT') ? 'IS NOT NULL' : 'IS NULL';
      this.expect('NULL');
    } else {
      if (!['=', '<>', '!=', '>', '>=', '<', '<='].includes(this.keyword)) this.fail('comparison');
      op = this.keyword === '<>' ? '!=' : (this.keyword as Operator);
      this.index++;
      values.push(this.literal());
    }
    const p: Filter = { kind: 'predicate', name, op, values };
    return negate ? { kind: 'not', child: p } : p;
  }
  private condition(having: boolean, depth = 0): Filter {
    const conjunction = () => {
      let node = this.predicate(having, depth);
      while (this.take('AND')) node = { kind: 'and', left: node, right: this.predicate(having, depth) };
      return node;
    };
    let node = conjunction();
    while (this.take('OR')) node = { kind: 'or', left: node, right: conjunction() };
    return node;
  }
  parse(defaultLimit: number): Select {
    this.expect('SELECT');
    const distinct = this.take('DISTINCT');
    const items = this.list(() => {
      const item = this.item();
      if (
        this.take('AS') ||
        this.token.kind === 'quoted' ||
        (this.token.kind === 'word' && this.keyword !== 'FROM')
      )
        item.alias = this.id();
      return item;
    });
    this.expect('FROM');
    const query: Select = {
      table: this.id(),
      distinct,
      items,
      group: [],
      havingAggregates: this.havingAggregates,
      order: [],
      offset: 0,
      limit: defaultLimit,
    };
    if (this.take('WHERE')) query.where = this.condition(false);
    if (this.take('GROUP')) {
      this.expect('BY');
      query.group = this.list(() => (this.token.kind === 'number' ? this.uint() : this.id()));
    }
    if (this.take('HAVING')) query.having = this.condition(true);
    if (this.take('ORDER')) {
      this.expect('BY');
      query.order = this.list(() => {
        const item = this.token.kind === 'number' ? this.uint() : this.item();
        const desc = this.take('DESC');
        if (!desc) this.take('ASC');
        let nullsFirst = desc;
        if (this.take('NULLS')) {
          nullsFirst = this.take('FIRST');
          if (!nullsFirst) this.expect('LAST');
        }
        return { item, desc, nullsFirst };
      });
    }
    if (this.take('LIMIT')) {
      query.limit = this.uint();
      if (this.take(',')) {
        query.offset = query.limit;
        query.limit = this.uint();
      } else if (this.take('OFFSET')) query.offset = this.uint();
    } else if (this.take('OFFSET')) query.offset = this.uint();
    this.take(';');
    if (this.token.kind !== 'end') this.fail('end of query');
    check(this.params.length === this.param, 'SQL', 'Unexpected extra parameters');
    return query;
  }
}

export function parse(
  sql: string,
  params: readonly Scalar[] = [],
  defaultLimit = Number.MAX_SAFE_INTEGER,
): Select {
  return new Parser(sql, params).parse(defaultLimit);
}
