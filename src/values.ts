import type { Atom, Cell, Column, DataType, Scalar } from './types.js';

export type ErrorCode =
  | 'CONFIG'
  | 'SCHEMA'
  | 'ROW'
  | 'SQL'
  | 'TABLE_EXISTS'
  | 'TABLE_NOT_FOUND'
  | 'KAFKA'
  | 'CLOSED'
  | 'STORAGE'
  | 'LIMIT';

export class PinotError extends Error {
  readonly code: ErrorCode;
  constructor(code: ErrorCode, message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'PinotError';
    this.code = code;
  }
}

export function check(condition: unknown, code: ErrorCode, message: string): asserts condition {
  if (!condition) throw new PinotError(code, message);
}

export function object(value: unknown): value is Record<string, unknown> {
  return (
    value !== null &&
    typeof value === 'object' &&
    !Array.isArray(value) &&
    (Object.getPrototypeOf(value) === Object.prototype || Object.getPrototypeOf(value) === null)
  );
}

export function numeric(type: DataType): boolean {
  return type === 'INT' || type === 'LONG' || type === 'FLOAT' || type === 'DOUBLE';
}

export function compare(a: Scalar, b: Scalar): number {
  if (a === b) return 0;
  if (a === null) return -1;
  if (b === null) return 1;
  if (a < b) return -1;
  if (a > b) return 1;
  return 0;
}

// Tuples keep string boundaries, nulls, arrays and exact 64-bit integers distinct.
export function tuple(values: readonly Cell[]): string {
  return JSON.stringify(values, (_, v: unknown) => (typeof v === 'bigint' ? { long: String(v) } : v));
}

export function copy(value: Cell): Cell {
  return Array.isArray(value) ? [...value] : value;
}

export function scalar(value: Cell): Scalar {
  check(!Array.isArray(value), 'SQL', 'Expected a single-valued column');
  return value;
}

export function parseJson(text: string): unknown {
  return JSON.parse(text, (_: string, value: unknown, context?: { source?: string }) => {
    if (
      typeof value === 'number' &&
      Number.isInteger(value) &&
      !Number.isSafeInteger(value) &&
      context?.source &&
      /^-?\d+$/.test(context.source)
    ) {
      return BigInt(context.source);
    }
    return value;
  });
}

export function stringify(value: unknown): string {
  return JSON.stringify(value, (_, v: unknown) => (typeof v === 'bigint' ? v.toString() : v));
}

export function atom(type: DataType, value: unknown, label: string, code: ErrorCode = 'ROW'): Atom {
  switch (type) {
    case 'STRING':
      if (typeof value === 'string') return value;
      break;
    case 'BOOLEAN':
      if (typeof value === 'boolean') return value;
      break;
    case 'TIMESTAMP':
      if (typeof value === 'string' && /^\d{4}-\d\d-\d\dT.*(?:Z|[+-]\d\d:\d\d)$/.test(value)) {
        const day = value.slice(0, 10);
        const parsed = Date.parse(value);
        if (Number.isFinite(parsed) && new Date(day).toISOString().startsWith(day)) return parsed;
      }
      if (typeof value === 'number' && Number.isSafeInteger(value)) return value;
      break;
    case 'LONG':
      if (
        typeof value === 'bigint' ||
        (typeof value === 'number' && Number.isSafeInteger(value)) ||
        (typeof value === 'string' && /^-?\d{1,19}$/.test(value))
      ) {
        const n = BigInt(value);
        if (BigInt.asIntN(64, n) === n) return n;
      }
      break;
    case 'INT':
      if (typeof value === 'number' && Number.isInteger(value) && value >= -2147483648 && value <= 2147483647)
        return value;
      break;
    case 'FLOAT':
    case 'DOUBLE':
      if (typeof value === 'number' && Number.isFinite(value)) {
        const n = type === 'FLOAT' ? Math.fround(value) : value;
        if (Number.isFinite(n)) return n;
      }
  }
  throw new PinotError(code, `Expected ${type} for ${label}`);
}

export function cell(column: Column, value: unknown, name: string): Cell {
  if (value === null || value === undefined) return null;
  if (column.singleValueField === false) {
    check(Array.isArray(value), 'ROW', `Expected an array for ${name}`);
    return Array.from(value, (v) => atom(column.dataType, v, name));
  }
  return atom(column.dataType, value, name);
}
