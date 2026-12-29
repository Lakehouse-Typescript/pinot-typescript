import type {
  Column,
  DataType,
  PinotSchema,
  PinotTableSpec,
  StarTreeConfig,
  Strategy,
  TableConfig,
} from './types.js';
import { atom, check, numeric, object } from './values.js';

export function fromPinot(schema: PinotSchema, table: PinotTableSpec): TableConfig {
  check(object(schema) && object(table), 'CONFIG', 'Expected a schema and a table config');
  check(
    (table.segmentsConfig?.schemaName ?? table.tableName) === schema.schemaName,
    'CONFIG',
    'Schema and table names must match',
  );
  for (const fields of [schema.dimensionFieldSpecs, schema.metricFieldSpecs, schema.dateTimeFieldSpecs]) {
    check(
      fields === undefined || (Array.isArray(fields) && fields.every(object)),
      'CONFIG',
      'Expected field specifications',
    );
  }
  const specs = [
    ...(schema.dimensionFieldSpecs ?? []),
    ...(schema.metricFieldSpecs ?? []),
    ...(schema.dateTimeFieldSpecs ?? []),
  ];
  for (const spec of specs) identifier(spec.name);
  check(new Set(specs.map((s) => s.name)).size === specs.length, 'CONFIG', 'Duplicate field name');
  return {
    tableName: table.tableName,
    columns: Object.fromEntries(specs.map(({ name, ...spec }) => [name, spec])),
    primaryKeyColumns: schema.primaryKeyColumns,
    timeColumnName: table.segmentsConfig?.timeColumnName ?? table.timeColumnName,
    upsertConfig: table.upsertConfig,
    tableIndexConfig: table.tableIndexConfig,
    fieldConfigList: table.fieldConfigList,
    segmentRows: table.segmentRows,
  };
}

const types = new Set<DataType>(['STRING', 'INT', 'LONG', 'TIMESTAMP', 'DOUBLE', 'FLOAT', 'BOOLEAN']);
const strategies = new Set<Strategy>([
  'OVERWRITE',
  'FORCE_OVERWRITE',
  'IGNORE',
  'INCREMENT',
  'MIN',
  'MAX',
  'APPEND',
  'UNION',
]);

function identifier(value: string) {
  check(
    typeof value === 'string' && /^[a-zA-Z_][\w$]*$/.test(value) && value !== '__proto__',
    'CONFIG',
    `Invalid name ${String(value)}`,
  );
}

export class Schema {
  readonly config: TableConfig;
  readonly columns = new Map<string, Column>();
  readonly names: string[];
  readonly primary: readonly string[];
  readonly versions: readonly string[];
  readonly inverted = new Set<string>();
  readonly ranges = new Set<string>();
  readonly trees: readonly StarTreeConfig[];
  readonly segmentRows: number;

  constructor(input: TableConfig) {
    check(object(input) && object(input.columns), 'CONFIG', 'Expected tableName and columns');
    const config = structuredClone(input);
    this.config = config;
    identifier(config.tableName);
    this.segmentRows = config.segmentRows ?? 50000;
    check(
      Number.isInteger(this.segmentRows) && this.segmentRows > 0 && this.segmentRows <= 10_000_000,
      'CONFIG',
      'segmentRows must be between 1 and 10000000',
    );
    for (const [name, spec] of Object.entries(config.columns)) {
      identifier(name);
      const col = typeof spec === 'string' ? { dataType: spec } : spec;
      check(object(col) && types.has(col.dataType), 'CONFIG', `Unknown type for ${name}`);
      for (const flag of [col.nullable, col.singleValueField])
        check(flag === undefined || typeof flag === 'boolean', 'CONFIG', `Invalid field option for ${name}`);
      if (col.defaultNullValue != null) {
        check(col.singleValueField !== false, 'CONFIG', 'Defaults require single-valued fields');
        col.defaultNullValue = atom(col.dataType, col.defaultNullValue, name, 'CONFIG');
      }
      this.columns.set(name, col);
    }
    this.names = [...this.columns.keys()];
    check(this.names.length > 0, 'CONFIG', 'Define at least one column');
    if (config.timeColumnName !== undefined) this.single(config.timeColumnName);
    this.primary = this.list(config.primaryKeyColumns ?? [], true);
    const upsert = config.upsertConfig;
    check(
      upsert === undefined || (object(upsert) && ['FULL', 'PARTIAL', 'NONE'].includes(upsert.mode)),
      'CONFIG',
      'Unknown upsert mode',
    );
    this.versions = [];
    if (upsert && upsert.mode !== 'NONE') {
      check(this.primary.length, 'CONFIG', 'Upsert requires primaryKeyColumns');
      this.versions = this.list(
        upsert.comparisonColumns ?? (config.timeColumnName ? [config.timeColumnName] : []),
        true,
      );
      check(this.versions.length, 'CONFIG', 'Upsert requires comparisonColumns or timeColumnName');
      for (const name of this.versions) {
        check(
          !this.primary.includes(name) && this.column(name).dataType !== 'BOOLEAN',
          'CONFIG',
          `Invalid comparison column ${name}`,
        );
      }
      if (this.versions.length > 1) {
        for (const name of this.versions) {
          const col = this.column(name);
          check(
            col.defaultNullValue == null && col.nullable !== false,
            'CONFIG',
            'Multiple comparison columns must accept null values',
          );
        }
      }
      const del = upsert.deleteRecordColumn;
      if (del !== undefined)
        check(
          this.single(del).dataType === 'BOOLEAN' &&
            this.column(del).defaultNullValue !== true &&
            !this.primary.includes(del),
          'CONFIG',
          'Use a separate BOOLEAN delete column',
        );
      if (upsert.partialUpsertStrategies !== undefined || upsert.defaultPartialUpsertStrategy !== undefined) {
        check(
          upsert.mode === 'PARTIAL' && object(upsert.partialUpsertStrategies ?? {}),
          'CONFIG',
          'Merge strategies require PARTIAL mode',
        );
        check(
          strategies.has(upsert.defaultPartialUpsertStrategy ?? 'OVERWRITE'),
          'CONFIG',
          'Unknown default strategy',
        );
        for (const name of Object.keys(upsert.partialUpsertStrategies ?? {})) {
          this.column(name);
          check(
            !this.primary.includes(name) && !this.versions.includes(name) && name !== del,
            'CONFIG',
            `Invalid strategy column ${name}`,
          );
        }
        for (const [name, col] of this.columns) {
          if (this.primary.includes(name) || this.versions.includes(name) || name === del) continue;
          const strategy = this.strategy(name);
          check(strategies.has(strategy), 'CONFIG', `Unknown strategy for ${name}`);
          if (strategy === 'INCREMENT')
            check(numeric(this.single(name).dataType), 'CONFIG', 'INCREMENT requires numeric values');
          if (strategy === 'MAX' || strategy === 'MIN') this.single(name);
          if (strategy === 'APPEND' || strategy === 'UNION')
            check(col.singleValueField === false, 'CONFIG', `${strategy} requires an array`);
        }
      }
    }
    const indexes = config.tableIndexConfig ?? {};
    check(
      object(indexes as unknown) && Array.isArray(config.fieldConfigList ?? []),
      'CONFIG',
      'Invalid index configuration',
    );
    for (const name of this.list(indexes.invertedIndexColumns ?? [])) this.inverted.add(name);
    for (const name of this.list(indexes.rangeIndexColumns ?? [], true)) this.ranges.add(name);
    for (const field of config.fieldConfigList ?? []) {
      check(
        object(field as unknown) && (field.indexes === undefined || object(field.indexes as unknown)),
        'CONFIG',
        'Expected a field index configuration',
      );
      this.column(field.name);
      for (const index of [field.indexes?.inverted, field.indexes?.range]) {
        check(
          index === undefined ||
            (object(index) && (index.disabled === undefined || typeof index.disabled === 'boolean')),
          'CONFIG',
          `Invalid index for ${field.name}`,
        );
      }
      if (field.indexes?.inverted && !field.indexes.inverted.disabled) this.inverted.add(field.name);
      if (field.indexes?.range && !field.indexes.range.disabled) {
        this.single(field.name);
        this.ranges.add(field.name);
      }
    }
    this.trees = indexes.starTreeIndexConfigs ?? [];
    check(Array.isArray(this.trees as unknown), 'CONFIG', 'Expected starTreeIndexConfigs array');
    for (const tree of this.trees) {
      check(
        object(tree as unknown) && this.list(tree.dimensionsSplitOrder, true).length,
        'CONFIG',
        'Define star-tree dimensions',
      );
      for (const skip of this.list(tree.skipStarNodeCreationForDimensions ?? []))
        check(tree.dimensionsSplitOrder.includes(skip), 'CONFIG', `Unknown star-tree dimension ${skip}`);
      const max = tree.maxLeafRecords ?? 10000;
      check(Number.isSafeInteger(max) && max > 0, 'CONFIG', 'Invalid maxLeafRecords');
    }
  }

  strategy(name: string): Strategy {
    const opts = this.config.upsertConfig!;
    const custom = opts.partialUpsertStrategies;
    return custom && Object.hasOwn(custom, name)
      ? custom[name]!
      : (opts.defaultPartialUpsertStrategy ?? 'OVERWRITE');
  }

  column(name: string): Column {
    const col = this.columns.get(name);
    check(col, 'SCHEMA', `Unknown column ${name}`);
    return col;
  }

  single(name: string): Column {
    const col = this.column(name);
    check(col.singleValueField !== false, 'SCHEMA', `Expected a single-valued column for ${name}`);
    return col;
  }

  private list(names: readonly string[], single = false): readonly string[] {
    check(
      Array.isArray(names) && new Set(names).size === names.length,
      'CONFIG',
      'Expected distinct column names',
    );
    for (const name of names) single ? this.single(name) : this.column(name);
    return names;
  }
}
