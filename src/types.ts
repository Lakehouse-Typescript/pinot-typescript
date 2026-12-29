export type DataType = 'STRING' | 'INT' | 'LONG' | 'FLOAT' | 'DOUBLE' | 'BOOLEAN' | 'TIMESTAMP';
export type Atom = string | number | bigint | boolean;
export type Scalar = Atom | null;
export type Cell = Scalar | Atom[];
export type Row = Record<string, Cell>;
export type InputRow = Readonly<Record<string, unknown>>;

export interface Column {
  dataType: DataType;
  singleValueField?: boolean;
  nullable?: boolean;
  defaultNullValue?: Scalar;
}

export type Strategy =
  'OVERWRITE' | 'FORCE_OVERWRITE' | 'IGNORE' | 'INCREMENT' | 'MIN' | 'MAX' | 'APPEND' | 'UNION';

export interface UpsertConfig {
  mode: 'FULL' | 'PARTIAL' | 'NONE';
  comparisonColumns?: readonly string[];
  deleteRecordColumn?: string;
  partialUpsertStrategies?: Readonly<Record<string, Strategy>>;
  defaultPartialUpsertStrategy?: Strategy;
}

export type AggregateFunction = 'COUNT' | 'SUM' | 'MIN' | 'MAX' | 'AVG' | 'DISTINCTCOUNT';

export interface StarTreeConfig {
  dimensionsSplitOrder: readonly string[];
  skipStarNodeCreationForDimensions?: readonly string[];
  functionColumnPairs?: readonly string[];
  aggregationConfigs?: readonly { aggregationFunction: string; columnName: string }[];
  maxLeafRecords?: number;
}

export interface IndexConfig {
  invertedIndexColumns?: readonly string[];
  rangeIndexColumns?: readonly string[];
  starTreeIndexConfigs?: readonly StarTreeConfig[];
}

export interface TableConfig {
  tableName: string;
  columns: Readonly<Record<string, DataType | Column>>;
  primaryKeyColumns?: readonly string[];
  timeColumnName?: string;
  upsertConfig?: UpsertConfig;
  tableIndexConfig?: IndexConfig;
  fieldConfigList?: readonly {
    name: string;
    indexes?: { inverted?: { disabled?: boolean }; range?: { disabled?: boolean } };
  }[];
  segmentRows?: number;
}

export interface PinotSchema {
  schemaName: string;
  dimensionFieldSpecs?: readonly (Column & { name: string })[];
  metricFieldSpecs?: readonly (Column & { name: string })[];
  dateTimeFieldSpecs?: readonly (Column & { name: string; format?: string; granularity?: string })[];
  primaryKeyColumns?: readonly string[];
}

export interface PinotTableSpec extends Omit<TableConfig, 'columns' | 'primaryKeyColumns'> {
  tableType?: 'REALTIME' | 'OFFLINE';
  segmentsConfig?: { timeColumnName?: string; schemaName?: string };
}

export interface WriteResult {
  inserted: number;
  updated: number;
  deleted: number;
  stale: number;
}

export interface QueryOptions {
  /** Select broker pagination and result metadata, or embedded SQL defaults. */
  profile?: 'embedded' | 'pinot';
  parameters?: readonly Scalar[];
  /** Force a forward scan for comparison or diagnostics. */
  useIndexes?: boolean;
  useStarTree?: boolean;
}

export interface QueryStats {
  totalDocs: number;
  numDocsScanned: number;
  numSegmentsQueried: number;
  numSegmentsPruned: number;
  numStarTreeRecordsScanned: number;
  numStarTreeBuildDocs: number;
  numStarTreeNodesVisited: number;
  indexesUsed: string[];
  timeUsedMs: number;
}

export interface QueryResult<T = Row> {
  rows: T[];
  columns: string[];
  columnTypes: string[];
  stats: QueryStats;
}
