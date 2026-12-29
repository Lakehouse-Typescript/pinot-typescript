import type { Checkpoint } from './storage.js';
import { checkpointKey, type Table } from './table.js';
import type { InputRow, WriteResult } from './types.js';
import { atom, check, object, parseJson, PinotError } from './values.js';

export interface KafkaRecord {
  readonly topic: string;
  readonly partition: number;
  readonly offset: string | bigint | number;
  readonly key?: Uint8Array | string | null;
  readonly value: Uint8Array | string | null;
  readonly timestamp?: string | bigint | number;
  readonly headers?: unknown;
}

export interface IngestionOptions {
  /** Stable identity for this cluster and topic generation. */
  sourceId?: string;
  decode?: (record: KafkaRecord) => InputRow | null;
  tombstones?: 'skip' | 'delete' | 'error';
}

export interface IngestionResult extends WriteResult {
  duplicates: number;
  skipped: number;
  checkpoints: Checkpoint[];
}

const decoder = new TextDecoder('utf-8', { fatal: true });
function text(value: string | Uint8Array) {
  return typeof value === 'string' ? value : decoder.decode(value);
}

function decode(table: Table, record: KafkaRecord, options: IngestionOptions): InputRow | null {
  if (options.decode) return options.decode(record);
  if (record.value !== null) {
    const row = parseJson(text(record.value));
    check(object(row), 'KAFKA', 'Expected a JSON object');
    return row;
  }
  if (options.tombstones === 'skip') return null;
  check(options.tombstones === 'delete', 'KAFKA', 'Configure a tombstone policy for null messages');
  const { primary, versions, config } = table.schema;
  const del = config.upsertConfig?.deleteRecordColumn;
  check(
    primary.length === 1 && versions.length === 1 && del && record.key != null && record.timestamp != null,
    'KAFKA',
    'Tombstones need one primary key, one comparison column, deleteRecordColumn, key and timestamp',
  );
  const key = primary[0]!;
  const version = versions[0]!;
  const keyType = table.schema.column(key).dataType;
  const rawKey = text(record.key);
  const value = keyType === 'STRING' ? rawKey : parseJson(rawKey);
  const time = atom('LONG', record.timestamp, version, 'KAFKA') as bigint;
  check(time >= 0n, 'KAFKA', 'Expected a valid Kafka timestamp');
  return {
    [key]: value,
    [version]: table.schema.column(version).dataType === 'LONG' ? time : Number(time),
    [del]: true,
  };
}

export function ingest(
  table: Table,
  records: readonly KafkaRecord[],
  options: IngestionOptions,
): IngestionResult {
  check(Array.isArray(records as unknown), 'KAFKA', 'Expected a batch of records');
  const rows: InputRow[] = [];
  const sources: { key: string; location: string }[] = [];
  let duplicates = 0,
    skipped = 0;
  const progress = new Map<string, Checkpoint>();
  for (const record of records) {
    check(object(record), 'KAFKA', 'Expected a Kafka record');
    const { topic, partition } = record;
    const sourceId = options.sourceId ?? topic;
    check(
      typeof topic === 'string' &&
        topic.length > 0 &&
        typeof sourceId === 'string' &&
        sourceId.length > 0 &&
        Number.isInteger(partition) &&
        partition >= 0 &&
        partition <= 2147483647,
      'KAFKA',
      'Invalid topic or partition',
    );
    const offset = atom('LONG', record.offset, 'offset', 'KAFKA') as bigint;
    check(offset >= 0n && offset < 9223372036854775807n, 'KAFKA', 'Invalid Kafka offset');
    const key = checkpointKey(topic, partition, sourceId);
    const last = progress.get(key);
    check(!last || offset >= last.nextOffset - 1n, 'KAFKA', 'Records must be ordered within each partition');
    progress.set(key, { topic, partition, sourceId, nextOffset: offset + 1n });
    if ((last && offset < last.nextOffset) || offset < (table.offsets.get(key)?.nextOffset ?? 0n)) {
      duplicates++;
      continue;
    }
    const location = `${topic}[${partition}] offset ${offset}`;
    try {
      const row = decode(table, record, options);
      if (row === null) skipped++;
      else {
        check(object(row), 'KAFKA', 'Decoder must return an object or null');
        rows.push(row);
        sources.push({ key, location });
      }
    } catch (cause) {
      throw new PinotError(
        'KAFKA',
        `Decode failed at ${location}: ${cause instanceof Error ? cause.message : 'Invalid record'}`,
        { cause },
      );
    }
  }
  const checkpoints: Checkpoint[] = [];
  for (const [key, cp] of progress) {
    const prior = table.offsets.get(key);
    if (!prior || cp.nextOffset > prior.nextOffset) checkpoints.push(cp);
  }
  const result = table.write(rows, checkpoints, sources);
  // Report only offsets delivered in this batch, including replays after a failed broker commit.
  return { ...result, duplicates, skipped, checkpoints: Array.from(progress.values(), (cp) => ({ ...cp })) };
}
