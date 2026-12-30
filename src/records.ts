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

export interface AsyncIngestionOptions {
  sourceId?: string;
  decodeAsync: (record: KafkaRecord) => Promise<InputRow | null>;
  /** Maximum outstanding decoder calls. Results always apply in offset order. */
  decodeConcurrency?: number;
  signal?: AbortSignal;
  /** Check that this batch is still current after decoding. Throw to discard it. */
  beforeWrite?: () => void | Promise<void>;
}

export interface IngestionResult extends WriteResult {
  duplicates: number;
  skipped: number;
  checkpoints: Checkpoint[];
}

const decoder = new TextDecoder('utf-8', { fatal: true });
// A Kafka STRING key is opaque text. Its initial U+FEFF is part of the identity.
const keyDecoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
function text(value: string | Uint8Array, codec = decoder) {
  return typeof value === 'string' ? value : codec.decode(value);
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
  const rawKey = text(record.key, keyType === 'STRING' ? keyDecoder : decoder);
  const value = keyType === 'STRING' ? rawKey : parseJson(rawKey);
  const time = atom('LONG', record.timestamp, version, 'KAFKA') as bigint;
  check(time >= 0n, 'KAFKA', 'Expected a valid Kafka timestamp');
  return {
    [key]: value,
    [version]: table.schema.column(version).dataType === 'LONG' ? time : Number(time),
    [del]: true,
  };
}

interface Source {
  key: string;
  location: string;
}

function decodeError(source: Source, cause: unknown) {
  return new PinotError(
    'KAFKA',
    `Decode failed at ${source.location}: ${cause instanceof Error ? cause.message : 'Invalid record'}`,
    { cause },
  );
}

interface Partition {
  key: string;
  cursor: Checkpoint;
  floor: bigint;
}

class Batch {
  private readonly topics = new Map<string, Map<number, Partition>>();
  private readonly progress: Partition[] = [];
  private readonly rows: InputRow[] = [];
  private readonly sources: Source[] = [];
  private duplicates = 0;
  private skipped = 0;

  constructor(
    private readonly table: Table,
    private readonly sourceId?: string,
  ) {}

  accept(record: KafkaRecord): Source | undefined {
    check(object(record), 'KAFKA', 'Expected a Kafka record');
    const { topic, partition } = record;
    const sourceId = this.sourceId ?? topic;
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
    // Round-robin delivery revisits partitions. Compute each composite
    // key and committed watermark once per batch, even when replaying it.
    let partitions = this.topics.get(topic);
    if (!partitions) {
      partitions = new Map();
      this.topics.set(topic, partitions);
    }
    let state = partitions.get(partition);
    if (!state) {
      const key = checkpointKey(topic, partition, sourceId);
      const cursor = { topic, partition, sourceId, nextOffset: 0n };
      state = { key, cursor, floor: this.table.offsets.get(key)?.nextOffset ?? 0n };
      partitions.set(partition, state);
      this.progress.push(state);
    }
    const { key, cursor, floor } = state;
    const previous = cursor.nextOffset;
    const next = offset + 1n;
    check(next >= previous, 'KAFKA', 'Records must be ordered within each partition');
    cursor.nextOffset = next;
    if (offset < previous || offset < floor) {
      this.duplicates++;
      return;
    }
    const location = `${topic}[${partition}] offset ${offset}`;
    return { key, location };
  }

  add(row: InputRow | null, source: Source) {
    if (row === null) this.skipped++;
    else {
      check(object(row), 'KAFKA', 'Decoder must return an object or null');
      this.rows.push(row);
      this.sources.push(source);
    }
  }

  write(): IngestionResult {
    const checkpoints: Checkpoint[] = [];
    for (const { cursor, floor } of this.progress) {
      if (cursor.nextOffset > floor) checkpoints.push(cursor);
    }
    const result = this.table.write(this.rows, checkpoints, this.sources);
    // Report only offsets delivered in this batch, including replays after a failed broker commit.
    return {
      ...result,
      duplicates: this.duplicates,
      skipped: this.skipped,
      checkpoints: this.progress.map(({ cursor }) => ({ ...cursor })),
    };
  }
}

export function ingest(
  table: Table,
  records: readonly KafkaRecord[],
  options: IngestionOptions,
): IngestionResult {
  check(Array.isArray(records as unknown), 'KAFKA', 'Expected a batch of records');
  const batch = new Batch(table, options.sourceId);
  for (const record of records) {
    const source = batch.accept(record);
    if (!source) continue;
    try {
      batch.add(decode(table, record, options), source);
    } catch (cause) {
      throw decodeError(source, cause);
    }
  }
  return batch.write();
}

export async function ingestAsync(
  table: Table,
  records: readonly KafkaRecord[],
  options: AsyncIngestionOptions,
): Promise<IngestionResult> {
  check(Array.isArray(records as unknown), 'KAFKA', 'Expected a batch of records');
  const { decodeAsync, decodeConcurrency = 1, signal } = options;
  check(typeof decodeAsync === 'function', 'KAFKA', 'Provide decodeAsync for asynchronous ingestion');
  check(
    Number.isSafeInteger(decodeConcurrency) && decodeConcurrency > 0,
    'KAFKA',
    'Expected positive integer decodeConcurrency',
  );
  signal?.throwIfAborted();
  const batch = new Batch(table, options.sourceId);
  const pending: { record: KafkaRecord; source: Source; row?: InputRow | null }[] = [];
  for (const record of records) {
    const source = batch.accept(record);
    if (source) pending.push({ record, source });
  }

  // Drain started requests before releasing the table. Only the ordered pass publishes decoded rows.
  let next = 0;
  let failure: PinotError | undefined;
  async function worker() {
    while (!failure && !signal?.aborted && next < pending.length) {
      const job = pending[next++]!;
      try {
        job.row = await decodeAsync(job.record);
        check(job.row === null || object(job.row), 'KAFKA', 'Decoder must return an object or null');
      } catch (cause) {
        failure ??= decodeError(job.source, cause);
      }
    }
  }
  await Promise.all(Array.from({ length: Math.min(pending.length, decodeConcurrency) }, worker));
  if (failure) throw failure;
  signal?.throwIfAborted();
  if (options.beforeWrite) {
    await options.beforeWrite();
    signal?.throwIfAborted();
  }
  for (const job of pending) batch.add(job.row!, job.source);
  return batch.write();
}
