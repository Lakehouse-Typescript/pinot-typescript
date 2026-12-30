import type { Pinot } from './database.js';
import type { AsyncIngestionOptions, IngestionOptions, IngestionResult, KafkaRecord } from './records.js';
import { check } from './values.js';

export interface StreamOptions extends IngestionOptions {
  table: string;
  topic: string;
  groupId: string;
  fromBeginning?: boolean;
  signal: AbortSignal;
  decodeAsync?: AsyncIngestionOptions['decodeAsync'];
  decodeConcurrency?: number;
  onBatch?: (result: IngestionResult) => void | Promise<void>;
}

type Offset<T> = { topic: string; partition: number; offset: T };

export interface PlatformClient {
  consumer(config: {
    groupId: string;
    autoOffsetReset: 'earliest' | 'latest';
    enableAutoCommit: false;
    isolationLevel: 'read_committed';
  }): {
    subscribe(topics: string[]): void | Promise<void>;
    poll(options: { signal: AbortSignal }): Promise<readonly KafkaRecord[]>;
    commit(offsets: Offset<bigint>[]): Promise<void>;
    close(): Promise<void>;
  };
}

interface BatchContext {
  batch: {
    topic: string;
    partition: number;
    messages: readonly (Omit<KafkaRecord, 'topic' | 'partition'> & { offset: string })[];
  };
  heartbeat(): Promise<void>;
  resolveOffset(offset: string): void;
  isRunning(): boolean;
  isStale(): boolean;
}

export interface KafkaJSClient {
  consumer(config: { groupId: string; readUncommitted: false }): {
    connect(): Promise<void>;
    subscribe(config: { topics: string[]; fromBeginning: boolean }): Promise<void>;
    run(config: {
      autoCommit: false;
      eachBatchAutoResolve: false;
      eachBatch: (context: BatchContext) => Promise<void>;
    }): Promise<void>;
    on(
      event: 'consumer.crash',
      listener: (event: { payload: { error: Error; restart?: boolean } }) => void,
    ): () => void;
    commitOffsets(offsets: Offset<string>[]): Promise<void>;
    disconnect(): Promise<void>;
  };
}

function validate(db: Pinot, options: StreamOptions) {
  check(options.signal && options.topic && options.groupId, 'KAFKA', 'Specify topic, groupId and signal');
  check(!(options.decode && options.decodeAsync), 'KAFKA', 'Choose either decode or decodeAsync');
  if (options.decodeConcurrency !== undefined) {
    check(
      options.decodeAsync && Number.isSafeInteger(options.decodeConcurrency) && options.decodeConcurrency > 0,
      'KAFKA',
      'Set decodeAsync and a positive integer decodeConcurrency',
    );
  }
  db.checkpoints(options.table);
}

/** Runs until aborted or a batch fails. The caller owns the client connection. */
export async function runKafkaPlatform(db: Pinot, client: PlatformClient, options: StreamOptions) {
  validate(db, options);
  const { signal, topic, table, groupId } = options;
  if (signal.aborted) return;
  const consumer = client.consumer({
    groupId,
    autoOffsetReset: options.fromBeginning === false ? 'latest' : 'earliest',
    enableAutoCommit: false,
    isolationLevel: 'read_committed',
  });
  try {
    await consumer.subscribe([topic]);
    while (!signal.aborted) {
      let records: readonly KafkaRecord[];
      try {
        records = await consumer.poll({ signal });
      } catch (error) {
        if (signal.aborted && (error === signal.reason || (error as Error)?.name === 'AbortError')) break;
        throw error;
      }
      if (!records.length || signal.aborted) continue;
      check(
        records.every((r) => r.topic === topic),
        'KAFKA',
        'Unexpected topic in poll',
      );
      let result: IngestionResult;
      if (options.decodeAsync) {
        try {
          result = await db.ingestKafkaAsync(table, records, {
            ...options,
            decodeAsync: options.decodeAsync,
          });
        } catch (error) {
          if (signal.aborted && error === signal.reason) break;
          throw error;
        }
      } else result = db.ingestKafka(table, records, options);
      await consumer.commit(
        result.checkpoints.map((cp) => ({ topic, partition: cp.partition, offset: cp.nextOffset })),
      );
      await options.onBatch?.(result);
    }
  } finally {
    await consumer.close();
  }
}

/** Explicit batch commits ensure KafkaJS only advances after the table write succeeds. */
export async function runKafkaJS(db: Pinot, client: KafkaJSClient, options: StreamOptions) {
  validate(db, options);
  const { signal, topic, table, groupId } = options;
  if (signal.aborted) return;
  const consumer = client.consumer({ groupId, readUncommitted: false });
  let finish!: () => void;
  const done = new Promise<void>((resolve) => {
    finish = resolve;
  });
  const stale = new Error('Batch is no longer current');
  let failure: unknown;
  let stopped = false;
  const stop = () => {
    stopped = true;
    finish();
  };
  const fail = (error: unknown) => {
    failure = error;
    stop();
  };
  signal.addEventListener('abort', stop, { once: true });
  const remove = consumer.on('consumer.crash', ({ payload }) => {
    if (!payload.restart) fail(payload.error);
  });
  try {
    await consumer.connect();
    if (stopped) return;
    await consumer.subscribe({ topics: [topic], fromBeginning: options.fromBeginning ?? true });
    if (stopped) return;
    await consumer.run({
      autoCommit: false,
      eachBatchAutoResolve: false,
      async eachBatch({ batch, heartbeat, isRunning, isStale, resolveOffset }) {
        if (stopped || !isRunning() || isStale() || !batch.messages.length) return;
        try {
          check(batch.topic === topic, 'KAFKA', 'Unexpected topic in batch');
          const { partition } = batch;
          const records = batch.messages.map((message) => ({ ...message, topic, partition }));
          let result: IngestionResult;
          if (options.decodeAsync) {
            result = await db.ingestKafkaAsync(table, records, {
              ...options,
              decodeAsync: options.decodeAsync,
              async beforeWrite() {
                if (stopped || !isRunning() || isStale()) throw stale;
                await heartbeat();
                if (stopped || !isRunning() || isStale()) throw stale;
              },
            });
          } else {
            result = db.ingestKafka(table, records, options);
            await heartbeat();
          }
          if (stopped || !isRunning() || isStale()) return;
          await consumer.commitOffsets(
            result.checkpoints.map((cp) => ({ topic, partition, offset: String(cp.nextOffset) })),
          );
          resolveOffset(batch.messages.at(-1)!.offset);
          await options.onBatch?.(result);
        } catch (error) {
          if (error === stale || (signal.aborted && error === signal.reason)) return;
          // Surface failures to the owner of the run loop. Leaving this offset
          // unresolved allows a fresh consumer to replay the same batch.
          fail(error);
        }
      },
    });
    await done;
    if (failure !== undefined) throw failure;
  } finally {
    signal.removeEventListener('abort', stop);
    remove();
    await consumer.disconnect();
  }
}
