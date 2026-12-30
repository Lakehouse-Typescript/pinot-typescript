import { KafkaClient } from 'kafka-platform/client';
import { Kafka } from 'kafkajs';
import type { Pinot, TableConfig } from 'pinot-typescript';
import { runKafkaJS, runKafkaPlatform, type StreamOptions } from 'pinot-typescript/kafka';
import { openPinot } from 'pinot-typescript/node';

const db: Pinot = openPinot(':memory:');
const conf: TableConfig = { tableName: 'orders', columns: { cents: 'LONG' } };
db.createTable(conf);
const opts: StreamOptions = {
  table: 'orders',
  topic: 'events',
  groupId: 'report',
  signal: new AbortController().signal,
};
const brokers = ['localhost:9092'];
void runKafkaJS(db, new Kafka({ brokers }), opts);
void runKafkaPlatform(db, new KafkaClient({ brokers }), opts);
const cents: bigint | undefined = db.query<{ cents: bigint }>('SELECT cents FROM orders').rows[0]?.cents;
console.log(cents);
const decoding = {
  ...opts,
  decodeConcurrency: 4,
  async decodeAsync() {
    return { cents: 100n };
  },
};
void db.ingestKafkaAsync('orders', [], decoding);
void runKafkaJS(db, new Kafka({ brokers }), decoding);
void runKafkaPlatform(db, new KafkaClient({ brokers }), decoding);
