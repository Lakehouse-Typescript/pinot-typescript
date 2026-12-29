import { once } from 'node:events';
import { KafkaClient } from 'kafka-platform/client';
import { runKafkaPlatform } from 'pinot-typescript/kafka';
import { openPinot } from 'pinot-typescript/node';
import { createPinotServer } from 'pinot-typescript/server';
import orders from './orders.json' with { type: 'json' };

const db = openPinot(process.env.PINOT_PATH ?? 'orders.db');
const kafka = new KafkaClient({
  brokers: (process.env.KAFKA_BROKERS ?? '127.0.0.1:9092').split(','),
});
const server = createPinotServer(db);
const control = new AbortController();
process.once('SIGINT', () => control.abort());
process.once('SIGTERM', () => control.abort());
try {
  if (!db.listTables().includes('orders')) db.createTable(orders);
  server.listen(Number(process.env.PORT ?? 8099), '127.0.0.1');
  await once(server, 'listening');
  console.log(`Listening at http://127.0.0.1:${server.address().port}`);
  await runKafkaPlatform(db, kafka, {
    table: 'orders',
    topic: process.env.KAFKA_TOPIC ?? 'orders',
    groupId: process.env.KAFKA_GROUP_ID ?? 'pinot-orders',
    signal: control.signal,
  });
} finally {
  if (server.listening) {
    server.close();
    await once(server, 'close');
  }
  db.close();
  await kafka.disconnectAsync();
}
