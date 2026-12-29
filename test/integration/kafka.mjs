import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaClient } from 'kafka-platform/client';
import { Kafka, logLevel } from 'kafkajs';
import { runKafkaJS, runKafkaPlatform } from 'pinot-typescript/kafka';
import { openPinot } from 'pinot-typescript/node';

const brokers = process.env.KAFKA_BROKERS?.split(',') ?? ['127.0.0.1:9092'];
const kafka = new Kafka({
  brokers,
  clientId: 'pinot-typescript-test',
  logLevel: logLevel.ERROR,
  retry: { retries: 3 },
});

for (const run of [runKafkaPlatform, runKafkaJS]) {
  test(`${run.name} commits two partitions and replays into a reopened database`, {
    timeout: 60000,
  }, async () => {
    const topic = `pinot_${randomUUID().replaceAll('-', '')}`;
    const admin = kafka.admin();
    const producer = kafka.producer({ allowAutoTopicCreation: false });
    const client = new KafkaClient({ brokers, clientId: topic });
    const dir = mkdtempSync(join(tmpdir(), 'pinot-kafka-'));
    const file = join(dir, 'orders.db');
    let db = openPinot(file);
    let created = false;
    try {
      await admin.connect();
      created = await admin.createTopics({
        waitForLeaders: true,
        topics: [{ topic, numPartitions: 2, replicationFactor: 1 }],
      });
      assert.equal(created, true);
      await producer.connect();
      await producer.send({
        topic,
        messages: [0, 1].flatMap((partition) =>
          [1, 3, 2].map((version) => ({
            key: String(partition),
            partition,
            value: JSON.stringify({ id: partition, version, amount: version * 10 }),
          })),
        ),
      });
      db.createTable({
        tableName: 'orders',
        columns: { id: 'INT', version: 'INT', amount: 'INT' },
        primaryKeyColumns: ['id'],
        upsertConfig: {
          mode: 'PARTIAL',
          comparisonColumns: ['version'],
          partialUpsertStrategies: { amount: 'INCREMENT' },
        },
      });
      for (const pass of [0, 1]) {
        const seen = new Set();
        let duplicates = 0;
        const groupId = `${topic}_${pass}`;
        const control = new AbortController();
        await run(db, run === runKafkaJS ? kafka : client, {
          table: 'orders',
          topic,
          groupId,
          signal: AbortSignal.any([control.signal, AbortSignal.timeout(22000)]),
          onBatch(result) {
            duplicates += result.duplicates;
            for (const cp of result.checkpoints) if (cp.nextOffset === 3n) seen.add(cp.partition);
            if (seen.size === 2) control.abort();
          },
        });
        assert.equal(seen.size, 2, 'consumer timed out');
        assert.equal(duplicates, pass * 6);
        const [committed] = await admin.fetchOffsets({ groupId, topics: [topic] });
        assert.deepEqual(committed.partitions.map((p) => [p.partition, p.offset]).sort(), [
          [0, '3'],
          [1, '3'],
        ]);
        db.close();
        db = openPinot(file);
        assert.deepEqual(db.query('SELECT id, amount FROM orders ORDER BY id').rows, [
          { id: 0, amount: 40 },
          { id: 1, amount: 40 },
        ]);
        assert.deepEqual(
          db.checkpoints('orders').map((cp) => cp.nextOffset),
          [3n, 3n],
        );
      }
    } finally {
      db.close();
      rmSync(dir, { recursive: true, force: true });
      await producer.disconnect();
      await client.disconnectAsync();
      try {
        if (created) await admin.deleteTopics({ topics: [topic] });
      } finally {
        await admin.disconnect();
      }
    }
  });
}

test('live example serves Kafka updates, restarts, and consumes a deletion', { timeout: 60000 }, async () => {
  const topic = `pinot_${randomUUID().replaceAll('-', '')}`;
  const admin = kafka.admin();
  const producer = kafka.producer({ allowAutoTopicCreation: false });
  const dir = mkdtempSync(join(tmpdir(), 'pinot-live-'));
  const env = {
    ...process.env,
    PORT: '0',
    KAFKA_TOPIC: topic,
    KAFKA_GROUP_ID: topic,
    PINOT_PATH: join(dir, 'orders.db'),
  };
  let created = false;
  try {
    await admin.connect();
    created = await admin.createTopics({
      waitForLeaders: true,
      topics: [{ topic, numPartitions: 1, replicationFactor: 1 }],
    });
    assert.ok(created);
    await producer.connect();
    for (const pass of [0, 1]) {
      const child = spawn(process.execPath, ['examples/live.mjs'], {
        env,
        stdio: ['ignore', 'pipe', 'pipe'],
      });
      let logs = '';
      child.stderr.on('data', (data) => {
        logs += data;
      });
      const exit = once(child, 'exit');
      try {
        const [line] = await once(child.stdout, 'data', { signal: AbortSignal.timeout(10000) });
        const base = String(line).match(/http:\/\/127\.0\.0\.1:\d+/)[0];
        const query = async (sql) => {
          const response = await fetch(`${base}/query/sql`, {
            method: 'POST',
            body: JSON.stringify({ sql }),
            headers: { 'content-type': 'application/json' },
          });
          assert.equal(response.status, 200);
          return response.json();
        };
        if (pass)
          assert.deepEqual((await query('SELECT SUM(cents) total FROM orders')).resultTable.rows, [[800]]);
        const events = pass
          ? [{ id: 'A', version: 4, deleted: true }]
          : [
              { id: 'A', region: 'EU', product: 'tea', version: 1, cents: 100 },
              { id: 'B', region: 'EU', product: 'coffee', version: 1, cents: 350 },
              { id: 'A', region: 'EU', product: 'tea', version: 3, cents: 450 },
              { id: 'A', region: 'EU', product: 'tea', version: 2, cents: 999 },
            ];
        await producer.send({
          topic,
          messages: events.map((row) => ({ key: row.id, value: JSON.stringify(row) })),
        });
        const until = Date.now() + 15000;
        let ready = false;
        while (Date.now() < until) {
          const state = await (await fetch(`${base}/tables/orders`)).json();
          if (state.checkpoints[0]?.nextOffset === (pass ? '5' : '4')) {
            ready = true;
            break;
          }
          await delay(100);
        }
        assert.ok(ready, `Waiting for table checkpoint. ${logs}`);
        const agg = await query('SELECT region, SUM(cents) AS total FROM orders GROUP BY region');
        assert.deepEqual(agg.resultTable.rows, [['EU', pass ? 350 : 800]]);
        assert.deepEqual(agg.indexesUsed, ['star-tree:0']);
        const filtered = await query("SELECT id FROM orders WHERE region='EU' AND cents BETWEEN 400 AND 500");
        assert.deepEqual(filtered.resultTable.rows, pass ? [] : [['A']]);
        assert.deepEqual(filtered.indexesUsed, ['inverted:region', 'range:cents']);
      } finally {
        child.kill('SIGTERM');
        const kill = setTimeout(() => child.kill('SIGKILL'), 8000);
        const [status] = await exit;
        clearTimeout(kill);
        assert.equal(status, 0, logs);
      }
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
    await producer.disconnect();
    try {
      if (created) await admin.deleteTopics({ topics: [topic] });
    } finally {
      await admin.disconnect();
    }
  }
});
