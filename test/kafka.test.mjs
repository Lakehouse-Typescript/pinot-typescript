import assert from 'node:assert/strict';
import test from 'node:test';
import { Pinot } from 'pinot-typescript';
import { runKafkaJS, runKafkaPlatform } from 'pinot-typescript/kafka';

function make() {
  const db = new Pinot();
  db.createTable({
    tableName: 'events',
    columns: { id: 'STRING', v: 'LONG', qty: 'INT', removed: 'BOOLEAN' },
    primaryKeyColumns: ['id'],
    upsertConfig: {
      mode: 'PARTIAL',
      comparisonColumns: ['v'],
      deleteRecordColumn: 'removed',
      partialUpsertStrategies: { qty: 'INCREMENT' },
    },
  });
  return db;
}
const topic = 'raw';
const event = (offset, id = 'A', qty = 1, partition = 0) => ({
  topic,
  partition,
  offset: String(offset),
  key: Buffer.from(id),
  value: Buffer.from(JSON.stringify({ id, v: String(offset), qty })),
});
const sql = 'SELECT id,v,qty FROM events ORDER BY id';

test('per-partition replay detection runs before decode, handles sparse offsets, and protects checkpoints', () => {
  const db = make();
  const r = db.ingestKafka('events', [event(0), event(0), event(2), event(1, 'B', 5, 1)]);
  assert.equal(r.duplicates, 1);
  assert.deepEqual(db.query(sql).rows, [
    { id: 'A', v: 2n, qty: 2 },
    { id: 'B', v: 1n, qty: 5 },
  ]);
  r.checkpoints[0].nextOffset = 900n;
  db.checkpoints('events')[0].nextOffset = 700n;
  const replay = db.ingestKafka('events', [{ ...event(1), value: 'broken' }]);
  assert.equal(replay.duplicates, 1);
  assert.equal(replay.checkpoints[0].nextOffset, 2n);
  assert.equal(db.checkpoints('events')[0].nextOffset, 3n);
  assert.throws(() => db.ingestKafka('events', [event(4), event(3)]), /ordered/);
  assert.throws(() => db.ingestKafka('events', [event(3), event(4, 'A', 2, 1)]), /partition/);
  assert.equal(db.checkpoints('events')[0].nextOffset, 3n);
  const stale = db.ingestKafka('events', [{ ...event(7), value: '{"id":"A","v":0,"qty":50}' }]);
  assert.equal(stale.stale, 1);
  assert.equal(db.checkpoints('events')[0].nextOffset, 8n);
  assert.equal(db.query(sql).rows[0].qty, 2);
});

test('invalid batches roll back every partition, custom decoders and skipped records work', () => {
  const db = make();
  for (const bad of [
    { ...event(1), value: '[]' },
    { ...event(1), value: '{' },
    { ...event(1), value: Buffer.from([255]) },
    { ...event(1), value: null },
    event(1, 'B', 'abc', 1),
    { ...event(1), offset: 9007199254740992 },
    { ...event(1), partition: -1 },
    { ...event(1), offset: '-1' },
    { ...event(1), offset: '0x10' },
    { ...event(1), offset: '9223372036854775807' },
  ]) {
    assert.throws(() => db.ingestKafka('events', [event(0), bad]));
    assert.deepEqual(db.checkpoints('events'), []);
    assert.deepEqual(db.query(sql).rows, []);
  }
  assert.throws(
    () =>
      db.ingestKafka('events', [event(0)], {
        decode() {
          db.insert('events', []);
        },
      }),
    /write is already/,
  );
  const result = db.ingestKafka('events', [event(0), event(1)], {
    decode(record) {
      if (record.offset === '0') return null;
      return { id: record.key.toString(), v: record.offset, qty: 9 };
    },
  });
  assert.equal(result.skipped, 1);
  assert.equal(db.query(sql).rows[0].qty, 9);
  assert.equal(db.checkpoints('events')[0].nextOffset, 2n);
});

test('tombstone policies and exact JSON longs', () => {
  const db = make();
  db.ingestKafka('events', [{ ...event(0), value: '{"id":"A","v":9007199254740993,"qty":4}' }]);
  assert.equal(db.query(sql).rows[0].v, 9007199254740993n);
  const tombstone = { ...event(1), value: null, timestamp: '9007199254740994' };
  assert.equal(db.ingestKafka('events', [tombstone], { tombstones: 'skip' }).skipped, 1);
  assert.equal(db.query(sql).rows.length, 1);
  assert.equal(db.ingestKafka('events', [{ ...tombstone, offset: 2 }], { tombstones: 'delete' }).deleted, 1);
  assert.deepEqual(db.query(sql).rows, []);
  assert.equal(db.ingestKafka('events', [event(3)]).stale, 1);
});

test('Kafka Platform commits only after the write and replay repairs failed broker commits', async () => {
  const db = make();
  const control = new AbortController();
  let closed = 0,
    commits = 0;
  const client = {
    consumer(options) {
      assert.equal(options.enableAutoCommit, false);
      return {
        subscribe(topics) {
          assert.deepEqual(topics, [topic]);
        },
        async poll() {
          return [event(1)];
        },
        async commit(offsets) {
          assert.equal(db.query(sql).rows[0].qty, 1);
          assert.deepEqual(offsets, [{ topic, partition: 0, offset: 2n }]);
          if (++commits === 1) throw new Error('commit failed');
          control.abort();
        },
        async close() {
          closed++;
        },
      };
    },
  };
  const run = () =>
    runKafkaPlatform(db, client, { table: 'events', groupId: 'test', topic, signal: control.signal });
  await assert.rejects(run(), /commit failed/);
  await run();
  assert.equal(closed, 2);
  assert.equal(db.query(sql).rows[0].qty, 1);
});

test('KafkaJS guards stale batches, abort, decoder failures, failed commits and crashes', async () => {
  for (const scenario of ['stale', 'stale-after-write', 'invalid', 'commit', 'crash', 'normal']) {
    const db = make();
    const control = new AbortController();
    let crash;
    const calls = [];
    const consumer = {
      on(name, cb) {
        assert.equal(name, 'consumer.crash');
        crash = cb;
        return () => calls.push('off');
      },
      async connect() {
        calls.push('connect');
      },
      async subscribe() {
        calls.push('subscribe');
      },
      async run({ autoCommit, eachBatchAutoResolve, eachBatch }) {
        assert.equal(autoCommit, false);
        assert.equal(eachBatchAutoResolve, false);
        if (scenario === 'crash') return crash({ payload: { error: new Error('crash'), restart: false } });
        const msg = event(1);
        if (scenario === 'invalid') msg.value = 'bad';
        await eachBatch({
          batch: { topic, partition: 0, messages: [msg] },
          isRunning: () => true,
          isStale: () =>
            scenario === 'stale' || (scenario === 'stale-after-write' && calls.includes('heartbeat')),
          heartbeat: async () => {
            calls.push('heartbeat');
          },
          resolveOffset(offset) {
            calls.push(`resolved:${offset}`);
          },
        });
        control.abort();
      },
      async commitOffsets(offsets) {
        assert.deepEqual(offsets, [{ topic, partition: 0, offset: '2' }]);
        calls.push('commit');
        if (scenario === 'commit') throw new Error('broker error');
      },
      async disconnect() {
        calls.push('disconnect');
      },
    };
    const run = runKafkaJS(
      db,
      { consumer: () => consumer },
      { topic, table: 'events', groupId: 'test', signal: control.signal },
    );
    if (['commit', 'invalid', 'crash'].includes(scenario))
      await assert.rejects(run, /broker error|Decode failed|crash/);
    else await run;
    assert.deepEqual(calls.slice(-2), ['off', 'disconnect']);
    assert.equal(calls.includes('commit'), ['normal', 'commit'].includes(scenario));
    assert.equal(calls.includes('resolved:1'), scenario === 'normal');
    assert.equal(db.query(sql).rows.length, ['stale', 'invalid', 'crash'].includes(scenario) ? 0 : 1);
  }
});

test('validation failures identify the source after duplicate and skipped records', () => {
  const db = make();
  db.ingestKafka('events', [event(1)]);
  assert.throws(
    () =>
      db.ingestKafka('events', [event(1), { ...event(2), value: null }, event(9, 'B', 'bad', 3)], {
        tombstones: 'skip',
      }),
    /raw\[3\] offset 9.*INT.*qty/,
  );
  assert.deepEqual(
    db.checkpoints('events').map((cp) => cp.nextOffset),
    [2n],
  );
});

test('aborted polling closes the consumer and independent failures propagate', async () => {
  const db = make();
  for (const normal of [true, false]) {
    const ctrl = new AbortController();
    let closed = false;
    const client = {
      consumer: () => ({
        subscribe() {},
        async poll() {
          ctrl.abort();
          if (normal) throw ctrl.signal.reason;
          throw new Error('lost broker');
        },
        async close() {
          closed = true;
        },
      }),
    };
    const run = runKafkaPlatform(db, client, {
      topic,
      table: 'events',
      groupId: 'test',
      signal: ctrl.signal,
    });
    if (normal) await run;
    else await assert.rejects(run, /lost broker/);
    assert.ok(closed);
  }
});
