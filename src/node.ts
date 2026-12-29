import { DatabaseSync } from 'node:sqlite';
import { Pinot } from './database.js';
import type { Checkpoint, Mutation, Storage, StoredTable } from './storage.js';
import type { TableConfig } from './types.js';
import { check, object, PinotError } from './values.js';

const applicationId = 0x504e4f54;
const version = 1;

// A tagged integer also preserves LONG values inside multi-value columns. Schema
// field names start with a letter or underscore, reserving $long for the codec.
function encode(value: unknown) {
  return JSON.stringify(value, (_, v: unknown) => (typeof v === 'bigint' ? { $long: String(v) } : v));
}

function decode(value: unknown) {
  check(typeof value === 'string', 'STORAGE', 'Invalid stored payload');
  return JSON.parse(value, (_, v: unknown) =>
    object(v) && typeof v.$long === 'string' ? BigInt(v.$long) : v,
  );
}

class LocalStorage implements Storage {
  private readonly db: DatabaseSync;

  constructor(path: string) {
    check(typeof path === 'string' && path.length, 'STORAGE', 'Choose a database file');
    const db = new DatabaseSync(path);
    this.db = db;
    try {
      // Hold an exclusive lock for the lifetime of the in-memory index snapshot.
      db.exec('PRAGMA locking_mode=EXCLUSIVE; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;');
      this.transaction(() => {
        const id = db.prepare('PRAGMA application_id').get()!.application_id;
        const empty = !db.prepare("SELECT 1 FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' LIMIT 1").get();
        if (id === applicationId) {
          check(
            db.prepare('PRAGMA user_version').get()!.user_version === version,
            'STORAGE',
            'Unknown database format version',
          );
          return;
        }
        check(id === 0 && empty, 'STORAGE', 'Choose a new file or a pinot-typescript database');
        db.exec(`
          PRAGMA application_id=${applicationId};
          PRAGMA user_version=${version};
          CREATE TABLE tables(name TEXT PRIMARY KEY, config TEXT NOT NULL);
          CREATE TABLE documents(
            seq INTEGER PRIMARY KEY, name TEXT NOT NULL REFERENCES tables(name) ON DELETE CASCADE,
            pk TEXT, payload TEXT NOT NULL, UNIQUE(name,pk)
          );
          CREATE INDEX documents_order ON documents(name,seq);
          CREATE TABLE offsets(
            name TEXT NOT NULL REFERENCES tables(name) ON DELETE CASCADE,
            source TEXT NOT NULL, topic TEXT NOT NULL, part INTEGER NOT NULL, next TEXT NOT NULL,
            PRIMARY KEY(name,source,topic,part)
          );
        `);
      });
    } catch (cause) {
      db.close();
      if (cause instanceof PinotError) throw cause;
      throw new PinotError('STORAGE', `Unable to open database: ${(cause as Error).message}`, { cause });
    }
  }

  private transaction(run: () => void) {
    this.db.exec('BEGIN EXCLUSIVE');
    try {
      run();
      this.db.exec('COMMIT');
    } catch (error) {
      try {
        this.db.exec('ROLLBACK');
      } catch {
        /* SQLite may already have rolled back on an I/O error. */
      }
      throw error;
    }
  }

  private *rows(name: string): Iterable<Mutation> {
    // Read bounded pages so recovery can yield rows across garbage collections.
    // Early Node 22 releases can finalize a statement while its iterator is live.
    const page = this.db.prepare(
      'SELECT seq,payload FROM documents WHERE name=? AND seq>? ORDER BY seq LIMIT 1024',
    );
    page.setReadBigInts(true);
    let after = 0n;
    for (;;) {
      const batch = page.all(name, after);
      for (const row of batch) yield decode(row.payload) as Mutation;
      if (batch.length < 1024) break;
      after = batch.at(-1)!.seq as bigint;
    }
  }

  *load(): Iterable<StoredTable> {
    for (const table of this.db.prepare('SELECT name,config FROM tables ORDER BY rowid').all()) {
      const name = String(table.name);
      const offsets = this.db
        .prepare('SELECT * FROM offsets WHERE name=? ORDER BY rowid')
        .all(name)
        .map((cp) => ({
          sourceId: String(cp.source),
          topic: String(cp.topic),
          partition: Number(cp.part),
          nextOffset: BigInt(String(cp.next)),
        }));
      yield { config: decode(table.config), rows: this.rows(name), offsets };
    }
  }

  create(config: TableConfig) {
    this.db.prepare('INSERT INTO tables(name,config) VALUES(?,?)').run(config.tableName, encode(config));
  }

  drop(name: string) {
    this.db.prepare('DELETE FROM tables WHERE name=?').run(name);
  }

  write(name: string, changes: readonly Mutation[], offsets: readonly Checkpoint[]) {
    const doc = this.db.prepare('INSERT OR REPLACE INTO documents(name,pk,payload) VALUES (?,?,?)');
    const offset = this.db.prepare(
      'INSERT OR REPLACE INTO offsets(name,source,topic,part,next) VALUES (?,?,?,?,?)',
    );
    this.transaction(() => {
      for (const change of changes) doc.run(name, change.key, encode(change));
      for (const cp of offsets)
        offset.run(name, cp.sourceId, cp.topic, cp.partition, cp.nextOffset.toString());
    });
  }

  close() {
    this.db.close();
  }
}

/** Open a single-writer local database and rebuild its in-memory column indexes. */
export function openPinot(path: string): Pinot {
  const storage = new LocalStorage(path);
  try {
    return new Pinot(storage);
  } catch (error) {
    storage.close();
    throw error;
  }
}
