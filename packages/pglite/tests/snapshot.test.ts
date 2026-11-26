import { describe, it, expect, afterEach } from 'vitest'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { PGlite, SnapshotError } from '../dist/index.js'
import { live } from '../dist/live/index.js'
import { pg_trgm } from '../dist/contrib/pg_trgm.js'
import { uuid_ossp } from '../dist/contrib/uuid_ossp.js'
import { hstore } from '../dist/contrib/hstore.js'

const tempDirs: string[] = []

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!
    rmSync(dir, { recursive: true, force: true })
  }
})

describe('in-memory snapshot / restore', () => {
  it('restores DML, DDL, CHECKPOINT, SERIAL sequences, GUCs, prepared statements, and aborted transactions', async () => {
    const pg = await PGlite.create()
    try {
      await pg.exec(`
        CREATE TABLE items (
          id SERIAL PRIMARY KEY,
          code TEXT NOT NULL UNIQUE,
          amount INT NOT NULL CHECK (amount > 0)
        );
        INSERT INTO items (code, amount)
        SELECT 'ITEM-' || g, g * 100
        FROM generate_series(1, 50) g;
        PREPARE get_item_count AS SELECT count(*)::int AS c FROM items;
        CHECKPOINT;
      `)

      const snap = await pg.snapshot()
      expect(snap.heapByteLength).toBeGreaterThan(0)
      expect(snap.fileCount).toBeGreaterThan(0)
      expect(snap.dataDirByteLength).toBeGreaterThan(0)
      expect(snap.disposed).toBe(false)

      // Destructive mutations across every Postgres subsystem
      await pg.exec(`
        INSERT INTO items (code, amount)
        SELECT 'MUT-' || g, 999 FROM generate_series(1, 200) g;
        UPDATE items SET amount = 1 WHERE id <= 25;
        DELETE FROM items WHERE id BETWEEN 26 AND 40;
        CREATE TABLE rogue_table (x INT);
        INSERT INTO rogue_table VALUES (1), (2), (3);
        ALTER TABLE items ADD COLUMN extra TEXT DEFAULT 'polluted';
        SET session_replication_role = 'replica';
        SET work_mem = '16MB';
        DEALLOCATE get_item_count;
        PREPARE rogue_stmt AS SELECT 42 AS v;
        CHECKPOINT;
      `)

      // Leave Postgres in an aborted SQL transaction block
      await expect(
        pg.exec(`BEGIN; INSERT INTO items (code, amount) VALUES ('BAD', -5);`),
      ).rejects.toThrow()
      expect(pg.isInTransaction()).toBe(true)

      await pg.restore(snap)

      // Transaction state cleared
      expect(pg.isInTransaction()).toBe(false)

      // Rows and aggregates bit-for-bit restored
      const countRes = await pg.query<{ c: number; s: string }>(
        'SELECT count(*)::int AS c, sum(amount)::text AS s FROM items',
      )
      expect(countRes.rows[0]).toEqual({ c: 50, s: '127500' })

      // DDL undone: rogue_table gone, extra column gone
      const tablesRes = await pg.query<{ tablename: string }>(
        `SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY 1`,
      )
      expect(tablesRes.rows.map((r) => r.tablename)).toEqual(['items'])
      const colsRes = await pg.query<{ column_name: string }>(
        `SELECT column_name FROM information_schema.columns WHERE table_name = 'items' ORDER BY ordinal_position`,
      )
      expect(colsRes.rows.map((r) => r.column_name)).toEqual([
        'id',
        'code',
        'amount',
      ])

      // Session GUCs restored
      expect(
        (
          await pg.query<{ session_replication_role: string }>(
            'SHOW session_replication_role',
          )
        ).rows[0].session_replication_role,
      ).toBe('origin')
      expect(
        (await pg.query<{ work_mem: string }>('SHOW work_mem')).rows[0]
          .work_mem,
      ).toBe('4MB')

      // Prepared statements restored: original survives, rogue is gone
      expect(
        (await pg.query<{ c: number }>('EXECUTE get_item_count')).rows[0].c,
      ).toBe(50)
      await expect(pg.query('EXECUTE rogue_stmt')).rejects.toThrow()

      // SERIAL sequence rewound to exact next value (51) without SQL reset
      const insRes = await pg.query<{ id: number }>(
        `INSERT INTO items (code, amount) VALUES ('NEXT-OK', 500) RETURNING id`,
      )
      expect(insRes.rows[0].id).toBe(51)

      // CHECK constraint still active after restore
      await expect(
        pg.query(`INSERT INTO items (code, amount) VALUES ('FAIL-CHECK', -1)`),
      ).rejects.toThrow()

      snap.dispose()
      expect(snap.disposed).toBe(true)
    } finally {
      await pg.close()
    }
  })

  it('catches same-millisecond overwrites of identical byte length (no mtime race)', async () => {
    const pg = await PGlite.create()
    try {
      await pg.exec(`
        CREATE TABLE kv (k INT PRIMARY KEY, v TEXT NOT NULL);
        INSERT INTO kv VALUES (1, 'aaaa'), (2, 'bbbb');
        CHECKPOINT;
      `)

      // Freeze Date.now() so snapshot and subsequent writes share the exact same millisecond.
      const realDateNow = Date.now
      const frozenMs = realDateNow()
      Date.now = () => frozenMs
      try {
        const snap = await pg.snapshot()

        // Same-length value overwrite + CHECKPOINT inside the exact same frozen millisecond
        await pg.exec(`
          UPDATE kv SET v = 'zzzz' WHERE k = 1;
          UPDATE kv SET v = 'yyyy' WHERE k = 2;
          CHECKPOINT;
        `)

        // Also directly overwrite a MEMFS file inside PGDATA with identical byte length & frozen mtime
        const testFile = `${PGlite.paths.PGDATA}/same_ms_probe`
        const mod = pg.Module
        mod.FS.writeFile(testFile, new Uint8Array([1, 2, 3, 4]))
        const snap2 = await pg.snapshot()
        mod.FS.writeFile(testFile, new Uint8Array([9, 8, 7, 6]))
        expect(Array.from(mod.FS.readFile(testFile))).toEqual([9, 8, 7, 6])

        await pg.restore(snap2)
        expect(Array.from(mod.FS.readFile(testFile))).toEqual([1, 2, 3, 4])

        // Also test truncate to 0 inside the exact same frozen millisecond
        mod.FS.truncate(testFile, 0)
        expect(mod.FS.readFile(testFile).byteLength).toBe(0)
        await pg.restore(snap2)
        expect(Array.from(mod.FS.readFile(testFile))).toEqual([1, 2, 3, 4])

        await pg.restore(snap)
        const rows = (
          await pg.query<{ k: number; v: string }>(
            'SELECT * FROM kv ORDER BY k',
          )
        ).rows
        expect(rows).toEqual([
          { k: 1, v: 'aaaa' },
          { k: 2, v: 'bbbb' },
        ])
        expect(() => mod.FS.stat(testFile)).toThrow()
      } finally {
        Date.now = realDateNow
      }
    } finally {
      await pg.close()
    }
  })

  it('supports switching non-linearly between multiple snapshots (A -> B -> A -> B)', async () => {
    const pg = await PGlite.create()
    try {
      await pg.exec(`
        CREATE TABLE state (id INT PRIMARY KEY, label TEXT NOT NULL);
        INSERT INTO state VALUES (1, 'alpha');
        CHECKPOINT;
      `)
      const snapA = await pg.snapshot()

      await pg.exec(`
        UPDATE state SET label = 'beta' WHERE id = 1;
        INSERT INTO state VALUES (2, 'beta-2');
        CREATE TABLE only_in_b (x INT);
        INSERT INTO only_in_b VALUES (42);
        CHECKPOINT;
      `)
      const snapB = await pg.snapshot()

      await pg.exec(`
        DELETE FROM state;
        DROP TABLE only_in_b;
        CHECKPOINT;
      `)
      expect((await pg.query('SELECT * FROM state')).rows).toEqual([])

      // Restore A
      await pg.restore(snapA)
      expect((await pg.query('SELECT * FROM state ORDER BY id')).rows).toEqual([
        { id: 1, label: 'alpha' },
      ])
      await expect(pg.query('SELECT * FROM only_in_b')).rejects.toThrow()

      // Switch directly to B without intermediate writes
      await pg.restore(snapB)
      expect((await pg.query('SELECT * FROM state ORDER BY id')).rows).toEqual([
        { id: 1, label: 'beta' },
        { id: 2, label: 'beta-2' },
      ])
      expect((await pg.query('SELECT * FROM only_in_b')).rows).toEqual([
        { x: 42 },
      ])

      // Mutate B, switch back to A, then back to B again
      await pg.exec(
        `UPDATE state SET label = 'gamma' WHERE id = 1; CHECKPOINT;`,
      )
      await pg.restore(snapA)
      expect((await pg.query('SELECT * FROM state ORDER BY id')).rows).toEqual([
        { id: 1, label: 'alpha' },
      ])
      await pg.restore(snapB)
      expect((await pg.query('SELECT * FROM state ORDER BY id')).rows).toEqual([
        { id: 1, label: 'beta' },
        { id: 2, label: 'beta-2' },
      ])
    } finally {
      await pg.close()
    }
  })

  it('survives WebAssembly linear memory growth (memory.grow()) between snapshot and restore', async () => {
    const pg = await PGlite.create({ initialMemory: 128 * 1024 * 1024 })
    try {
      await pg.exec(`
        CREATE TABLE seed (id SERIAL PRIMARY KEY, v TEXT NOT NULL);
        INSERT INTO seed (v) VALUES ('origin');
      `)
      const snap = await pg.snapshot()
      const initialBytes = snap.heapByteLength

      // Force WebAssembly.Memory.grow() well beyond initialBytes
      await pg.exec(`
        CREATE TABLE balloon AS
        SELECT g, repeat('x', 4096) AS pad
        FROM generate_series(1, 20000) g;
      `)
      await pg.query(
        `SELECT length(string_agg(pad, '')) AS total FROM balloon WHERE g <= 10000`,
      )
      expect(pg.Module.HEAPU8.byteLength).toBeGreaterThan(initialBytes)

      await pg.restore(snap)

      // Seed table restored and writable; balloon table gone
      expect((await pg.query('SELECT * FROM seed')).rows).toEqual([
        { id: 1, v: 'origin' },
      ])
      await expect(pg.query('SELECT * FROM balloon')).rejects.toThrow()

      // Subsequent heavy allocation + second restore succeeds cleanly
      await pg.exec(`
        INSERT INTO seed (v) VALUES ('after-growth');
        CREATE TABLE balloon2 AS
        SELECT g, repeat('y', 4096) AS pad
        FROM generate_series(1, 10000) g;
        CHECKPOINT;
      `)
      expect(
        (
          await pg.query<{ c: number }>(
            'SELECT count(*)::int AS c FROM balloon2',
          )
        ).rows[0].c,
      ).toBe(10000)

      await pg.restore(snap)
      const ins = await pg.query<{ id: number }>(
        `INSERT INTO seed (v) VALUES ('fresh-2') RETURNING id`,
      )
      expect(ins.rows[0].id).toBe(2)
    } finally {
      await pg.close()
    }
  })

  it('reconciles open file descriptors after heavy table/FD churn and DROP TABLE', async () => {
    const pg = await PGlite.create()
    try {
      await pg.exec(`
        CREATE TABLE base_a (id SERIAL PRIMARY KEY, payload TEXT);
        CREATE TABLE base_b (id SERIAL PRIMARY KEY, payload TEXT);
        INSERT INTO base_a (payload) SELECT 'a-' || g FROM generate_series(1, 100) g;
        INSERT INTO base_b (payload) SELECT 'b-' || g FROM generate_series(1, 100) g;
        CHECKPOINT;
      `)
      const snap = await pg.snapshot()

      // Drop original tables (closing their open FDs) and create 40 new tables to churn VfdCache FDs
      await pg.exec('DROP TABLE base_a; DROP TABLE base_b;')
      let ddl = ''
      for (let i = 0; i < 40; i++) {
        ddl += `CREATE TABLE churn_${i} (id INT, v TEXT); INSERT INTO churn_${i} VALUES (1, 'v${i}');\n`
      }
      await pg.exec(ddl + 'CHECKPOINT;')

      await pg.restore(snap)

      // Both original tables must be fully readable, writable, and checkpointable
      expect(
        (await pg.query<{ c: number }>('SELECT count(*)::int AS c FROM base_a'))
          .rows[0].c,
      ).toBe(100)
      expect(
        (await pg.query<{ c: number }>('SELECT count(*)::int AS c FROM base_b'))
          .rows[0].c,
      ).toBe(100)
      await pg.exec(
        `INSERT INTO base_a (payload) VALUES ('post-restore'); CHECKPOINT;`,
      )
      await pg.exec('VACUUM;')
      expect(
        (await pg.query<{ c: number }>('SELECT count(*)::int AS c FROM base_a'))
          .rows[0].c,
      ).toBe(101)
    } finally {
      await pg.close()
    }
  })

  it('preserves extensions loaded before snapshot and allows re-creating extensions loaded after snapshot', async () => {
    const pg = await PGlite.create({
      extensions: { pg_trgm, uuid_ossp, hstore },
    })
    try {
      // Load uuid-ossp BEFORE snapshot
      await pg.exec('CREATE EXTENSION "uuid-ossp";')
      const snap = await pg.snapshot()

      // Load pg_trgm and hstore AFTER snapshot and mutate extension GUC
      await pg.exec(`
        CREATE EXTENSION pg_trgm;
        CREATE EXTENSION hstore;
        SET pg_trgm.similarity_threshold = 0.85;
      `)
      expect(
        (
          await pg.query<{ 'pg_trgm.similarity_threshold': string }>(
            'SHOW pg_trgm.similarity_threshold',
          )
        ).rows[0]['pg_trgm.similarity_threshold'],
      ).toBe('0.85')

      await pg.restore(snap)

      // uuid-ossp (pre-snapshot) still works immediately
      const uuidRes = await pg.query<{ u: string }>(
        'SELECT uuid_generate_v4()::text AS u',
      )
      expect(uuidRes.rows[0].u).toMatch(
        /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i,
      )

      // pg_trgm (post-snapshot) was rolled back
      await expect(
        pg.query(`SELECT similarity('hello', 'hallo')`),
      ).rejects.toThrow()

      // Allocate heap churn then re-create pg_trgm and hstore cleanly
      await pg.exec(`
        CREATE TABLE churn AS SELECT g, repeat('z', 512) FROM generate_series(1, 5000) g;
        CREATE EXTENSION pg_trgm;
        CREATE EXTENSION hstore;
      `)
      const simRes = await pg.query<{ sim: number; h: string }>(
        `SELECT similarity('hello', 'hallo') AS sim, ('a=>1'::hstore)::text AS h`,
      )
      expect(simRes.rows[0].sim).toBeGreaterThan(0.2)
      expect(simRes.rows[0].h).toBe('"a"=>"1"')
    } finally {
      await pg.close()
    }
  })

  it('reconciles LISTEN/NOTIFY subscriptions and live extension trigger cache across restore', async () => {
    const pg = await PGlite.create({ extensions: { live } })
    try {
      await pg.exec(`
        CREATE TABLE todos (id SERIAL PRIMARY KEY, title TEXT NOT NULL);
        INSERT INTO todos (title) VALUES ('first');
      `)

      const beforePayloads: string[] = []
      await pg.listen('before_chan', (p) => beforePayloads.push(p))

      const snap = await pg.snapshot()

      // Register a post-snapshot LISTEN channel and a post-snapshot live query
      const afterPayloads: string[] = []
      await pg.listen('after_chan', (p) => afterPayloads.push(p))

      const postLiveUpdates: number[] = []
      await pg.live.query('SELECT * FROM todos ORDER BY id', [], (res) => {
        postLiveUpdates.push(res.rows.length)
      })
      await pg.exec(`INSERT INTO todos (title) VALUES ('second');`)
      await new Promise((r) => setTimeout(r, 20))
      expect(postLiveUpdates[postLiveUpdates.length - 1]).toBe(2)

      // Restore WITHOUT unsubscribing the post-snapshot live query or listener
      await pg.restore(snap)

      // Pre-snapshot LISTEN still works; post-snapshot LISTEN does NOT fire
      await pg.exec(
        `NOTIFY before_chan, 'ping-1'; NOTIFY after_chan, 'should-not-fire';`,
      )
      await new Promise((r) => setTimeout(r, 20))
      expect(beforePayloads).toEqual(['ping-1'])
      expect(afterPayloads).toEqual([])

      // Creating a NEW live query on `todos` after restore must re-install the
      // rolled-back notify trigger (proving live's tableNotifyTriggersAdded cache was restored)
      const freshLiveUpdates: number[] = []
      const q = await pg.live.query(
        'SELECT * FROM todos ORDER BY id',
        [],
        (res) => {
          freshLiveUpdates.push(res.rows.length)
        },
      )
      expect(freshLiveUpdates).toEqual([1])

      await pg.exec(`INSERT INTO todos (title) VALUES ('fresh-after-restore');`)
      await new Promise((r) => setTimeout(r, 30))
      expect(freshLiveUpdates[freshLiveUpdates.length - 1]).toBe(2)
      await q.unsubscribe()
    } finally {
      await pg.close()
    }
  })

  it('supports PL/pgSQL functions & FTS across restore and detects un-preloaded post-snapshot dylib loads', async () => {
    const pg = await PGlite.create()
    try {
      const snap = await pg.snapshot()

      // PL/pgSQL and English Snowball FTS work cleanly even if first used post-snapshot
      await pg.exec(`
        CREATE FUNCTION add_one(x INT) RETURNS INT AS $$
        BEGIN RETURN x + 1; END;
        $$ LANGUAGE plpgsql;
      `)
      expect(
        (
          await pg.query<{ n: number; t: string }>(
            `SELECT add_one(41) AS n, to_tsvector('english', 'running quickly')::text AS t`,
          )
        ).rows[0],
      ).toEqual({ n: 42, t: `'quick':2 'run':1` })

      await pg.restore(snap)
      await expect(pg.query('SELECT add_one(1)')).rejects.toThrow()

      // Recreating PL/pgSQL function and firing a PL/pgSQL trigger across 3
      // consecutive restore cycles must succeed without version mismatch
      for (let cycle = 0; cycle < 3; cycle++) {
        await pg.exec(`
          CREATE TABLE trig_src (id SERIAL PRIMARY KEY, v INT NOT NULL);
          CREATE TABLE trig_log (val INT NOT NULL);
          CREATE FUNCTION log_insert() RETURNS TRIGGER AS $$
          BEGIN
            INSERT INTO trig_log (val) VALUES (NEW.v * 2);
            RETURN NEW;
          END;
          $$ LANGUAGE plpgsql;
          CREATE TRIGGER trg_after_ins
            AFTER INSERT ON trig_src
            FOR EACH ROW EXECUTE FUNCTION log_insert();
          INSERT INTO trig_src (v) VALUES (${10 + cycle});
        `)
        expect(
          (await pg.query<{ val: number }>('SELECT val FROM trig_log')).rows,
        ).toEqual([{ val: (10 + cycle) * 2 }])
        await pg.restore(snap)
        await expect(pg.query('SELECT * FROM trig_log')).rejects.toThrow()
      }

      // Triggering a rare un-preloaded shared library (utf8_and_win.so) AFTER
      // snapshot must be detected and rejected cleanly with DYLIB_LOADED_AFTER_SNAPSHOT
      await pg.exec(`LOAD '$libdir/utf8_and_win';`)
      await expect(pg.restore(snap)).rejects.toMatchObject({
        name: 'SnapshotError',
        code: 'DYLIB_LOADED_AFTER_SNAPSHOT',
      })

      // Taking a NEW snapshot AFTER utf8_and_win.so is loaded works cleanly
      const snapWithWin = await pg.snapshot()
      await pg.exec('CREATE TABLE after_win (id INT);')
      await pg.restore(snapWithWin)
      await expect(pg.query('SELECT * FROM after_win')).rejects.toThrow()
      await pg.exec(`LOAD '$libdir/utf8_and_win';`)
      expect(
        (await pg.query<{ ok: number }>('SELECT 1 AS ok')).rows[0].ok,
      ).toBe(1)
    } finally {
      await pg.close()
    }
  })

  it('rejects unsupported filesystems, active transactions, foreign snapshots, and disposed snapshots', async () => {
    // 1. NodeFS must throw typed SnapshotError('UNSUPPORTED_FS') on both snapshot() and restore()
    const dir = mkdtempSync(path.join(tmpdir(), 'pglite-snap-nodefs-'))
    tempDirs.push(dir)
    const nodePg = await PGlite.create(dir)
    const pg1 = await PGlite.create()
    const pg2 = await PGlite.create()
    try {
      const dummySnap = await pg1.snapshot()
      await expect(nodePg.snapshot()).rejects.toMatchObject({
        name: 'SnapshotError',
        code: 'UNSUPPORTED_FS',
      })
      await expect(nodePg.snapshot()).rejects.toBeInstanceOf(SnapshotError)
      await expect(nodePg.restore(dummySnap)).rejects.toMatchObject({
        name: 'SnapshotError',
        code: 'UNSUPPORTED_FS',
      })
      dummySnap.dispose()

      // 2. Active SQL transaction must throw SnapshotError('ACTIVE_TRANSACTION')
      await pg1.exec('BEGIN;')
      await expect(pg1.snapshot()).rejects.toMatchObject({
        name: 'SnapshotError',
        code: 'ACTIVE_TRANSACTION',
      })
      await pg1.exec('ROLLBACK;')

      const snap1 = await pg1.snapshot()

      // 3. Passing pg1's snapshot to pg2 must throw SnapshotError('INSTANCE_MISMATCH')
      await expect(pg2.restore(snap1)).rejects.toMatchObject({
        name: 'SnapshotError',
        code: 'INSTANCE_MISMATCH',
      })

      // 4. Disposing snapshot then restoring must throw SnapshotError('SNAPSHOT_DISPOSED')
      snap1.dispose()
      snap1.dispose() // idempotent
      expect(snap1.disposed).toBe(true)
      await expect(pg1.restore(snap1)).rejects.toMatchObject({
        name: 'SnapshotError',
        code: 'SNAPSHOT_DISPOSED',
      })
    } finally {
      await nodePg.close()
      await pg1.close()
      await pg2.close()
    }
  })

  it('serializes concurrent queries and restore cleanly via mutex without wedging', async () => {
    const pg = await PGlite.create()
    try {
      await pg.exec(`
        CREATE TABLE counter (v INT NOT NULL);
        INSERT INTO counter VALUES (0);
      `)
      const snap = await pg.snapshot()

      // Fire overlapping mutations and restore without awaiting between them
      const p1 = pg.exec('UPDATE counter SET v = 10;')
      const p2 = pg.restore(snap)
      const p3 = pg.query<{ v: number }>('SELECT v FROM counter;')
      const [, , res] = await Promise.all([p1, p2, p3])
      expect(res.rows[0].v).toBe(0)
    } finally {
      await pg.close()
    }
  })

  it('passes 15 consecutive destructive torture cycles with zero state drift', async () => {
    const pg = await PGlite.create()
    try {
      await pg.exec(`
        CREATE TABLE ledger (
          id SERIAL PRIMARY KEY,
          ref TEXT NOT NULL UNIQUE,
          amount BIGINT NOT NULL CHECK (amount > 0)
        );
        INSERT INTO ledger (ref, amount)
        SELECT 'REF-' || g, 1000 + g
        FROM generate_series(1, 100) g;
        CHECKPOINT;
      `)
      const snap = await pg.snapshot()

      for (let cycle = 0; cycle < 15; cycle++) {
        // Alternate pure DML (hits fast dirty-node path) and DDL (hits full tree path)
        if (cycle % 2 === 0) {
          await pg.exec(`
            INSERT INTO ledger (ref, amount)
            SELECT 'DML-' || ${cycle} || '-' || g, 500
            FROM generate_series(1, 50) g;
            UPDATE ledger SET amount = 1 WHERE id <= 20;
            DELETE FROM ledger WHERE id BETWEEN 21 AND 40;
            CHECKPOINT;
          `)
        } else {
          await pg.exec(`
            CREATE TABLE tmp_${cycle} (x INT);
            INSERT INTO tmp_${cycle} VALUES (1), (2);
            DELETE FROM ledger;
            SET session_replication_role = 'replica';
            CHECKPOINT;
          `)
          try {
            await pg.exec(
              `BEGIN; INSERT INTO ledger (ref, amount) VALUES ('ERR', -1);`,
            )
          } catch {
            // expected CHECK violation leaving aborted tx
          }
        }

        await pg.restore(snap)

        const [agg] = (
          await pg.query<{ c: number; s: string }>(
            'SELECT count(*)::int AS c, sum(amount)::text AS s FROM ledger',
          )
        ).rows
        expect(agg).toEqual({ c: 100, s: '105050' })

        const [ins] = (
          await pg.query<{ id: number }>(
            `INSERT INTO ledger (ref, amount) VALUES ('VERIFY-LIVE', 777) RETURNING id`,
          )
        ).rows
        expect(ins.id).toBe(101)
      }

      await pg.restore(snap)
      const [finalAgg] = (
        await pg.query<{ c: number }>('SELECT count(*)::int AS c FROM ledger')
      ).rows
      expect(finalAgg.c).toBe(100)
    } finally {
      await pg.close()
    }
  })
})
