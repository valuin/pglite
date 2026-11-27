import { describe, it, expect } from 'vitest'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { PGlite } from '../dist/index.js'
import { pg_trgm } from '../dist/contrib/pg_trgm.js'

describe('clone', () => {
  it('clone pglite instance', async () => {
    const pg1 = await PGlite.create()
    await pg1.exec(`
    CREATE TABLE IF NOT EXISTS test (
      id SERIAL PRIMARY KEY,
      name TEXT
    );
  `)
    await pg1.exec("INSERT INTO test (name) VALUES ('test');")

    const pg2 = await pg1.clone()

    const ret1 = await pg1.query('SELECT * FROM test;')
    const ret2 = await pg2.query('SELECT * FROM test;')

    expect(ret1).toEqual(ret2)
  })

  it('clone pglite instance - insert into pg2', async () => {
    const pg1 = await PGlite.create()
    await pg1.exec(`
    CREATE TABLE IF NOT EXISTS test (
      id SERIAL PRIMARY KEY,
      name TEXT
    );
  `)
    await pg1.exec("INSERT INTO test (name) VALUES ('test');")

    const pg2 = await pg1.clone()
    await pg2.exec("INSERT INTO test (name) VALUES ('2-test');")

    const ret1 = await pg1.query('SELECT * FROM test;')
    const ret2 = await pg2.query('SELECT * FROM test;')

    expect(ret1.rows.length).toBe(1)
    expect(ret2.rows.length).toBe(2)
  })
})

describe('snapshot / restore', () => {
  it('restores SQL, session, tablespace, and search_path-isolated warm-up across repeated cycles', async () => {
    const pg = await PGlite.create()
    try {
      pg.Module.FS.mkdirTree('/tmp/ts_data')
      await pg.exec(`CREATE TABLESPACE ts_mem LOCATION '/tmp/ts_data';`)
      await pg.exec(`
        CREATE SCHEMA app;
        CREATE SEQUENCE app.hijack_seq;
        CREATE FUNCTION app.to_tsvector(regconfig, text) RETURNS tsvector AS $$
          SELECT nextval('app.hijack_seq')::text::tsvector;
        $$ LANGUAGE sql;
        SET search_path = app, pg_catalog, public;

        CREATE TABLE items (
          id SERIAL PRIMARY KEY,
          code TEXT NOT NULL UNIQUE,
          amount INT NOT NULL CHECK (amount > 0)
        );
        CREATE TABLE ts_items (id INT PRIMARY KEY) TABLESPACE ts_mem;
        INSERT INTO items (code, amount)
        SELECT 'ITEM-' || g, g * 100 FROM generate_series(1, 30) g;
        INSERT INTO ts_items SELECT generate_series(1, 20);
        PREPARE get_item_count AS SELECT count(*)::int AS c FROM items;
        CHECKPOINT;
      `)

      const snap = await pg.snapshot()
      // First-snapshot warm-up must not invoke caller search_path overloads
      expect(
        (await pg.query('SELECT is_called FROM app.hijack_seq')).rows[0]
          .is_called,
      ).toBe(false)

      const baseHeap = pg.Module.HEAPU8.byteLength
      for (let cycle = 0; cycle < 4; cycle++) {
        await pg.exec(`
          UPDATE items SET amount = 1 WHERE id <= 10;
          DELETE FROM items WHERE id > 20;
          DROP TABLE ts_items;
          CREATE TABLE rogue_${cycle} (x INT);
          SET work_mem = '16MB';
          DEALLOCATE get_item_count;
          CHECKPOINT;
        `)
        await expect(
          pg.exec(
            `BEGIN; INSERT INTO items (code, amount) VALUES ('BAD', -1);`,
          ),
        ).rejects.toThrow()
        expect(pg.isInTransaction()).toBe(true)

        await pg.restore(snap)

        expect(pg.isInTransaction()).toBe(false)
        expect(pg.Module.HEAPU8.byteLength).toBe(baseHeap)
        expect(
          (
            await pg.query(
              'SELECT count(*)::int AS c, sum(amount)::int AS s FROM items',
            )
          ).rows[0],
        ).toEqual({ c: 30, s: 46500 })
        expect(
          (await pg.query('SELECT count(*)::int AS c FROM ts_items')).rows[0].c,
        ).toBe(20)
        expect((await pg.query('SHOW work_mem')).rows[0].work_mem).toBe('4MB')
        expect((await pg.query('EXECUTE get_item_count')).rows[0].c).toBe(30)
        expect(
          (
            await pg.query(
              `INSERT INTO items (code, amount) VALUES ('NEXT', 50) RETURNING id`,
            )
          ).rows[0].id,
        ).toBe(31)
      }
      snap.dispose()
    } finally {
      await pg.close()
    }
  })

  it('satisfies non-linear A/B/C switching, inode/mtime/symlink/canOwn/sparse-write invariants', async () => {
    const pg = await PGlite.create()
    try {
      const fs = pg.Module.FS
      const dir = `${PGlite.paths.PGDATA}/prop_dir`
      const file = `${dir}/blob`
      const link = `${dir}/sym`
      fs.mkdir(dir)
      const ownedBuf = new Uint8Array([1])
      fs.writeFile(file, ownedBuf, { canOwn: true })
      fs.symlink('blob', link)
      fs.utime(dir, 123456, 123456)
      const origIno = fs.lstat(file).ino
      const origLinkMode = fs.lstat(link).mode

      await pg.exec(
        `CREATE TABLE kv (k INT PRIMARY KEY, v TEXT); INSERT INTO kv VALUES (1, 'A'); CHECKPOINT;`,
      )
      const snapA = await pg.snapshot()

      // Mutate via canOwn alias, append bytes, chmod symlink, unlink child, and update SQL
      ownedBuf[0] = 8
      fs.writeFile(file, new Uint8Array([1, 2, 3, 4, 5, 6]))
      fs.lchmod(link, 0o700)
      await pg.exec(
        `UPDATE kv SET v = 'B' WHERE k = 1; CREATE TABLE only_b (x INT); INSERT INTO only_b VALUES (2); CHECKPOINT;`,
      )
      const snapB = await pg.snapshot()

      fs.unlink(file)
      await pg.exec(
        `UPDATE kv SET v = 'C' WHERE k = 1; DROP TABLE only_b; CHECKPOINT;`,
      )
      const snapC = await pg.snapshot()

      // Non-linear transitions: C -> A -> B -> A -> C -> A
      for (const [target, expectedV, expectOnlyB] of [
        [snapA, 'A', false],
        [snapB, 'B', true],
        [snapA, 'A', false],
        [snapC, 'C', false],
        [snapA, 'A', false],
      ]) {
        await pg.restore(target)
        expect((await pg.query('SELECT v FROM kv WHERE k = 1')).rows[0].v).toBe(
          expectedV,
        )
        if (expectOnlyB) {
          expect((await pg.query('SELECT x FROM only_b')).rows[0].x).toBe(2)
        } else {
          await expect(pg.query('SELECT * FROM only_b')).rejects.toThrow()
        }
      }

      // Verify exact inode, parent mtime, symlink mode, and zeroed sparse tail (within existing buffer capacity) after restore to A
      expect(fs.lstat(file).ino).toBe(origIno)
      expect(fs.lstat(dir).mtime.getTime()).toBe(123456)
      expect(fs.lstat(link).mode).toBe(origLinkMode)
      const s = fs.open(file, 'r+')
      fs.write(s, new Uint8Array([9]), 0, 1, 3)
      fs.close(s)
      expect(Array.from(fs.readFile(file))).toEqual([1, 0, 0, 9])

      snapA.dispose()
      snapB.dispose()
      snapC.dispose()
    } finally {
      await pg.close()
    }
  })

  it('preserves FD identity, dup shared offsets, unlinked/renamed/external FDs, and slot conflicts without leaks', async () => {
    const pg = await PGlite.create()
    try {
      const fs = pg.Module.FS
      const base = `${PGlite.paths.PGDATA}/fd_test`
      fs.writeFile(base, new Uint8Array([10, 20, 30]))
      const sRenamed = fs.open(base, 'r+')
      const renamedFd = sRenamed.fd
      fs.rename(base, `${base}_moved`)

      const unlinkedPath = '/tmp/snap_unlinked'
      fs.writeFile(unlinkedPath, new Uint8Array([1, 2]))
      const sUnlA = fs.open(unlinkedPath, 'r+')
      const sUnlB = fs.dupStream(sUnlA)
      const unlAFd = sUnlA.fd
      const unlBFd = sUnlB.fd
      fs.unlink(unlinkedPath)

      const extPath = '/tmp/snap_ext'
      fs.writeFile(extPath, new Uint8Array([9, 8]))
      const sExt = fs.open(extPath, 'r+')
      const extFd = sExt.fd

      const snap = await pg.snapshot()
      const nameTableCount = () => {
        let n = 0
        for (let head of fs.nameTable) {
          while (head) {
            n++
            head = head.name_next
          }
        }
        return n
      }
      const baselineNameTable = nameTableCount()

      // Churn FDs: close all, unlink external file, reuse extFd slot with /dev/null
      fs.close(sRenamed)
      fs.close(sUnlA)
      fs.close(sUnlB)
      fs.close(sExt)
      fs.unlink(extPath)
      const devNull = fs.open('/dev/null', 'r')
      if (devNull.fd !== extFd) {
        fs.dupStream(devNull, extFd)
        fs.close(devNull)
      }

      await pg.restore(snap)
      const countAfterFirstRestore = nameTableCount()
      for (let i = 0; i < 3; i++) {
        await pg.restore(snap)
      }
      // Repeated restores of unlinked FDs must not leak entries into FS.nameTable
      expect(countAfterFirstRestore).toBeLessThanOrEqual(baselineNameTable)
      expect(nameTableCount()).toBe(countAfterFirstRestore)

      // Renamed FD still writes to the linked node at `${base}_moved`
      const rRenamed = fs.getStream(renamedFd)
      fs.write(rRenamed, new Uint8Array([99]), 0, 1, 0)
      expect(fs.readFile(`${base}_moved`)[0]).toBe(99)

      // Duplicated unlinked FDs still share both backing node and file offset
      const rA = fs.getStream(unlAFd)
      const rB = fs.getStream(unlBFd)
      fs.write(rA, new Uint8Array([7]), 0, 1, 0)
      const readBuf = new Uint8Array(1)
      fs.read(rB, readBuf, 0, 1)
      expect([readBuf[0], rA.position, rB.position]).toEqual([7, 1, 1])

      // External unlinked FD slot was reclaimed from /dev/null and still reads saved bytes
      const rExt = fs.getStream(extFd)
      const extBuf = new Uint8Array(2)
      fs.read(rExt, extBuf, 0, 2, 0)
      expect(Array.from(extBuf)).toEqual([9, 8])

      snap.dispose()
    } finally {
      await pg.close()
    }
  })

  it('survives memory.grow(), preserves preloaded extensions & PL/pgSQL, and detects real _dlopen_js loads only', async () => {
    const pg = await PGlite.create({
      initialMemory: 128 * 1024 * 1024,
      extensions: { pg_trgm },
    })
    try {
      await pg.exec(
        `CREATE TABLE seed (id SERIAL PRIMARY KEY, v TEXT); INSERT INTO seed (v) VALUES ('ok');`,
      )
      const snap = await pg.snapshot()
      const initialHeap = pg.Module.HEAPU8.byteLength

      // Force WebAssembly.Memory.grow() + activate preloaded pg_trgm + PL/pgSQL trigger + FTS
      await pg.exec(`
        CREATE EXTENSION pg_trgm;
        CREATE TABLE balloon AS SELECT g, repeat('x', 4096) AS pad FROM generate_series(1, 20000) g;
        CREATE TABLE tlog (v INT);
        CREATE FUNCTION f_log() RETURNS TRIGGER AS $$ BEGIN INSERT INTO tlog VALUES (NEW.id); RETURN NEW; END; $$ LANGUAGE plpgsql;
        CREATE TRIGGER tr AFTER INSERT ON seed FOR EACH ROW EXECUTE FUNCTION f_log();
        INSERT INTO seed (v) VALUES ('trig');
      `)
      await pg.query(
        `SELECT length(string_agg(pad, '')) FROM balloon WHERE g <= 10000`,
      )
      expect(pg.Module.HEAPU8.byteLength).toBeGreaterThan(initialHeap)

      // Plain read of an un-preloaded .so must NOT trip the loader guard
      const soPath = `${PGlite.paths.PG_ROOT}/lib/postgresql/utf8_and_win.so`
      expect(pg.Module.FS.readFile(soPath).byteLength).toBeGreaterThan(0)
      // Failed LOAD must also NOT trip the loader guard
      await expect(
        pg.exec(`LOAD '$libdir/does_not_exist_xyz';`),
      ).rejects.toThrow()

      await pg.restore(snap)
      expect((await pg.query('SELECT * FROM seed')).rows).toEqual([
        { id: 1, v: 'ok' },
      ])
      await expect(pg.query('SELECT * FROM balloon')).rejects.toThrow()
      // Preloaded extension and PL/pgSQL/FTS remain usable after restore
      await pg.exec(`
        CREATE EXTENSION pg_trgm;
        CREATE FUNCTION add1(x INT) RETURNS INT AS $$ BEGIN RETURN x + 1; END; $$ LANGUAGE plpgsql;
      `)
      expect(
        (
          await pg.query(
            `SELECT add1(41) AS n, to_tsvector('english', 'running')::text AS t, similarity('ab', 'ab') AS s`,
          )
        ).rows[0],
      ).toEqual({ n: 42, t: `'run':1`, s: 1 })

      // Taking a new snapshot after plain FS.readFile, then running actual LOAD must still reject restore
      const snapAfterRead = await pg.snapshot()
      await pg.exec(`LOAD '$libdir/utf8_and_win';`)
      await expect(pg.restore(snapAfterRead)).rejects.toThrow(
        /dynamically loaded/,
      )
      // New snapshot taken AFTER actual LOAD restores cleanly
      const snapAfterLoad = await pg.snapshot()
      await pg.exec('CREATE TABLE after_load (x INT);')
      await pg.restore(snapAfterLoad)
      await expect(pg.query('SELECT * FROM after_load')).rejects.toThrow()

      snap.dispose()
      snapAfterRead.dispose()
      snapAfterLoad.dispose()
    } finally {
      await pg.close()
    }
  })

  it('rejects unsupported FS, active/managed transactions, foreign/disposed handles, and awaits async extension hooks', async () => {
    let extState = 1
    let releaseRestore
    const asyncExt = {
      name: 'async-ext',
      setup: async () => ({
        snapshot: () => {
          const captured = extState
          return async () => {
            await new Promise((r) => {
              releaseRestore = r
            })
            extState = captured
          }
        },
      }),
    }

    const dir = mkdtempSync(path.join(tmpdir(), 'pglite-snap-nodefs-'))
    const nodePg = await PGlite.create(dir)
    const pg1 = await PGlite.create({ extensions: { asyncExt } })
    const pg2 = await PGlite.create()
    try {
      await expect(nodePg.snapshot()).rejects.toThrow(/MemoryFS/)
      const snap = await pg1.snapshot()
      await expect(nodePg.restore(snap)).rejects.toThrow(/MemoryFS/)
      await expect(pg2.restore(snap)).rejects.toThrow(
        /does not belong|disposed/,
      )

      // Raw BEGIN and managed pg.transaction() must both reject without deadlocking
      await pg1.exec('BEGIN;')
      await expect(pg1.snapshot()).rejects.toThrow(/transaction is active/)
      await pg1.exec('ROLLBACK;')
      await pg1.transaction(async () => {
        await expect(pg1.snapshot()).rejects.toThrow(/transaction is active/)
      })

      // Async extension restore hook must complete before pg.restore() resolves
      extState = 2
      let restored = false
      const restorePromise = pg1.restore(snap).then(() => {
        restored = true
      })
      await new Promise((r) => setTimeout(r, 20))
      expect(restored).toBe(false)
      releaseRestore()
      await restorePromise
      expect(extState).toBe(1)

      // Concurrent query + restore serializes cleanly
      await pg2.exec('CREATE TABLE c (v INT); INSERT INTO c VALUES (0);')
      const snap2 = await pg2.snapshot()
      const [, , res] = await Promise.all([
        pg2.exec('UPDATE c SET v = 9;'),
        pg2.restore(snap2),
        pg2.query('SELECT v FROM c;'),
      ])
      expect(res.rows[0].v).toBe(0)

      snap.dispose()
      snap.dispose()
      await expect(pg1.restore(snap)).rejects.toThrow(
        /does not belong|disposed/,
      )
      snap2.dispose()
    } finally {
      await nodePg.close()
      await pg1.close()
      await pg2.close()
      rmSync(dir, { recursive: true, force: true })
    }
  })
})
