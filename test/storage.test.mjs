import fs from 'node:fs'
import { syncBuiltinESMExports } from 'node:module'
import assert from 'node:assert/strict'
import { test } from 'node:test'
import { mkdtempSync, rmSync, readFileSync, writeFileSync, appendFileSync, statSync } from 'node:fs'
import { spawnSync } from 'node:child_process'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { openDatabase } from '../dist/index.js'
function fixture(t) {
  const path = mkdtempSync(join(tmpdir(), 'cql-test-'))
  const handles = []
  t.after(() => {
    for (const db of handles) db.close()
    rmSync(path, { force: true, recursive: true })
  })
  const open = (clock) => {
    const db = openDatabase({ path, clock })
    handles.push(db)
    return db
  }
  const db = open()
  db.execute(
    "CREATE KEYSPACE ks WITH replication={'class':'SimpleStrategy','replication_factor':1}",
  )
  db.execute('CREATE TABLE ks.t(k int PRIMARY KEY,v text)')
  return { path, open, db, file: join(path, 'data.cql') }
}
test('replay and checkpoint preserve schema, timestamps, batches and binary data', (t) => {
  const { open, db, file } = fixture(t)
  db.execute('ALTER TABLE ks.t ADD b blob')
  for (let i = 0; i < 40; i++)
    db.execute('INSERT INTO ks.t(k,v,b) VALUES (1,?,?) USING TIMESTAMP ?', [
      'text' + i,
      Buffer.from([i]),
      i + 1,
    ])
  db.batch([
    { cql: "INSERT INTO ks.t(k,v) VALUES (2,'foo')" },
    { cql: 'DELETE FROM ks.t USING TIMESTAMP 50 WHERE k=3' },
  ])
  db.close()
  const next = open()
  assert.deepEqual(next.execute('SELECT * FROM ks.t WHERE k=1').rows, [
    { k: 1, v: 'text39', b: Buffer.from([39]) },
  ])
  const size = statSync(file).size
  next.checkpoint()
  assert.ok(statSync(file).size < size)
  next.execute("INSERT INTO ks.t(k,v) VALUES (3,'old') USING TIMESTAMP 20")
  next.execute("INSERT INTO ks.t(k,v) VALUES (4,'new')")
  next.close()
  const last = open()
  assert.deepEqual(
    last
      .execute('SELECT k FROM ks.t')
      .rows.map((x) => x.k)
      .sort(),
    [1, 2, 4],
  )
  assert.equal(last.execute('SELECT b FROM ks.t WHERE k=1').rows[0].b[0], 39)
})
test('writer exclusion, idempotent close, and stale process recovery', (t) => {
  const { db, open, path } = fixture(t)
  assert.throws(() => open(), /EEXIST|locked/)
  db.close()
  db.close()
  assert.throws(() => db.execute('select * from ks.t'), /closed/)
  const child = spawnSync(
    process.execPath,
    [
      '--input-type=module',
      '-e',
      `
 import {openDatabase} from './dist/index.js'
 const d=openDatabase({path:process.argv[1]})
 d.execute("INSERT INTO ks.t(k,v) values (10,'ok')")
 process.kill(process.pid,'SIGKILL')`,
      path,
    ],
    { encoding: 'utf8' },
  )
  assert.equal(child.signal, 'SIGKILL', child.stderr)
  assert.deepEqual(open().execute('SELECT * FROM ks.t').rows, [{ k: 10, v: 'ok' }])
})
test('truncated final batch is discarded atomically and subsequent writes survive', (t) => {
  const { db, file, open } = fixture(t)
  const before = statSync(file).size
  db.batch([1, 2, 3].map((k) => ({ cql: 'INSERT INTO ks.t(k) VALUES (?)', params: [k] })))
  db.close()
  const full = readFileSync(file)
  for (const n of [1, 8, 15, 16, 24, full.length - before - 1]) {
    writeFileSync(file, full.subarray(0, before + n))
    const d = open()
    assert.deepEqual(d.execute('SELECT * FROM ks.t').rows, [])
    assert.equal(statSync(file).size, before)
    d.close()
  }
  const d = open()
  d.execute("INSERT INTO ks.t(k,v) VALUES (4,'ok')")
  d.close()
  appendFileSync(file, Buffer.from([1, 2, 3]))
  assert.deepEqual(open().execute('SELECT * FROM ks.t').rows, [{ k: 4, v: 'ok' }])
})
test('checksum errors surface without rewriting the journal', (t) => {
  const { db, file, open } = fixture(t)
  db.close()
  const data = readFileSync(file)
  for (const pos of [0, 5, 12, data.length - 1]) {
    const corrupt = Buffer.from(data)
    corrupt[pos] ^= 1
    writeFileSync(file, corrupt)
    assert.throws(() => open(), /Corrupt journal/)
    assert.deepEqual(readFileSync(file), corrupt)
  }
  writeFileSync(file, data)
  assert.deepEqual(open().execute('SELECT * FROM ks.t').rows, [])
})
test('expiration uses absolute time across restarts', (t) => {
  const { db, open } = fixture(t)
  db.close()
  const d = open(() => 1000)
  d.execute("INSERT INTO ks.t(k,v) VALUES (1,'short') USING TTL 2")
  d.close()
  const live = open(() => 2000)
  assert.equal(live.execute('SELECT ttl(v) AS ttl FROM ks.t').rows[0].ttl, 1)
  live.close()
  assert.deepEqual(open(() => 3000).execute('SELECT * FROM ks.t').rows, [])
})

test('a restart in the same millisecond keeps automatic timestamps monotonic', (t) => {
  const { db, open } = fixture(t)
  db.close()
  const clock = () => 5000
  for (const [i, v] of ['z', 'm', 'a'].entries()) {
    const d = open(clock)
    d.execute('INSERT INTO ks.t(k,v) VALUES (1,?)', [v])
    assert.deepEqual(d.execute('SELECT v,writetime(v) AS stamp FROM ks.t').rows, [
      { v, stamp: 5000000n + BigInt(i) },
    ])
    if (i === 1) d.checkpoint()
    d.close()
  }
})

function withFault(t, method, implementation, run) {
  const mock = t.mock.method(fs, method, implementation)
  syncBuiltinESMExports()
  try {
    run()
  } finally {
    mock.mock.restore()
    syncBuiltinESMExports()
  }
}
test('a failed append rolls a partial record and all staged rows back', (t) => {
  const { db, open, file } = fixture(t)
  db.execute("INSERT INTO ks.t(k,v) VALUES (1,'committed')")
  db.execute('CREATE INDEX ON ks.t(v)')
  const lookup = 'SELECT k FROM ks.t WHERE v=?'
  assert.deepEqual(db.execute(lookup, ['committed']).rows, [{ k: 1 }])
  const length = statSync(file).size
  const original = fs.writeSync
  let calls = 0
  withFault(
    t,
    'writeSync',
    (fd, data, offset) => {
      if (calls++ === 0) return original(fd, data, offset, 17)
      throw new Error('simulated disk full')
    },
    () => {
      assert.throws(
        () =>
          db.batch([
            { cql: "INSERT INTO ks.t(k,v) VALUES (2,'extra')" },
            { cql: "UPDATE ks.t SET v='failed' WHERE k=1" },
          ]),
        /disk full/,
      )
    },
  )
  assert.equal(calls, 2)
  assert.deepEqual(db.execute(lookup, ['committed']).rows, [{ k: 1 }])
  for (const v of ['extra', 'failed']) assert.deepEqual(db.execute(lookup, [v]).rows, [])
  assert.equal(statSync(file).size, length)
  assert.deepEqual(db.execute('SELECT * FROM ks.t').rows, [{ k: 1, v: 'committed' }])
  assert.throws(() => db.execute('DELETE FROM ks.t WHERE k=1'), /Reopen/)
  db.close()
  assert.deepEqual(open().execute('SELECT * FROM ks.t').rows, [{ k: 1, v: 'committed' }])
})
test('failed checkpoint replacement keeps the previous journal writable', (t) => {
  const { db, open, path } = fixture(t)
  db.execute("INSERT INTO ks.t(k,v) VALUES (1,'committed')")
  withFault(
    t,
    'renameSync',
    () => {
      throw new Error('simulated rename failure')
    },
    () => {
      assert.throws(() => db.checkpoint(), /rename failure/)
    },
  )
  assert.deepEqual(fs.readdirSync(path).sort(), ['data.cql', 'writer.lock'])
  db.execute("INSERT INTO ks.t(k,v) VALUES (2,'after')")
  db.close()
  assert.deepEqual(
    open()
      .execute('SELECT v FROM ks.t')
      .rows.map((r) => r.v)
      .sort(),
    ['after', 'committed'],
  )
})

test('an indexed page resumes after checkpoint, replay and a process boundary', (t) => {
  const { db, open, path } = fixture(t)
  db.execute('CREATE INDEX ON ks.t(v)')
  for (let k = 0; k < 16; k++) db.execute('INSERT INTO ks.t(k,v) VALUES (?,?)', [k, 'match'])
  const q = 'SELECT k FROM ks.t WHERE v=?'
  const all = db.execute(q, ['match']).rows
  const first = db.page(q, ['match'], { pageSize: 4 })
  assert.deepEqual(first.rows, all.slice(0, 4))
  db.checkpoint()
  db.execute("INSERT INTO ks.t(k,v) VALUES (16,'other')")
  db.close()
  const child = spawnSync(
    process.execPath,
    [
      '--input-type=module',
      '-e',
      `
    import {openDatabase} from './dist/index.js'
    const db=openDatabase({path:process.argv[1]})
    const page=db.page(process.argv[2],['match'],{pageSize:6,pageState:Buffer.from(process.argv[3],'base64')})
    console.log(JSON.stringify([page.rows,page.pageState.toString('base64')]))
    db.close()
  `,
      path,
      q,
      first.pageState.toString('base64'),
    ],
    { encoding: 'utf8' },
  )
  assert.equal(child.status, 0, child.stderr)
  const [rows, state] = JSON.parse(child.stdout)
  assert.deepEqual(rows, all.slice(4, 10))
  const last = open().page(q, ['match'], { pageSize: 8, pageState: Buffer.from(state, 'base64') })
  assert.deepEqual(last.rows, all.slice(10))
  assert.equal(last.pageState, undefined)
})

test('one journal frame persists ordered stream rows and progress through snapshots and restart', (t) => {
  const { open, db, file } = fixture(t)
  db.close()
  const clock = () => 7000
  const first = open(clock)
  const s = first.session('ks')
  const start = s.readStreamCheckpoint('t', 'kafka')
  const insert = (v) => ({ cql: 'INSERT INTO t (k,v) VALUES (1,?)', params: [v] })
  const before = statSync(file).size
  assert.equal(s.commitStreamBatch('t', 'kafka', start, '2', [insert('z'), insert('a')]), true)
  const bytes = readFileSync(file)
  assert.equal(bytes.readUInt32BE(before + 4) + before + 16, bytes.length)
  first.close()
  const resumed = open(clock)
  const next = resumed.session('ks')
  const token = next.readStreamCheckpoint('t', 'kafka')
  assert.deepEqual(token, { tableId: start.tableId, value: '2' })
  assert.deepEqual(next.execute('SELECT v, writetime(v) AS stamp FROM t').rows, [
    { v: 'a', stamp: 7000001n },
  ])
  next.execute('ALTER TABLE t ADD x int')
  next.execute('CREATE INDEX ON t(v)')
  assert.equal(next.commitStreamBatch('t', 'kafka', token, '3', []), true)
  resumed.checkpoint()
  resumed.close()
  const restored = open(clock)
  const after = restored.session('ks')
  const saved = { tableId: start.tableId, value: '3' }
  assert.deepEqual(after.readStreamCheckpoint('t', 'kafka'), saved)
  assert.equal(after.commitStreamBatch('t', 'kafka', saved, '4', [insert('A')]), true)
  assert.deepEqual(after.execute("SELECT writetime(v) AS stamp FROM t WHERE v='A'").rows, [
    { stamp: 7000002n },
  ])
  after.execute('TRUNCATE t')
  restored.close()
  assert.deepEqual(open().session('ks').readStreamCheckpoint('t', 'kafka'), start)
})

test('recovering a torn stream frame drops both its rows and its offset', (t) => {
  const { db, file, open } = fixture(t)
  const s = db.session('ks')
  const start = s.readStreamCheckpoint('t', 'orders')
  const first = { cql: "INSERT INTO t(k,v) VALUES (1,'saved')" }
  s.commitStreamBatch('t', 'orders', start, '1', [first])
  const token = s.readStreamCheckpoint('t', 'orders')
  const length = statSync(file).size
  s.commitStreamBatch('t', 'orders', token, '3', [
    { cql: 'DELETE FROM t WHERE k=1' },
    { cql: "INSERT INTO t(k,v) VALUES (2,'extra')" },
  ])
  db.close()
  const bytes = readFileSync(file)
  for (const end of [length + 8, length + 16, bytes.length - 1]) {
    writeFileSync(file, bytes.subarray(0, end))
    const next = open()
    const reader = next.session('ks')
    assert.equal(statSync(file).size, length)
    assert.deepEqual(reader.readStreamCheckpoint('t', 'orders'), token)
    assert.deepEqual(reader.execute('SELECT * FROM t').rows, [{ k: 1, v: 'saved' }])
    next.close()
  }
})

test('a stream journal sync failure rolls back both mutations and progress', (t) => {
  const { db, file, open } = fixture(t)
  const s = db.session('ks')
  const token = s.readStreamCheckpoint('t', 'orders')
  const length = statSync(file).size
  const original = fs.fsyncSync
  let failed = false
  withFault(
    t,
    'fsyncSync',
    (fd) => {
      if (failed) return original(fd)
      failed = true
      throw new Error('simulated sync failure')
    },
    () => {
      assert.throws(
        () =>
          s.commitStreamBatch('t', 'orders', token, '2', [
            { cql: "INSERT INTO t(k,v) VALUES (1,'staged')" },
            { cql: "INSERT INTO t(k,v) VALUES (2,'also staged')" },
          ]),
        /simulated sync failure/,
      )
    },
  )
  assert.equal(statSync(file).size, length)
  assert.deepEqual(s.readStreamCheckpoint('t', 'orders'), token)
  assert.deepEqual(s.execute('SELECT * FROM t').rows, [])
  db.close()
  const next = open().session('ks')
  assert.deepEqual(next.readStreamCheckpoint('t', 'orders'), token)
  assert.deepEqual(next.execute('SELECT * FROM t').rows, [])
  assert.equal(next.commitStreamBatch('t', 'orders', token, '2', []), true)
})

test('a checkpoint-only frame stays small when the table has many rows and stream keys', (t) => {
  const { db, file } = fixture(t)
  const s = db.session('ks')
  const start = s.readStreamCheckpoint('t', 'orders')
  const before = statSync(file).size
  s.commitStreamBatch('t', 'orders', start, 'a', [])
  const firstSize = statSync(file).size - before
  const rows = Array.from({ length: 500 }, (_, k) => ({
    cql: 'INSERT INTO t (k,v) VALUES (?,?)',
    params: [k, 'x'.repeat(256)],
  }))
  s.commitStreamBatch('t', 'bulk', start, 'done', rows)
  for (let i = 0; i < 20; i++) s.commitStreamBatch('t', 'other-' + i, start, 'x'.repeat(100), [])
  const length = statSync(file).size
  assert.equal(
    s.commitStreamBatch('t', 'orders', s.readStreamCheckpoint('t', 'orders'), 'b', []),
    true,
  )
  assert.ok(firstSize < 256)
  assert.ok(statSync(file).size - length <= firstSize + 16)
})
