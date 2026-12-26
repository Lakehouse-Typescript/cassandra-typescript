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
