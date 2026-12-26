import assert from 'node:assert/strict'
import test from 'node:test'
import { openDatabase, CqlError } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import cassandra from 'cassandra-driver'
function setup(t) {
  const db = openDatabase()
  t.after(() => db.close())
  db.execute(
    "CREATE KEYSPACE app WITH replication={'class':'SimpleStrategy','replication_factor':1}",
  )
  db.execute('USE app')
  db.execute(
    'CREATE TABLE logs(p int,b int,c int,v text,n int static, PRIMARY KEY(p,b,c)) WITH CLUSTERING ORDER BY (b ASC,c DESC)',
  )
  return db
}
function pages(db, cql, params = [], pageSize = 3) {
  const rows = []
  let pageState
  do {
    const result = db.page(cql, params, { pageState, pageSize })
    assert.ok(result.rows.length <= pageSize)
    if (pageState) assert.ok(result.rows.length, 'unexpected extra page')
    rows.push(...result.rows)
    assert.ok(rows.length < 5000, 'looping page state')
    pageState = result.pageState
  } while (pageState)
  return rows
}
const insert = 'INSERT INTO logs (p,b,c,v) VALUES (?,?,?,?)'
function seed(db) {
  for (const p of [5, 2, 0, 3, 1, 4]) {
    for (const b of [1, 0, 2])
      for (const c of [2, -1, 4, 0, 3, 1]) db.execute(insert, [p, b, c, c % 2 ? 'odd' : 'even'])
  }
  db.execute('UPDATE logs SET n=3 WHERE p=6')
}
test('range seeks respect signed values, compound keys, mixed clustering order and every bound', (t) => {
  const db = setup(t)
  seed(db)
  for (const dir of ['ASC', 'DESC']) {
    for (const lo of ['>', '>='])
      for (const hi of ['<', '<=']) {
        const q =
          'SELECT c FROM logs WHERE p=? AND b=? AND c' + lo + '? AND c' + hi + '? ORDER BY c ' + dir
        const expected = [-1, 0, 1, 2, 3, 4].filter(
          (x) => (lo === '>' ? x > 0 : x >= 0) && (hi === '<' ? x < 3 : x <= 3),
        )
        if (dir === 'DESC') expected.reverse()
        assert.deepEqual(
          pages(db, q, [1, 1, 0, 3], 1).map((r) => r.c),
          expected,
        )
        assert.deepEqual(pages(db, q, [1, 1, 3, 0], 2), [])
      }
  }
  const q = 'SELECT b,c FROM logs WHERE p=1 AND b>=1 ORDER BY b DESC, c ASC LIMIT 8'
  assert.deepEqual(
    pages(db, q, [], 2),
    [2, 1].flatMap((b) => [-1, 0, 1, 2, 3, 4].map((c) => ({ b, c }))).slice(0, 8),
  )
})
test('page boundaries preserve DISTINCT, LIMIT, grouping, scans, filters, index and IN ordering', (t) => {
  const db = setup(t)
  seed(db)
  db.execute('CREATE INDEX ON logs(v)')
  db.execute('DELETE FROM logs WHERE p=5 AND b=1 AND c>=2')
  for (const q of [
    'SELECT * FROM logs',
    'SELECT p,b,c FROM logs PER PARTITION LIMIT 4 LIMIT 14',
    'SELECT DISTINCT p,n FROM logs',
    'SELECT p,b,count(*) AS size FROM logs GROUP BY p,b PER PARTITION LIMIT 2 LIMIT 7',
    'SELECT p,count(*) FROM logs GROUP BY p',
    'SELECT * FROM logs WHERE p IN (3,5,3,1) ORDER BY b DESC,c ASC LIMIT 22',
    'SELECT b FROM logs WHERE p=1 AND b IN (0,1,1,2) AND c IN (-1,2,3)',
    'SELECT c FROM logs WHERE p=3 AND b=1 AND c>=-1 AND c<=4 LIMIT 5',
    'SELECT p FROM logs WHERE token(p)>=token(1) LIMIT 40',
    "SELECT b FROM logs WHERE v='odd' PER PARTITION LIMIT 5",
    "SELECT p FROM logs WHERE v='even' AND c>=2 ALLOW FILTERING",
    "SELECT count(*) AS total FROM logs WHERE v='even'",
    "SELECT * FROM logs WHERE v='unknown'",
  ]) {
    const expected = db.execute(q).rows
    for (const size of [1, 2, 5, 12, 99])
      assert.deepEqual(pages(db, q, [], size), expected, q + ' size ' + size)
  }
})
test('key-based continuation handles intervening inserts and deletes with a changed page size', (t) => {
  const db = setup(t)
  for (const c of [0, 2, 4, 6, 8]) db.execute(insert, [1, 0, c, 'x'])
  const q = 'SELECT c FROM logs WHERE p=? AND b=0 ORDER BY c ASC LIMIT 5'
  const first = db.page(q, [1], { pageSize: 2 })
  assert.deepEqual(first.rows, [{ c: 0 }, { c: 2 }])
  db.execute('DELETE FROM logs WHERE p=1 AND b=0 AND c<=2')
  for (const c of [1, 3]) db.execute(insert, [1, 0, c, 'y'])
  const last = db.session('app').page(q, [1], { pageState: first.pageState, pageSize: 10 })
  assert.deepEqual(last.rows, [{ c: 3 }, { c: 4 }, { c: 6 }])
  assert.equal(last.pageState, undefined)
  for (const args of [
    [q, [2]],
    [q.replace('ASC', 'DESC'), [1]],
    ['DELETE FROM logs WHERE p=?', [1]],
  ]) {
    assert.throws(() => db.page(...args, { pageState: first.pageState, pageSize: 2 }), CqlError)
  }
  const damaged = Buffer.from(first.pageState)
  damaged[damaged.length - 1] ^= 1
  assert.throws(() => db.page(q, [1], { pageState: damaged, pageSize: 2 }), /paging state/)
  for (const pageSize of [0, -1, 1.5, Infinity])
    assert.throws(() => db.page(q, [1], { pageSize }), CqlError)
  db.execute('DROP TABLE logs')
  db.execute('CREATE TABLE logs(p int,b int,c int,PRIMARY KEY(p,b,c))')
  assert.throws(() => db.page(q, [1], { pageState: first.pageState, pageSize: 2 }), /paging state/)
})
test('ordered caches stay coherent after insertion, replacement, rollback and schema edits', (t) => {
  const db = setup(t)
  seed(db)
  const q = 'SELECT b,c,v FROM logs WHERE p=2 LIMIT 4'
  db.execute(q)
  db.execute('SELECT * FROM logs LIMIT 1')
  db.execute(insert, [2, 0, 8, 'first'])
  db.execute(insert, [2, 0, 8, 'replacement'])
  db.execute(insert, [12, 0, 0, 'new'])
  assert.deepEqual(db.execute(q).rows[0], { b: 0, c: 8, v: 'replacement' })
  assert.equal(db.execute('SELECT count(*) FROM logs').rows[0].count, 111n)
  db.execute('CREATE TABLE reject(k text PRIMARY KEY)')
  assert.throws(() =>
    db.batch([
      { cql: insert, params: [2, 0, 9, 'rolled back'] },
      { cql: insert, params: [14, 0, 2, 'rolled back'] },
      { cql: "INSERT INTO reject(k) VALUES ('')" },
    ]),
  )
  assert.deepEqual(
    db.execute(q).rows.map((r) => r.c),
    [8, 4, 3, 2],
  )
  assert.equal(db.execute('SELECT count(*) FROM logs').rows[0].count, 111n)
  db.execute('ALTER TABLE logs ADD active boolean')
  db.execute(insert, [2, 0, 10, 'ten'])
  assert.deepEqual(
    db.execute(q).rows.map((r) => r.c),
    [10, 8, 4, 3],
  )
})
test('token ordering and binary bounds agree with an independent sorted reference', (t) => {
  const db = setup(t)
  db.execute('CREATE TABLE composite(x int,y text,n int,PRIMARY KEY((x,y)))')
  for (let i = 0; i < 100; i++)
    db.execute('INSERT INTO composite(x,y,n) VALUES(?,?,?)', [
      i % 10,
      'text' + Math.floor(i / 10),
      i,
    ])
  const all = db
    .execute('SELECT token(x,y) AS tok,n FROM composite')
    .rows.sort((a, b) => (a.tok < b.tok ? -1 : 1))
  const expected = all.filter((r) => [12, 18, 62, 68].includes(r.n))
  assert.deepEqual(
    db.execute(
      "SELECT token(x,y) AS tok,n FROM composite WHERE x IN (2,8,2) AND y IN ('text6','text1')",
    ).rows,
    expected,
  )
  assert.deepEqual(
    pages(
      db,
      'SELECT token(x,y) AS tok,n FROM composite WHERE token(x,y)>? AND token(x,y)<=?',
      [all[15].tok, all[75].tok],
      4,
    ),
    all.slice(16, 76),
  )
})
test('driver continuation seeks beyond a deleted last key and works on another connection', async (t) => {
  const db = setup(t)
  for (let c = 0; c < 6; c++) db.execute(insert, [1, 1, c, 'x'])
  const server = await startServer({ port: 0, database: db })
  const clients = [0, 1].map(
    () =>
      new cassandra.Client({
        contactPoints: [server.host + ':' + server.port],
        localDataCenter: 'datacenter1',
      }),
  )
  try {
    const q = 'SELECT c FROM app.logs WHERE p=? AND b=1'
    const first = await clients[0].execute(q, [1], { prepare: true, fetchSize: 2 })
    assert.deepEqual(
      first.rows.map((r) => r.c),
      [5, 4],
    )
    db.execute('DELETE FROM logs WHERE p=1 AND b=1 AND c>=4')
    const second = await clients[1].execute(q, [1], {
      prepare: true,
      fetchSize: 4,
      pageState: first.pageState,
    })
    assert.deepEqual(
      second.rows.map((r) => r.c),
      [3, 2, 1, 0],
    )
    assert.ok(!second.pageState)
  } finally {
    await Promise.all(clients.map((c) => c.shutdown()))
    await server.close()
  }
})

test('dense index scans preserve token and clustering order, counts and nulls', (t) => {
  const db = setup(t)
  for (let p = 0; p < 128; p++) {
    for (let c = 0; c < (p === 0 ? 160 : 2); c++)
      db.execute(insert, [p, 0, c, (p + c) % 5 === 0 ? null : 'common'])
  }
  const q = "SELECT p,c FROM logs WHERE v='common'"
  const scan = db.execute(q + ' ALLOW FILTERING').rows
  const count = 'SELECT count(*) AS total,count(v) AS present FROM logs'
  assert.deepEqual(db.execute(count).rows, [{ total: 414n, present: BigInt(scan.length) }])
  db.execute('CREATE INDEX ON logs(v)')
  assert.deepEqual(pages(db, q, [], 7), scan)
  assert.deepEqual(pages(db, q + ' LIMIT 73', [], 16), scan.slice(0, 73))
  db.execute('DELETE FROM logs WHERE p=0 AND b=0 AND c>=123')
  db.execute(insert, [0, 0, 180, 'common'])
  db.execute(insert, [4, 0, 0, 'rare'])
  const updated = scan.filter(({ p, c }) => !((p === 0 && c >= 123) || (p === 4 && c === 0)))
  updated.splice(
    updated.findIndex((r) => r.p === 0),
    0,
    { p: 0, c: 180 },
  )
  assert.deepEqual(pages(db, q, [], 11), updated)
  assert.deepEqual(db.execute(count + " WHERE v='common'").rows, [
    { total: BigInt(updated.length), present: BigInt(updated.length) },
  ])
})

test('cached CQL resolves the active session and schema on each call', (t) => {
  const db = setup(t)
  db.execute(
    "CREATE KEYSPACE other WITH replication={'class':'SimpleStrategy','replication_factor':1}",
  )
  const a = db.session('app'),
    b = db.session('other')
  const put = 'INSERT INTO config(k,v) VALUES (?,?)',
    get = 'SELECT v FROM config WHERE k=?'
  a.execute('CREATE TABLE config(k int PRIMARY KEY,v text)')
  b.execute('CREATE TABLE config(k int PRIMARY KEY,v int)')
  a.execute(put, [1, 'word'])
  b.execute(put, [1, 100])
  assert.deepEqual(a.execute(get, [1]).rows, [{ v: 'word' }])
  assert.deepEqual(b.execute(get, [1]).rows, [{ v: 100 }])
  b.execute('DROP TABLE config')
  b.execute('CREATE TABLE config(k text PRIMARY KEY,v boolean)')
  b.execute(put, ['x', true])
  assert.deepEqual(b.execute(get, ['x']).rows, [{ v: true }])
  assert.deepEqual(a.execute(get, [1]).rows, [{ v: 'word' }])
})
