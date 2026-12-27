import test from 'node:test'
import assert from 'node:assert/strict'
import { openDatabase, UNSET, CqlError } from '../dist/index.js'

function setup(t, options) {
  const db = openDatabase(options)
  t.after(() => db.close())
  db.execute(
    "CREATE KEYSPACE app WITH replication={'class':'SimpleStrategy','replication_factor':1}",
  )
  db.execute('USE app')
  db.execute(
    'CREATE TABLE logs (org text, d int, i int, label text, n bigint, owner text static, PRIMARY KEY ((org,d),i)) WITH CLUSTERING ORDER BY (i DESC)',
  )
  return db
}
const insert = 'INSERT INTO logs (org,d,i,label,n) VALUES (?,?,?,?,?)'
const get = "SELECT * FROM logs WHERE org='a' AND d=1"
test('quoted names, comments, escaped quotes and independent sessions', (t) => {
  const db = setup(t),
    other = db.session()
  db.execute('CREATE TABLE "Table" ("A" text PRIMARY KEY, "__proto__" text)')
  db.execute(
    `/* head */ INSERT INTO "Table" ("A","__proto__") VALUES ('it''s; --','ok'); // comment`,
  )
  assert.throws(() => other.execute('SELECT * FROM "Table"'), CqlError)
  const row = other.execute('SELECT * FROM app."Table"').rows[0]
  assert.equal(row.A, "it's; --")
  assert.equal(row.__proto__, 'ok')
  assert.equal(Object.getPrototypeOf(row), Object.prototype)
  assert.throws(() => db.execute('DROP TABLE logs; DROP TABLE "Table"'), CqlError)
  assert.deepEqual(db.execute(get).rows, [])
})
test('clustering slices, IN, distinct, limits, aliases and aggregation', (t) => {
  const db = setup(t)
  for (let i = -2; i <= 3; i++) db.execute(insert, ['a', 1, i, 'row', BigInt(i)])
  db.execute(insert, ['a', 2, 5, 'extra', 3n])
  db.execute("UPDATE logs SET owner='user' WHERE org='a' AND d=1")
  assert.deepEqual(
    db.execute(get + ' AND i>=? AND i<? ORDER BY i ASC LIMIT ?', [0, 3, 2]).rows.map((x) => x.i),
    [0, 1],
  )
  assert.deepEqual(
    db.execute(get + ' AND i IN ?', [[2, 1, -2]]).rows.map((x) => x.i),
    [2, 1, -2],
  )
  assert.deepEqual(
    db.execute(get + ' AND i IN (?,?)', [1, 3]).rows.map((x) => x.owner),
    ['user', 'user'],
  )
  assert.equal(db.execute('SELECT DISTINCT org,d,owner FROM logs').rows.length, 2)
  assert.equal(db.execute('SELECT * FROM logs PER PARTITION LIMIT 2').rows.length, 3)
  assert.deepEqual(
    db.execute(
      "SELECT count(*),sum(n),min(i),max(i),avg(i) AS mean FROM logs WHERE org='a' AND d=1",
    ).rows,
    [{ count: 6n, 'system.sum(n)': 3n, 'system.min(i)': -2, 'system.max(i)': 3, mean: 0 }],
  )
  assert.deepEqual(db.execute('SELECT label AS l FROM logs WHERE i=5 ALLOW FILTERING').rows, [
    { l: 'extra' },
  ])
})
test('timestamps reconcile independently, deletes win ties, range deletes cover future arrivals', (t) => {
  const db = setup(t)
  const update = "UPDATE logs USING TIMESTAMP ? SET label=? WHERE org='a' AND d=1 AND i=?"
  for (const x of [
    [10, 'a', 1],
    [9, 'stale', 1],
    [10, 'z', 1],
    [10, 'b', 1],
  ])
    db.execute(update, x)
  assert.equal(db.execute(get).rows[0].label, 'z')
  db.execute("DELETE label FROM logs USING TIMESTAMP 10 WHERE org='a' AND d=1 AND i=1")
  db.execute(update, [10, 'equal', 1])
  assert.equal(db.execute(get).rows.length, 0)
  db.execute("DELETE FROM logs USING TIMESTAMP 20 WHERE org='a' AND d=1 AND i>=0 AND i<4")
  for (const i of [-1, 1, 3, 4]) db.execute(update, [19, 'x', i])
  assert.deepEqual(
    db.execute(get).rows.map((x) => x.i),
    [4, -1],
  )
  db.execute("DELETE FROM logs USING TIMESTAMP 30 WHERE org='a' AND d=1")
  db.execute(update, [21, 'y', 22])
  assert.equal(db.execute(get).rows.length, 0)
  db.execute(update, [31, 'new', 22])
  assert.equal(db.execute(get).rows[0].label, 'new')
})
test('TTL follows the clock per cell, including default TTL and permanent overrides', (t) => {
  let ms = 100000
  const db = setup(t, { clock: () => ms })
  db.execute('ALTER TABLE logs WITH default_time_to_live = 5')
  db.execute(insert + ' USING TIMESTAMP 400', ['a', 1, 1, 'temporary', 4n])
  db.execute("UPDATE logs USING TTL 0 AND TIMESTAMP 500 SET n=8 WHERE org='a' AND d=1 AND i=1")
  ms += 3000
  assert.deepEqual(
    db.execute("SELECT ttl(label),writetime(label),ttl(n) FROM logs WHERE org='a' AND d=1").rows,
    [{ 'ttl(label)': 2, 'writetime(label)': 400n, 'ttl(n)': null }],
  )
  ms += 2000
  db.execute("UPDATE logs USING TIMESTAMP 300 SET label='stale' WHERE org='a' AND d=1 AND i=1")
  assert.equal(db.execute(get).rows[0].label, null)
  assert.equal(db.execute(get).rows[0].n, 8n)
  db.execute("DELETE n FROM logs WHERE org='a' AND d=1 AND i=1")
  assert.equal(db.execute(get).rows.length, 0)
})
test('conditional results, nulls, UNSET and static-only partitions', (t) => {
  const db = setup(t)
  db.execute("UPDATE logs SET owner='U' WHERE org='a' AND d=1")
  assert.equal(db.execute(get).rows[0].i, null)
  assert.equal(db.execute(insert + ' IF NOT EXISTS', ['a', 1, 1, 'first', 1n]).applied, true)
  const failed = db.execute(insert + ' IF NOT EXISTS', ['a', 1, 1, 'second', 2n])
  assert.equal(failed.applied, false)
  assert.equal(failed.rows[0].owner, null)
  assert.equal(failed.rows[0].label, 'first')
  const update = "UPDATE logs SET label=?,n=? WHERE org='a' AND d=1 AND i=1 IF n=?"
  assert.deepEqual(db.execute(update, ['bad', 2, 0]).rows, [{ '[applied]': false, n: 1n }])
  assert.equal(db.execute(update, [UNSET, null, 1]).applied, true)
  assert.deepEqual(db.execute(get).rows, [
    { org: 'a', d: 1, i: 1, label: 'first', n: null, owner: 'U' },
  ])
  assert.equal(db.execute("DELETE FROM logs WHERE org='a' AND d=1 AND i=1 IF EXISTS").applied, true)
  assert.equal(db.execute(get).rows[0].owner, 'U')
})
test('numeric, binary, temporal and collection round trips isolate mutable values', (t) => {
  const db = setup(t)
  db.execute(
    'CREATE TABLE objects (id int PRIMARY KEY,b blob,z varint,amount decimal,ts timestamp,day date,x tuple<int,text>,m map<text,int>,l list<int>,s set<int>)',
  )
  const bytes = Buffer.from('ok'),
    when = new Date(1700000000123)
  db.execute('INSERT INTO objects (id,b,z,amount,ts,day,x,m,l,s) VALUES (?,?,?,?,?,?,?,?,?,?)', [
    1,
    bytes,
    -(1n << 123n),
    '123456789012345.0001',
    when,
    '2024-02-29',
    [2, 'two'],
    { a: 2 },
    [5, 3],
    [2, 1, 2],
  ])
  bytes.fill(0)
  db.execute("UPDATE objects SET m=m+{'a':3,'b':4},l=l+[4],s=s-{2} WHERE id=1")
  db.execute("UPDATE objects SET m=m-{'b'},l=l-[3] WHERE id=1")
  const row = db.execute('SELECT * FROM objects').rows[0]
  assert.deepEqual(row, {
    id: 1,
    b: Buffer.from('ok'),
    z: -(1n << 123n),
    amount: '123456789012345.0001',
    ts: when,
    day: '2024-02-29',
    x: [2, 'two'],
    m: new Map([['a', 3]]),
    l: [5, 4],
    s: new Set([1]),
  })
  row.b.fill(0)
  assert.equal(db.execute('SELECT b FROM objects').rows[0].b.toString(), 'ok')
})
test('counter deltas, schema changes, truncate and dropping a keyspace', (t) => {
  const db = setup(t)
  db.execute('CREATE TABLE counts(k int PRIMARY KEY, n counter)')
  for (const delta of [1, 2, -1]) db.execute('UPDATE counts SET n=n+? WHERE k=1', [delta])
  assert.deepEqual(db.execute('SELECT n FROM counts').rows, [{ n: 2n }])
  db.execute(insert, ['a', 1, 1, 'old', 2n])
  db.execute('ALTER TABLE logs DROP label')
  db.execute('ALTER TABLE logs ADD label int')
  assert.equal(db.execute(get).rows[0].label, null)
  db.execute('TRUNCATE TABLE logs')
  assert.equal(db.execute(get).rows.length, 0)
  db.execute('DROP KEYSPACE app')
  assert.throws(() => db.execute(get), CqlError)
})
test('invalid CQL and binding errors preserve the existing schema and data', (t) => {
  const db = setup(t)
  for (const cql of [
    "SELECT * FROM logs WHERE org='a'",
    'SELECT * FROM logs ORDER BY i ASC',
    'SELECT * FROM logs LIMIT 0',
    'INSERT INTO logs(d) VALUES (1)',
    'DELETE FROM logs',
    "UPDATE logs SET n=1 WHERE org='a' AND d=1",
    'CREATE TABLE bad (k int)',
    'CREATE TABLE bad (k int PRIMARY KEY,k int)',
    'ALTER TABLE logs DROP i',
    "SELECT label FROM logs WHERE label='x'",
    'TRUNCATE system.local',
    'DROP KEYSPACE system_schema',
    "INSERT INTO logs (org,d,i) VALUES ('a',1,2147483648)",
  ])
    assert.throws(() => db.execute(cql), CqlError, cql)
  assert.throws(() => db.execute(insert, ['a', 1, 1]), CqlError)
  assert.throws(() => db.execute(insert, ['a', 1, 1, 'x', Number.MAX_SAFE_INTEGER + 1]), CqlError)
  assert.deepEqual(db.execute(get).rows, [])
})
test('batch rollback includes previously staged row and partition edits', (t) => {
  const db = setup(t)
  db.execute('CREATE TABLE t (k text PRIMARY KEY,v int)')
  db.execute("INSERT INTO t (k,v) VALUES ('a',1)")
  assert.throws(
    () =>
      db.batch([
        { cql: "UPDATE t SET v=2 WHERE k='a'" },
        { cql: "INSERT INTO t (k,v) VALUES ('b',3)" },
        { cql: "INSERT INTO t (k,v) VALUES ('',4)" },
      ]),
    CqlError,
  )
  assert.deepEqual(db.execute('SELECT * FROM t').rows, [{ k: 'a', v: 1 }])
  db.execute(
    "BEGIN UNLOGGED BATCH UPDATE t SET v=? WHERE k='a'; INSERT INTO t(k,v) VALUES ('b',?); APPLY BATCH",
    [5, 6],
  )
  assert.deepEqual(
    db
      .execute('SELECT v FROM t')
      .rows.map((r) => r.v)
      .sort(),
    [5, 6],
  )
})

test('schema descriptions recreate types, static columns, composite keys and order', (t) => {
  const db = setup(t)
  db.execute('CREATE TYPE app.info (id int, title text)')
  db.execute('ALTER TABLE logs ADD info frozen<info>')
  db.execute('ALTER TABLE logs ADD IF NOT EXISTS info frozen<info>')
  db.execute('ALTER TABLE logs WITH default_time_to_live=60')
  const copy = openDatabase()
  t.after(() => copy.close())
  const ddl = db.execute('DESCRIBE SCHEMA').rows
  for (const row of ddl) copy.execute(row.create_statement)
  assert.deepEqual(copy.execute('DESCRIBE SCHEMA').rows, ddl)
  copy.execute("INSERT INTO app.logs (org,d,i,info) VALUES ('a',1,1,{id:4})")
  assert.deepEqual(copy.execute('SELECT info FROM app.logs').rows, [
    { info: { id: 4, title: null } },
  ])
})
test('partition tokens agree with the Apache driver for ASCII, UTF-8 and multi-block keys', async (t) => {
  const db = setup(t)
  const { Murmur3Tokenizer } = await import('cassandra-driver/lib/tokenizer.js').then(
    (m) => m.default,
  )
  const tokenizer = new Murmur3Tokenizer()
  db.execute('CREATE TABLE events(id text PRIMARY KEY, m map<text,int>)')
  for (const key of [
    'small',
    '東京',
    'ü'.repeat(12),
    'z'.repeat(31),
    '0123456789abcdef'.repeat(8),
  ]) {
    db.execute('INSERT INTO events(id,m) VALUES (?,?)', [key, { foo: 3 }])
    const expected = BigInt(tokenizer.hash(Buffer.from(key)).getValue().toString())
    assert.deepEqual(db.execute('SELECT token(id) AS t FROM events WHERE id=?', [key]).rows, [
      { t: expected },
    ])
    assert.deepEqual(db.execute('SELECT id FROM events WHERE token(id)=token(?)', [key]).rows, [
      { id: key },
    ])
  }
  assert.equal(
    db.execute('SELECT count(*) FROM events WHERE m CONTAINS KEY ? ALLOW FILTERING', ['foo'])
      .rows[0].count,
    5n,
  )
  assert.equal(
    db.execute('SELECT count(*) FROM events WHERE m CONTAINS ? ALLOW FILTERING', [4]).rows[0].count,
    0n,
  )
})
test('GROUP BY works before LIMIT and can skip equality-bound key columns', (t) => {
  const db = setup(t)
  for (const d of [1, 2]) for (const n of [1, 2, 3]) db.execute(insert, ['a', d, n, 'value', n])
  const rows = db.execute('SELECT org,d,sum(n) AS total FROM logs GROUP BY org,d').rows
  assert.deepEqual(
    rows.sort((a, b) => a.d - b.d),
    [1, 2].map((d) => ({ org: 'a', d, total: 6n })),
  )
  assert.deepEqual(
    db.execute("SELECT i,count(*) FROM logs WHERE org='a' AND d=1 GROUP BY i LIMIT 2").rows,
    [
      { i: 3, count: 1n },
      { i: 2, count: 1n },
    ],
  )
  assert.throws(() => db.execute('SELECT d,count(*) FROM logs GROUP BY d'), CqlError)
})

test('IN mutations expand multiple key columns once and keep element updates atomic', (t) => {
  const db = setup(t)
  db.execute(
    'CREATE TABLE info(k int,c int,items list<text>,props map<text,int>, PRIMARY KEY(k,c))',
  )
  db.execute("UPDATE info SET items=['a','b'],props={'x':1} WHERE k IN ? AND c IN (1,2)", [
    [1, 2, 2],
  ])
  assert.equal(db.execute('SELECT count(*) FROM info').rows[0].count, 4n)
  db.execute('UPDATE info SET items[?]=?,props[?]=? WHERE k=1 AND c=1', [1, 'c', 'y', 2])
  db.execute('DELETE items[?],props[?] FROM info WHERE k=1 AND c=1', [0, 'x'])
  assert.deepEqual(db.execute('SELECT items,props FROM info WHERE k=1 AND c=1').rows, [
    { items: ['c'], props: new Map([['y', 2]]) },
  ])
  assert.throws(() => db.execute("UPDATE info SET items[1]='d' WHERE k IN (2,1) AND c=1"), /bounds/)
  assert.deepEqual(db.execute('SELECT items FROM info WHERE k=2 AND c=1').rows, [
    { items: ['a', 'b'] },
  ])
  db.execute('DELETE FROM info WHERE k IN (1,2) AND c IN ? ', [[1, 2]])
  assert.deepEqual(db.execute('SELECT * FROM info').rows, [])
})

test('scalar literals, signed ranges, decimal ordering and time UUID generation', (t) => {
  const db = setup(t)
  db.execute(
    'CREATE TABLE scalars(k int, u timeuuid, ident uuid, f float, d double, n decimal, ip inet, b blob, flag boolean, tm time, ts timestamp, PRIMARY KEY(k,u))',
  )
  for (const n of ['100.0', '2.34', '-10.123'])
    db.execute(
      "INSERT INTO scalars (k,u,ident,f,d,n,ip,b,flag,tm,ts) VALUES (1, now(), uuid(), 1.25, -2.5, ?, '2001:db8::1', 0xff01, true, '23:59:59.999999999',currentTimestamp())",
      [n],
    )
  const rows = db.execute('SELECT * FROM scalars WHERE k=1').rows
  assert.deepEqual(
    rows.map((r) => r.n),
    ['100.0', '2.34', '-10.123'],
  )
  assert.deepEqual(
    db.execute('SELECT min(n) AS lo,max(n) AS hi,avg(d) AS mean,sum(f) AS total FROM scalars').rows,
    [{ lo: '-10.123', hi: '100.0', mean: -2.5, total: 3.75 }],
  )
  for (const row of rows) {
    assert.equal(row.u[14], '1')
    assert.equal(row.ident[14], '4')
    assert.deepEqual(row.b, Buffer.from([255, 1]))
    assert.equal(row.flag, true)
    assert.equal(row.ip, '2001:db8:0:0:0:0:0:1')
    assert.equal(row.tm, 86399999999999n)
    assert.ok(row.ts instanceof Date)
  }
  db.execute('CREATE TABLE bounds(k tinyint PRIMARY KEY, n smallint, d date, a ascii)')
  db.execute("INSERT INTO bounds(k,n,d,a) VALUES (-128,32767,'2000-02-29','ASCII')")
  for (const [k, n, d, a] of [
    [128, 1, '2000-01-01', 'x'],
    [0, -32769, '2000-01-01', 'x'],
    [0, 1, '2023-02-29', 'x'],
    [0, 1, '2000-01-01', 'é'],
  ]) {
    assert.throws(
      () => db.execute('INSERT INTO bounds(k,n,d,a) VALUES (?,?,?,?)', [k, n, d, a]),
      CqlError,
    )
  }
  assert.deepEqual(db.execute('SELECT * FROM bounds').rows, [
    { k: -128, n: 32767, d: '2000-02-29', a: 'ASCII' },
  ])
})

test('double averages stay finite when the intermediate sum overflows', (t) => {
  const db = setup(t)
  db.execute('CREATE TABLE samples (k int, i int, v double, PRIMARY KEY (k, i))')
  for (const [i, v] of [1e308, 1e308, -1e308, -1e308, null].entries()) {
    db.execute('INSERT INTO samples (k, i, v) VALUES (1, ?, ?)', [i, v])
  }
  const query = 'SELECT avg(v) AS mean, sum(v) AS total FROM samples WHERE k=1'
  assert.deepEqual(db.execute(query + ' AND i<2').rows, [{ mean: 1e308, total: Infinity }])
  assert.equal(db.execute(query).rows[0].mean, 0)
})
