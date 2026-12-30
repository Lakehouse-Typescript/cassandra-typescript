import assert from 'node:assert/strict'
import test from 'node:test'
import cassandra from 'cassandra-driver'
import { CqlError, openDatabase } from '../dist/index.js'
import { startServer } from '../dist/server.js'

// The signed epoch days and extended ISO dates agree with java.time.LocalDate.
const dates = [
  [-2147483648, '-5877641-06-23'],
  [-100000001, '-271821-04-19'],
  [-719529, '-0001-12-31'],
  [-719469, '0000-02-29'],
  [-1, '1969-12-31'],
  [0, '1970-01-01'],
  [11016, '2000-02-29'],
  [2932896, '9999-12-31'],
  [2932897, '+10000-01-01'],
  [100000001, '+275760-09-14'],
  [2147483647, '+5881580-07-11'],
]

function setup(t) {
  const db = openDatabase()
  t.after(() => db.close())
  db.execute(
    "CREATE KEYSPACE demo WITH replication={'class':'SimpleStrategy','replication_factor':1}",
  )
  db.execute(
    'CREATE TABLE demo.events (k text, d date, amount varint, note text, data blob, PRIMARY KEY (k,d))',
  )
  return db
}

const insert = 'INSERT INTO demo.events (k,d,amount,note,data) VALUES (?,?,?,?,?)'
const select = 'SELECT d,amount,note,data FROM demo.events WHERE k=?'

test('CQL dates accept unsigned integer literals and round trip the entire driver range', (t) => {
  const db = setup(t)
  for (const [days, iso] of dates) {
    const raw = days + 2 ** 31
    db.execute(`INSERT INTO demo.events(k,d) VALUES ('raw',${raw})`)
    db.execute(`INSERT INTO demo.events(k,d) VALUES ('text','${iso}')`)
    for (const v of [raw, BigInt(raw), String(raw), iso])
      db.execute("INSERT INTO demo.events(k,d) VALUES ('bound',?)", [v])
  }
  for (const key of ['raw', 'text', 'bound']) {
    assert.deepEqual(
      db.execute(select, [key]).rows.map((r) => r.d),
      dates.map(([, iso]) => iso),
    )
  }
  const input = 'SELECT d FROM demo.events WHERE k=? AND d IN ?'
  assert.deepEqual(
    db.execute(input, ['bound', dates.map(([, iso]) => iso)]).rows.map((r) => r.d),
    dates.map(([, iso]) => iso),
  )
})

test('CQL date validation enforces calendar and unsigned storage bounds', (t) => {
  const db = setup(t)
  for (const value of [
    -1,
    2 ** 32,
    1.5,
    NaN,
    1n << 32n,
    '-1',
    '4294967296',
    '-5877641-06-22',
    '+5881580-07-12',
    '1900-02-29',
    '2026-13-01',
    '2026-01-00',
    '2026-04-31',
    '-0000-01-01',
    '10000-01-01',
    '+2026-01-01',
    '2026-1-1',
  ]) {
    assert.throws(
      () => db.execute("INSERT INTO demo.events(k,d) VALUES ('bad',?)", [value]),
      CqlError,
    )
  }
  assert.equal(db.execute(select, ['bad']).rows.length, 0)
})

test('the Apache driver pages calendar endpoints, exact integers, empty values and nulls', async (t) => {
  const database = setup(t)
  const server = await startServer({ database, port: 0 })
  const client = new cassandra.Client({
    contactPoints: [server.host + ':' + server.port],
    localDataCenter: 'datacenter1',
    encoding: { useBigIntAsVarint: true },
  })
  try {
    const batch = dates.map(([days], i) => ({
      query: insert + ' IF NOT EXISTS',
      params: [
        'driver',
        new cassandra.types.LocalDate(days),
        i % 2 ? -(1n << 85n) + BigInt(i) : 9007199254740993n + BigInt(i),
        i % 2 ? '' : '東京',
        i % 2 ? Buffer.alloc(0) : null,
      ],
    }))
    assert.ok((await client.batch(batch, { prepare: true })).wasApplied())
    const replay = await client.batch(batch, { prepare: true })
    assert.equal(replay.wasApplied(), false)
    assert.equal(replay.rows.length, batch.length)
    const rows = []
    let pageState
    do {
      const result = await client.execute(select, ['driver'], {
        prepare: true,
        fetchSize: 3,
        pageState,
      })
      rows.push(...result.rows)
      pageState = result.pageState
    } while (pageState)
    assert.equal(rows.length, dates.length)
    for (const [i, row] of rows.entries()) {
      const [, date, amount, note, data] = batch[i].params
      for (const r of [row, replay.rows[i]]) {
        assert.ok(r.d.equals(date))
        assert.equal(r.amount, amount)
        assert.equal(r.note, note)
        assert.deepEqual(r.data, data)
      }
    }
    assert.deepEqual(
      database.execute(select, ['driver']).rows.map((r) => r.d),
      dates.map(([, iso]) => iso),
    )
  } finally {
    await client.shutdown()
    await server.close()
  }
})

test('native scalar binding rejects incomplete values before a write is published', (t) => {
  const db = setup(t)
  const session = db.session('demo')
  db.execute('CREATE TABLE demo.sizes(k int PRIMARY KEY, d date,n varint,b bigint,v text)')
  const valid = [
    Buffer.alloc(4),
    Buffer.of(128, 0, 0, 0),
    Buffer.of(0),
    Buffer.alloc(8),
    Buffer.from('東京'),
  ]
  for (const [column, bad] of [
    [0, Buffer.of(1)],
    [1, Buffer.alloc(5)],
    [2, Buffer.alloc(0)],
    [3, Buffer.alloc(7)],
    [4, Buffer.of(255)],
  ]) {
    const params = valid.with(column, bad)
    assert.throws(
      () =>
        session.request({ cql: 'INSERT INTO sizes(k,d,n,b,v) VALUES (?,?,?,?,?)', params }, true),
      CqlError,
    )
  }
  assert.equal(db.execute('SELECT * FROM demo.sizes').rows.length, 0)
})
