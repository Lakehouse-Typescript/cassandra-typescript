import assert from 'node:assert/strict'
import { mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'
import cassandra from 'cassandra-driver'
import { openDatabase } from '../dist/index.js'
import { startServer } from '../dist/server.js'

async function driverFixture(t) {
  const db = openDatabase()
  const server = await startServer({ port: 0, database: db })
  const client = new cassandra.Client({
    contactPoints: [server.host + ':' + server.port],
    localDataCenter: 'datacenter1',
    encoding: { map: Map, set: Set },
  })
  t.after(async () => {
    await client.shutdown()
    await server.close()
    db.close()
  })
  db.execute(
    "CREATE KEYSPACE lab WITH replication={'class':'SimpleStrategy','replication_factor':1}",
  )
  return { db, client }
}

test('prepared map and set keys use CQL order regardless of driver iteration order', async (t) => {
  const { db, client } = await driverFixture(t)
  db.execute(
    'CREATE TABLE lab.events(p frozen<set<int>>,k frozen<map<text,int>>,v int,PRIMARY KEY(p,k))',
  )
  const p = new Set([7, -1, 2]),
    k = new Map([
      ['z', 1],
      ['aa', 2],
    ])
  const insert = 'INSERT INTO lab.events(p,k,v) VALUES(?,?,?)'
  await client.execute(insert, [p, k, 1], { prepare: true })
  const select = "SELECT v FROM lab.events WHERE p={2,7,-1} AND k={'aa':2,'z':1}"
  assert.deepEqual(db.execute(select).rows, [{ v: 1 }])
  await client.execute(insert, [new Set([-1, 2, 7]), new Map([...k].reverse()), 2], {
    prepare: true,
  })
  assert.deepEqual(db.execute('SELECT v FROM lab.events').rows, [{ v: 2 }])
  const row = (
    await client.execute('SELECT p,k FROM lab.events WHERE p=? AND k=?', [p, k], { prepare: true })
  ).first()
  assert.deepEqual([...row.p], [-1, 2, 7])
  assert.deepEqual(
    [...row.k],
    [
      ['aa', 2],
      ['z', 1],
    ],
  )
})

test('prepared IN lists preserve tuple length and sort each frozen set without losing scale', async (t) => {
  const { db, client } = await driverFixture(t)
  const { BigDecimal, Tuple } = cassandra.types
  const codes = (value) => new Set([value, new BigDecimal(0, 0)])
  for (const [name, type, first, second] of [
    ['pairs', 'tuple<int,int>', new Tuple(4), new Tuple(4, null)],
    ['codes', 'frozen<set<decimal>>', codes(new BigDecimal(1, -2)), codes(new BigDecimal(100, 0))],
  ]) {
    const table = 'lab.' + name
    db.execute('CREATE TABLE ' + table + '(p ' + type + ' PRIMARY KEY,v int)')
    const insert = 'INSERT INTO ' + table + '(p,v) VALUES (?,?)'
    await client.execute(insert, [first, 1], { prepare: true })
    await client.execute(insert, [second, 2], { prepare: true })
    await client.execute('DELETE FROM ' + table + ' WHERE p IN ?', [[first]], { prepare: true })
    assert.deepEqual(db.execute('SELECT v FROM ' + table).rows, [{ v: 2 }], name)
  }
})

// Snapshots and edits from the earlier writer preserve the original iteration
// order and decimal scales, including distinct keys that now compare equal.
function journal(t, name, tail = Buffer.alloc(0)) {
  const path = mkdtempSync(join(tmpdir(), 'collection-order-'))
  t.after(() => rmSync(path, { recursive: true, force: true }))
  const file = join(path, 'data.cql')
  const bytes = Buffer.concat([
    readFileSync(new URL('./fixtures/' + name + '.journal', import.meta.url)),
    tail,
  ])
  writeFileSync(file, bytes)
  return { path, file, bytes }
}

test('legacy keys, indexed cells and deletion bounds survive new edits and checkpoints', (t) => {
  const { path, file, bytes } = journal(t, 'unordered-collections')
  const partition = 'p={-1,2,7}'
  const read = 'SELECT id FROM lab.events WHERE ' + partition
  const insert = (db, n, time, p = '{-1,2,7}') =>
    db.execute(
      'INSERT INTO lab.events(p,k,id) VALUES(' + p + ",{'aa':" + n + ",'z':1},?) USING TIMESTAMP ?",
      [n, time],
    )
  const db = openDatabase({ path })
  try {
    const [row] = db.execute(
      'SELECT labels,attrs FROM lab.events WHERE ' + partition + " AND k={'aa':1,'z':1}",
    ).rows
    assert.deepEqual([...row.labels], [-2, 1, 3])
    assert.deepEqual(
      [...row.attrs],
      [
        ['aa', -1],
        ['z', 1],
      ],
    )
    assert.deepEqual(db.execute('SELECT id FROM lab.events WHERE codes={-7,4}').rows, [{ id: 1 }])
    assert.deepEqual(readFileSync(file), bytes)
    insert(db, 2, 49) // row deletion
    insert(db, 3, 59) // range deletion
    insert(db, 4, 59) // a new row inside the deleted range
    insert(db, 5, 69, '{-2,3}') // partition deletion
    db.execute(
      'UPDATE lab.events USING TIMESTAMP 80 SET id=10 WHERE ' + partition + " AND k={'aa':1,'z':1}",
    )
  } finally {
    db.close()
  }
  assert.deepEqual(readFileSync(file).subarray(0, bytes.length), bytes)
  for (const checkpoint of [true, false]) {
    const reopened = openDatabase({ path })
    try {
      assert.deepEqual(reopened.execute(read).rows, [{ id: 10 }])
      assert.deepEqual(reopened.execute('SELECT id FROM lab.events').rows, [{ id: 10 }])
      if (checkpoint) reopened.checkpoint()
    } finally {
      reopened.close()
    }
  }
})

for (const name of ['duplicate-partitions', 'duplicate-rows', 'duplicate-decimals']) {
  test('legacy ' + name + ' require explicit reconciliation and leave the journal intact', (t) => {
    const { path, file, bytes } = journal(t, name, Buffer.from('partial'))
    for (let i = 0; i < 2; i++) {
      assert.throws(
        () => openDatabase({ path }),
        /conflicting primary keys in lab\.(events|prices).*previous version/i,
      )
      assert.deepEqual(readFileSync(file), bytes)
      assert.deepEqual(readdirSync(path), ['data.cql'])
    }
  })
}

test('legacy decimal keys keep their scale and old deletion timestamps across appends', (t) => {
  const { path } = journal(t, 'scaled-keys')
  const db = openDatabase({ path })
  try {
    db.execute('UPDATE lab.prices USING TIMESTAMP 30 SET id=20 WHERE p=1 AND k=1.0')
    db.execute('INSERT INTO lab.prices(p,k,id) VALUES(1,2,10) USING TIMESTAMP 30')
  } finally {
    db.close()
  }
  const next = openDatabase({ path })
  try {
    assert.deepEqual(next.execute('SELECT k,id FROM lab.prices WHERE p=1').rows, [
      { k: '1.00', id: 20 },
    ])
  } finally {
    next.close()
  }
})

test('driver clustering lookups use CQL equality across equivalent encodings', async (t) => {
  const server = await startServer({ port: 0 })
  const client = new cassandra.Client({
    contactPoints: [server.host + ':' + server.port],
    localDataCenter: 'datacenter1',
  })
  t.after(async () => {
    await client.shutdown()
    await server.close()
  })
  await client.execute(
    "CREATE KEYSPACE lab WITH replication={'class':'SimpleStrategy','replication_factor':1}",
  )
  const { Tuple } = cassandra.types
  const otherNaN = Buffer.from('fff8000000000001', 'hex').readDoubleBE()
  for (const [name, type, first, second] of [
    ['nums', 'double', otherNaN, NaN],
    ['pairs', 'tuple<int,int>', new Tuple(4), new Tuple(4, null)],
    ['nested', 'tuple<text,double>', new Tuple('a', otherNaN), new Tuple('a', NaN)],
  ]) {
    const table = 'lab.' + name
    await client.execute('CREATE TABLE ' + table + '(p int,k ' + type + ',v int,PRIMARY KEY(p,k))')
    const insert = 'INSERT INTO ' + table + '(p,k,v) VALUES (1,?,?)'
    await client.execute(insert, [first, 1], { prepare: true })
    await client.execute(insert, [second, 2], { prepare: true })
    const rows = await client.execute('SELECT v FROM ' + table + ' WHERE p=1')
    assert.deepEqual(
      rows.rows.map((row) => row.v),
      [2],
      name,
    )
    const original = await client.execute(
      'SELECT v FROM ' + table + ' WHERE p=1 AND k=?',
      [first],
      { prepare: true },
    )
    assert.equal(original.first().v, 2)
  }
})
