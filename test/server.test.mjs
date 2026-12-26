import assert from 'node:assert/strict'
import test from 'node:test'
import { createConnection } from 'node:net'
import { once } from 'node:events'
import cassandra from 'cassandra-driver'
import { startServer } from '../dist/server.js'
import { openDatabase } from '../dist/index.js'

async function setup(t) {
  const s = await startServer({ port: 0 })
  const client = new cassandra.Client({
    contactPoints: [s.host + ':' + s.port],
    localDataCenter: 'datacenter1',
    encoding: { useBigIntAsLong: true },
  })
  t.after(async () => {
    await client.shutdown()
    await s.close()
  })
  await client.execute(
    "CREATE KEYSPACE demo WITH replication={'class':'SimpleStrategy','replication_factor':1}",
  )
  await client.execute(
    'CREATE TABLE demo.items (k text,n int,v bigint, PRIMARY KEY (k,n)) WITH CLUSTERING ORDER BY (n DESC)',
  )
  return { client, s }
}
const query = 'INSERT INTO demo.items(k,n,v) VALUES (?,?,?)'
test('Apache driver negotiates v4, discovers metadata, batches prepared values and pages', async (t) => {
  const { client } = await setup(t)
  const m = await client.metadata.getTable('demo', 'items')
  assert.deepEqual(
    m.partitionKeys.map((c) => c.name),
    ['k'],
  )
  assert.deepEqual(
    m.clusteringKeys.map((c) => c.name),
    ['n'],
  )
  assert.deepEqual(m.clusteringOrder, ['DESC'])
  const statements = Array.from({ length: 17 }, (_, i) => ({ query, params: ['p', i, BigInt(i)] }))
  await client.batch(statements, { prepare: true })
  const select = 'SELECT * FROM demo.items WHERE k=?'
  const first = await client.execute(select, ['p'], { prepare: true, fetchSize: 4 })
  assert.equal(first.rows.length, 4)
  assert.ok(first.pageState)
  await assert.rejects(
    client.execute(select, ['q'], { prepare: true, pageState: first.pageState, fetchSize: 4 }),
    /paging state/i,
  )
  const rows = []
  for await (const row of first) rows.push(row.v)
  assert.deepEqual(rows, statements.map((s) => s.params[2]).reverse())
})
test('concurrent clients share one conditional winner and independent requests', async (t) => {
  const { client, s } = await setup(t)
  const other = new cassandra.Client({
    contactPoints: [s.host + ':' + s.port],
    localDataCenter: 'datacenter1',
    keyspace: 'demo',
    encoding: { useBigIntAsLong: true },
  })
  t.after(() => other.shutdown())
  await other.connect()
  const results = await Promise.all(
    Array.from({ length: 32 }, (_, i) =>
      (i % 2 ? client : other).execute(query + ' IF NOT EXISTS', ['x', 1, BigInt(i)], {
        prepare: true,
      }),
    ),
  )
  assert.equal(results.filter((r) => r.wasApplied()).length, 1)
  const winner = BigInt(results.findIndex((r) => r.wasApplied()))
  assert.equal((await other.execute("SELECT * FROM items WHERE k='x'")).first().v, winner)
  await Promise.all(
    Array.from({ length: 64 }, (_, i) =>
      client.execute(query, ['p', i, BigInt(i)], { prepare: true }),
    ),
  )
  assert.equal(
    (await client.execute("SELECT COUNT(*) FROM demo.items WHERE k='p'")).first().count,
    64n,
  )
})
test('bind metadata for collections, UUID, blob, timestamp, typed numbers, unset and LWT', async (t) => {
  const { client } = await setup(t)
  const id = cassandra.types.Uuid.random(),
    date = new Date(1700000012345)
  await client.execute(
    'CREATE TABLE demo.objects (id uuid PRIMARY KEY, b blob, at timestamp, m map<text,int>, s set<text>, l list<int>, u tuple<int,text>)',
  )
  await client.execute(
    'INSERT INTO demo.objects(id,b,at,m,s,l,u) VALUES (?,?,?,?,?,?,?)',
    [id, Buffer.from('v'), date, { a: 2 }, ['x', 'z'], [2, 1], new cassandra.types.Tuple(3, 't')],
    { prepare: true },
  )
  await client.execute(
    'UPDATE demo.objects SET b=?,l=? WHERE id=?',
    [cassandra.types.unset, [3, 1], id],
    { prepare: true },
  )
  const row = (
    await client.execute('SELECT * FROM demo.objects WHERE id=?', [id], { prepare: true })
  ).first()
  assert.deepEqual(row.b, Buffer.from('v'))
  assert.deepEqual(row.at, date)
  assert.deepEqual(row.m, { a: 2 })
  assert.deepEqual(row.s, ['x', 'z'])
  assert.deepEqual(row.l, [3, 1])
  assert.equal(row.u.get(1), 't')
  const cas = 'UPDATE demo.items SET v=? WHERE k=? AND n=? IF v=?'
  await client.execute(query, ['a', 1, 100n], { prepare: true })
  assert.equal(
    (await client.execute(cas, [101n, 'a', 1, 100n], { prepare: true })).wasApplied(),
    true,
  )
  const failed = await client.execute(cas, [102n, 'a', 1, 100n], { prepare: true })
  assert.equal(failed.wasApplied(), false)
  assert.equal(failed.first().v, 101n)
  await assert.rejects(client.execute('SELECT missing FROM demo.items'), { code: 0x2200 })
})
test('fragmented and pipelined requests preserve stream IDs, oversize frames close only that socket', async (t) => {
  const db = openDatabase()
  const s = await startServer({ port: 0, maxFrameBytes: 1024, database: db })
  t.after(async () => {
    await s.close()
    db.close()
  })
  const socket = createConnection(s.port, s.host)
  await once(socket, 'connect')
  const frame = Buffer.from([4, 0, 0, 17, 5, 0, 0, 0, 0])
  const next = Buffer.from(frame)
  next[3] = 42
  socket.write(frame.subarray(0, 3))
  socket.write(Buffer.concat([frame.subarray(3), next]))
  const large = Buffer.from(frame)
  large.writeInt32BE(1025, 5)
  socket.write(large)
  const data = []
  for await (const b of socket) data.push(b)
  const bytes = Buffer.concat(data)
  let i = 0
  for (const [stream, op] of [
    [17, 6],
    [42, 6],
    [17, 0],
  ]) {
    assert.equal(bytes.readInt16BE(i + 2), stream)
    assert.equal(bytes[i + 4], op)
    i += 9 + bytes.readInt32BE(i + 5)
  }
  assert.equal(i, bytes.length)
  await assert.rejects(startServer({ port: s.port }), { code: 'EADDRINUSE' })
  await s.close()
  assert.equal(db.execute('SELECT key FROM system.local').rows[0].key, 'local')
})

test('conditional batches evaluate a single pre-write snapshot and report current rows on conflict', async (t) => {
  const { client } = await setup(t)
  await client.batch(
    [1, 2].map((n) => ({ query, params: ['x', n, 10n] })),
    { prepare: true },
  )
  const update = 'UPDATE demo.items SET v=? WHERE k=? AND n=? IF v=?'
  const transfer = (initial, k = 'x') =>
    client.batch(
      [
        { query: update, params: [5n, 'x', 1, 10n] },
        { query: update, params: [15n, k, 2, initial] },
      ],
      { prepare: true },
    )
  const failed = await transfer(9n)
  assert.equal(failed.wasApplied(), false)
  assert.deepEqual(
    failed.rows.map((r) => [r.n, r.v]),
    [
      [2, 10n],
      [1, 10n],
    ],
  )
  await assert.rejects(transfer(10n, 'y'), /single partition/)
  assert.equal((await transfer(10n)).wasApplied(), true)
  assert.deepEqual(
    (await client.execute("SELECT v FROM demo.items WHERE k='x'")).rows.map((r) => r.v),
    [15n, 5n],
  )
})

test('nested user-defined types round trip through driver metadata and schema descriptions', async (t) => {
  const { client } = await setup(t)
  await client.execute('CREATE TYPE demo.event (version int,payload blob)')
  await client.execute('CREATE TABLE demo.log (id int PRIMARY KEY,history list<frozen<event>>)')
  const value = [{ version: 1, payload: Buffer.from('data') }]
  await client.execute('INSERT INTO demo.log (id,history) VALUES (?,?)', [1, value], {
    prepare: true,
  })
  const result = await client.execute('SELECT history FROM demo.log WHERE id=?', [1], {
    prepare: true,
  })
  assert.deepEqual(result.first().history, value)
  const udt = await client.metadata.getUdt('demo', 'event')
  assert.deepEqual(
    udt.fields.map((f) => f.name),
    ['version', 'payload'],
  )
  assert.match(
    (await client.execute('DESCRIBE TYPE demo.event')).first().create_statement,
    /CREATE TYPE/,
  )
  await assert.rejects(client.execute('DROP TYPE demo.event'), /used/)
  await client.execute('DROP TABLE demo.log')
  await client.execute('DROP TYPE demo.event')
})
