import test from 'node:test'
import assert from 'node:assert/strict'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import cassandra from 'cassandra-driver'
import { openDatabase, CqlError } from '../dist/index.js'
import { startServer } from '../dist/server.js'

function setup(t, options) {
  const d = openDatabase(options)
  t.after(() => d.close())
  d.execute(
    "CREATE KEYSPACE demo WITH replication={'class':'SimpleStrategy','replication_factor':1}",
  )
  d.execute('USE demo')
  d.execute(
    'CREATE TABLE events(p int,c int,tag text, owner text static, attrs map<text,int>, codes frozen<list<int>>,labels set<text>,price decimal,PRIMARY KEY(p,c)) WITH CLUSTERING ORDER BY(c DESC)',
  )
  return d
}
const insert = 'INSERT INTO events (p,c,tag) VALUES (?,?,?)'
const lookup = 'SELECT p,c FROM events WHERE tag=?'

test('backfill and real-time maintenance honor tombstones, partial updates, TTL and failed conditions', (t) => {
  let ms = 1000
  const db = setup(t, { clock: () => ms })
  const find = (tag) => db.execute(lookup, [tag]).rows
  db.execute(insert + ' USING TIMESTAMP 100', [1, 1, 'one'])
  assert.throws(() => find('one'), CqlError)
  db.execute('CREATE INDEX by_tag ON events(tag)')
  assert.deepEqual(find('one'), [{ p: 1, c: 1 }])
  db.execute(insert + ' USING TIMESTAMP 90', [1, 1, 'stale'])
  assert.deepEqual(find('stale'), [])
  db.execute("UPDATE events USING TIMESTAMP 110 SET tag='two' WHERE p=1 AND c=1")
  assert.deepEqual(find('one'), [])
  db.execute("UPDATE events SET tag='lost' WHERE p=1 AND c=1 IF tag='absent'")
  assert.deepEqual(find('lost'), [])
  assert.deepEqual(find('two'), [{ p: 1, c: 1 }])
  db.execute('DELETE tag FROM events USING TIMESTAMP 110 WHERE p=1 AND c=1')
  assert.deepEqual(find('two'), [])
  db.execute(insert + ' USING TIMESTAMP 120 AND TTL 2', [1, 1, 'expires'])
  assert.equal(find('expires').length, 1)
  ms += 2000
  assert.deepEqual(find('expires'), [])
  db.execute(insert + ' USING TIMESTAMP 115', [1, 1, 'old'])
  assert.deepEqual(find('old'), [])
  for (const c of [1, 2, 3]) db.execute(insert + ' USING TIMESTAMP 130', [1, c, 'new'])
  db.execute('DELETE FROM events USING TIMESTAMP 135 WHERE p=1 AND c>=2')
  db.execute(insert + ' USING TIMESTAMP 134', [1, 4, 'new'])
  assert.deepEqual(find('new'), [{ p: 1, c: 1 }])
  db.execute('DELETE FROM events USING TIMESTAMP 140 WHERE p=1')
  assert.deepEqual(find('new'), [])
  db.execute(insert + ' USING TIMESTAMP 141', [1, 3, 'new'])
  assert.deepEqual(find('new'), [{ p: 1, c: 3 }])
  db.execute('TRUNCATE events')
  assert.deepEqual(find('new'), [])
  db.execute(insert, [3, 2, 'after'])
  assert.deepEqual(find('after'), [{ p: 3, c: 2 }])
})

test('map keys, entries, values, sets, static columns and whole frozen collections', (t) => {
  const db = setup(t)
  const read = (where, args = []) =>
    db.execute('SELECT c FROM events WHERE ' + where, args).rows.map((x) => x.c)
  for (const target of [
    'keys(attrs)',
    'entries(attrs)',
    'values(attrs)',
    'labels',
    'owner',
    'full(codes)',
    'c',
    'price',
  ])
    db.execute('CREATE INDEX ON events (' + target + ')')
  db.execute("UPDATE events SET owner='admin' WHERE p=1")
  assert.deepEqual(read('owner=?', ['admin']), [null])
  db.execute(
    "INSERT INTO events(p,c,attrs,labels,codes,price) VALUES (1,1,{'x':2,'y':2},{'a'},[3,1],1.50)",
  )
  db.execute("INSERT INTO events(p,c,attrs) VALUES (1,3,{'x':4})")
  assert.deepEqual(read('owner=?', ['admin']), [3, 1])
  assert.deepEqual(read('c=1'), [1])
  assert.deepEqual(read('attrs CONTAINS KEY ?', ['x']), [3, 1])
  assert.deepEqual(read('attrs[?]=?', ['x', 2]), [1])
  assert.deepEqual(read('attrs CONTAINS ?', [2]), [1])
  assert.deepEqual(read('codes=?', [[3, 1]]), [1])
  assert.deepEqual(read("labels CONTAINS 'a'"), [1])
  assert.deepEqual(read('price=1.5'), [])
  assert.deepEqual(read('price=1.50'), [1])
  db.execute("UPDATE events SET attrs['x']=3,labels=labels-{'a'} WHERE p=1 AND c=1")
  assert.deepEqual(read('attrs CONTAINS 2'), [1])
  assert.deepEqual(read("attrs['x']=2"), [])
  assert.deepEqual(read("attrs['x']=3"), [1])
  assert.deepEqual(read("labels CONTAINS 'a'"), [])
  db.execute("DELETE attrs['y'] FROM events WHERE p=1 AND c=1")
  assert.deepEqual(read('attrs CONTAINS 2'), [])
  db.execute("UPDATE events SET owner='next' WHERE p=1")
  assert.deepEqual(read("owner='admin'"), [])
  assert.deepEqual(read("owner='next'"), [3, 1])
  assert.deepEqual(read("attrs CONTAINS 3 AND owner='next' ALLOW FILTERING"), [1])
})

test('index schema is keyspace-scoped, replayable, guard-aware and dependency checked', (t) => {
  const db = setup(t)
  db.execute('CREATE TABLE extra(p int PRIMARY KEY, value text)')
  db.execute('CREATE INDEX "TagIndex" ON events(tag)')
  db.execute('CREATE INDEX IF NOT EXISTS "TagIndex" ON events(c)')
  db.execute('CREATE INDEX IF NOT EXISTS another ON events(tag)')
  db.execute('CREATE INDEX ON events(keys(attrs))')
  db.execute('CREATE INDEX ON events(values(attrs))')
  const schema = db.execute('DESCRIBE SCHEMA').rows
  const copy = openDatabase()
  t.after(() => copy.close())
  for (const row of schema) copy.execute(row.create_statement)
  assert.deepEqual(copy.execute('DESCRIBE SCHEMA').rows, schema)
  assert.deepEqual(
    db.execute('DESCRIBE INDEX demo."TagIndex"').rows,
    schema.filter((r) => r.type === 'index' && r.name === 'TagIndex'),
  )
  const metadata = db.execute(
    "SELECT index_name,kind,options FROM system_schema.indexes WHERE keyspace_name='demo' AND table_name='events'",
  ).rows
  assert.deepEqual(
    metadata.map((r) => r.index_name),
    ['TagIndex', 'events_attrs_idx', 'events_attrs_idx_1'],
  )
  assert.deepEqual(
    metadata.map((r) => r.options.get('target')),
    ['tag', 'keys(attrs)', 'values(attrs)'],
  )
  for (const cql of [
    'CREATE INDEX "TagIndex" ON extra(value)',
    'CREATE INDEX ON events(tag)',
    'CREATE INDEX ON events(p)',
    'CREATE INDEX ON events(missing)',
    'CREATE INDEX ON events(keys(labels))',
    'CREATE INDEX ON events(full(attrs))',
    'CREATE INDEX ON events(codes)',
    'CREATE INDEX ON system.local(cluster_name)',
    'DROP INDEX unknown',
    'ALTER TABLE events DROP tag',
    "SELECT * FROM events WHERE tag='a' AND c=1",
    "SELECT * FROM events WHERE tag IN ('x','y')",
    "SELECT * FROM events WHERE p IN (1,2) AND tag='a'",
    "SELECT * FROM events WHERE p=1 AND tag='a' ORDER BY c DESC",
  ])
    assert.throws(() => db.execute(cql), CqlError, cql)
  db.execute('DROP INDEX demo."TagIndex"')
  db.execute('DROP INDEX IF EXISTS "TagIndex"')
  assert.throws(() => db.execute(lookup, ['x']), CqlError)
  db.execute('ALTER TABLE events DROP tag')
  db.execute('CREATE INDEX "TagIndex" ON extra(value)')
})

test('rollback, journal replay and checkpoint keep secondary index results consistent', (t) => {
  const path = mkdtempSync(join(tmpdir(), 'cassandra-index-'))
  try {
    const db = setup(t, { path })
    try {
      db.execute('CREATE INDEX ON events(tag)')
      db.execute(insert, [1, 1, 'a'])
      db.execute('CREATE TABLE fail (p text PRIMARY KEY)')
      assert.throws(
        () =>
          db.batch([
            { cql: insert, params: [1, 1, 'b'] },
            { cql: insert, params: [2, 1, 'c'] },
            { cql: "INSERT INTO fail(p) VALUES ('')" },
          ]),
        CqlError,
      )
      assert.deepEqual(db.execute(lookup, ['a']).rows, [{ p: 1, c: 1 }])
      assert.deepEqual(db.execute(lookup, ['b']).rows, [])
      assert.deepEqual(db.execute(lookup, ['c']).rows, [])
    } finally {
      db.close()
    }
    for (let i = 0; i < 3; i++) {
      const next = openDatabase({ path })
      try {
        next.execute('USE demo')
        assert.deepEqual(next.execute(lookup, ['a']).rows, [{ p: 1, c: 1 }])
        next.execute(insert, [2, 3, 'value' + i])
        assert.deepEqual(next.execute(lookup, ['value' + i]).rows, [{ p: 2, c: 3 }])
        if (i === 0) next.checkpoint()
        if (i === 2) next.execute('DROP INDEX events_tag_idx')
      } finally {
        next.close()
      }
    }
    const last = openDatabase({ path })
    try {
      last.execute('USE demo')
      assert.throws(() => last.execute(lookup, ['a']), CqlError)
    } finally {
      last.close()
    }
  } finally {
    rmSync(path, { recursive: true, force: true })
  }
})

test('driver discovers secondary indexes and pages prepared map predicates', async (t) => {
  const db = setup(t)
  const server = await startServer({ database: db, port: 0 })
  const client = new cassandra.Client({
    contactPoints: [server.host + ':' + server.port],
    localDataCenter: 'datacenter1',
  })
  try {
    await client.execute('CREATE INDEX by_entry ON demo.events(entries(attrs))')
    const table = await client.metadata.getTable('demo', 'events')
    assert.equal(table.indexes[0].name, 'by_entry')
    assert.equal(table.indexes[0].target, 'entries(attrs)')
    for (let i = 0; i < 7; i++)
      db.execute("INSERT INTO events (p,c,attrs) VALUES (1,?,{'k':2})", [i])
    const out = await client.execute('SELECT c FROM demo.events WHERE attrs[?]=?', ['k', 2], {
      prepare: true,
      fetchSize: 2,
    })
    const got = []
    for await (const row of out) got.push(row.c)
    assert.deepEqual(got, [6, 5, 4, 3, 2, 1, 0])
  } finally {
    await client.shutdown()
    await server.close()
  }
})
