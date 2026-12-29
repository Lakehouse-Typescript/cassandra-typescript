import assert from 'node:assert/strict'
import test from 'node:test'
import { CqlError, openDatabase } from '../dist/index.js'

const createSpace = (ks) =>
  'CREATE KEYSPACE ' + ks + " WITH replication={'class':'SimpleStrategy','replication_factor':1}"
const createTable = 'CREATE TABLE events (id int PRIMARY KEY, v text, items list<int>)'
const insert = (id, v) => ({ cql: 'INSERT INTO events (id,v) VALUES (?,?)', params: [id, v] })
const read = (s, key = 'orders') => s.readStreamCheckpoint('events', key)
const commit = (s, expected, value, statements = []) =>
  s.commitStreamBatch('events', 'orders', expected, value, statements)

function fixture(t, clock = () => 1000) {
  const db = openDatabase({ clock })
  t.after(() => db.close())
  db.execute(createSpace('a'))
  const s = db.session('a')
  s.execute(createTable)
  return { db, s }
}

test('stream timestamps preserve statement order while ordinary batches retain CQL tie breaking', (t) => {
  const { s } = fixture(t)
  const start = read(s)
  assert.equal(start.value, null)
  assert.equal(
    commit(s, start, 'p0:4', [
      insert(1, 'z'),
      { cql: "UPDATE a.events SET v='a' WHERE id=1" },
      { cql: 'DELETE FROM events WHERE id=2' },
      insert(2, 'restored'),
      { cql: "UPDATE events USING TTL 10 SET v='alive' WHERE id=3" },
    ]),
    true,
  )
  const get = (id) => s.execute('SELECT v,writetime(v) AS stamp FROM events WHERE id=?', [id]).rows
  assert.deepEqual(get(1), [{ v: 'a', stamp: 1000001n }])
  assert.deepEqual(get(2), [{ v: 'restored', stamp: 1000003n }])
  assert.deepEqual(get(3), [{ v: 'alive', stamp: 1000004n }])
  s.batch([insert(4, 'z'), insert(4, 'a')])
  assert.deepEqual(get(4), [{ v: 'z', stamp: 1000005n }])
  assert.equal(commit(s, read(s), 'p0:5', [{ cql: 'DELETE FROM events WHERE id=1' }]), true)
  assert.deepEqual(get(1), [])
})

test('two sessions compare opaque tokens and table identity before parsing or applying statements', (t) => {
  const { db, s } = fixture(t)
  const other = db.session('a')
  const start = read(s)
  const token = 'orders\0"Ø"\n9007199254740993'
  assert.equal(commit(other, start, token, [insert(1, 'ok')]), true)
  assert.equal(commit(s, start, 'lost', [{ cql: 'invalid' }]), false)
  assert.equal(commit(s, { tableId: 'wrong', value: token }, 'lost', [insert(2, 'bad')]), false)
  assert.deepEqual(read(other), { tableId: start.tableId, value: token })
  assert.equal(read(s, 'other').value, null)
  assert.equal(s.commitStreamBatch('events', 'other', read(s, 'other'), '', []), true)
  assert.equal(read(other, 'other').value, '')
  assert.equal(read(s).value, token)
  assert.deepEqual(s.execute('SELECT id,v FROM events').rows, [{ id: 1, v: 'ok' }])
  const checkpoint = read(s)
  s.execute('ALTER TABLE events ADD note text')
  s.execute('CREATE INDEX ON events(v)')
  s.execute('ALTER TABLE events DROP note')
  assert.deepEqual(read(other), checkpoint)
  s.execute('TRUNCATE events')
  assert.deepEqual(read(other), start)
  assert.equal(read(other, 'other').value, null)
  assert.equal(commit(s, checkpoint, 'lost', [insert(1, 'stale')]), false)
  s.execute('DROP TABLE events')
  assert.throws(() => read(s), /Unknown table/)
  s.execute(createTable)
  assert.notEqual(read(other).tableId, start.tableId)
  assert.equal(commit(s, start, 'lost', [insert(1, 'stale')]), false)
  assert.deepEqual(s.execute('SELECT * FROM events').rows, [])
})

test('stream guards scope each mutation to the current table and reject conditions and timestamps', (t) => {
  const { db, s } = fixture(t)
  db.execute(createSpace('b'))
  db.session('b').execute(createTable)
  s.execute('CREATE TABLE other (id int PRIMARY KEY)')
  const start = read(s)
  for (const cql of [
    'SELECT * FROM events',
    'USE b',
    'DROP TABLE events',
    'TRUNCATE events',
    'BEGIN BATCH INSERT INTO events (id) VALUES (2); APPLY BATCH',
    'INSERT INTO other (id) VALUES (2)',
    'INSERT INTO b.events (id) VALUES (2)',
    'INSERT INTO events (id) VALUES (1) IF NOT EXISTS',
    "UPDATE events SET v='x' WHERE id=1 IF EXISTS",
    "DELETE FROM events WHERE id=1 IF v='old'",
    'INSERT INTO events (id) VALUES (1) USING TIMESTAMP 0',
    "UPDATE events USING TIMESTAMP -1 SET v='x' WHERE id=1",
    'DELETE FROM events USING TIMESTAMP 123 WHERE id=1',
  ]) {
    assert.throws(() => commit(s, start, 'next', [insert(1, 'first'), { cql }]), CqlError, cql)
    assert.deepEqual(read(s), start)
  }
  assert.throws(() => commit(s, start, null), /string/)
  assert.throws(() => commit(s, start, 'next', null), /statements/)
  assert.throws(() => read(s, ''), /stream key/)
  assert.throws(() => read(db.session()), /keyspace/)
  assert.throws(() => db.session('system').readStreamCheckpoint('local', 'k'), /read-only/)
  assert.equal(s.keyspace, 'a')
  assert.deepEqual(s.execute('SELECT * FROM events').rows, [])
  s.execute('USE b')
  assert.notEqual(read(s).tableId, start.tableId)
  assert.equal(commit(s, start, 'lost'), false)
  db.close()
  assert.throws(() => read(s), /closed/)
  assert.throws(() => commit(s, start, 'closed'), /closed/)
})

test('a late mutation failure restores indexed rows, new partitions and the previous checkpoint', (t) => {
  const { s } = fixture(t)
  s.execute('CREATE INDEX ON events(v)')
  assert.equal(commit(s, read(s), '10', [insert(1, 'saved')]), true)
  const saved = read(s)
  const lookup = (v) => s.execute('SELECT id FROM events WHERE v=?', [v]).rows
  assert.deepEqual(lookup('saved'), [{ id: 1 }])
  assert.throws(
    () =>
      commit(s, saved, '11', [
        insert(1, 'changed'),
        insert(2, 'extra'),
        { cql: 'DELETE FROM events WHERE id=1' },
        { cql: 'UPDATE events SET items[9]=1 WHERE id=2' },
      ]),
    /List index/,
  )
  assert.deepEqual(read(s), saved)
  assert.deepEqual(lookup('saved'), [{ id: 1 }])
  assert.deepEqual(lookup('extra'), [])
  assert.deepEqual(lookup('changed'), [])
  assert.equal(commit(s, saved, '11', [insert(1, 'retry')]), true)
  assert.deepEqual(s.execute('SELECT v,writetime(v) AS t FROM events').rows, [
    { v: 'retry', t: 1000001n },
  ])
})

test('getters and the clock cannot reenter the database during compare and commit', (t) => {
  let hook
  const { db, s } = fixture(t, () => {
    hook?.()
    return 1000
  })
  const other = db.session('a')
  const start = read(s)
  const nested = () => commit(other, start, 'race', [insert(2, 'nested')])
  const expected = {
    get tableId() {
      nested()
      return start.tableId
    },
    value: null,
  }
  assert.throws(() => commit(s, expected, 'x'), /in progress/)
  assert.throws(
    () =>
      commit(s, start, 'x', [
        {
          cql: 'INSERT INTO events (id) VALUES (?)',
          params: Object.defineProperty([1], '0', { get: nested }),
        },
      ]),
    /in progress/,
  )
  for (const call of [
    nested,
    () => other.execute('TRUNCATE events'),
    () => db.checkpoint(),
    () => read(other),
    () => db.close(),
  ]) {
    hook = call
    assert.throws(() => commit(s, start, 'x', [insert(1, 'nested')]), /in progress/)
    assert.deepEqual(read(s), start)
  }
  hook = undefined
  assert.deepEqual(s.execute('SELECT * FROM events').rows, [])
  assert.equal(commit(s, start, 'ok', [insert(1, 'committed')]), true)
})
