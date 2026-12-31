import assert from 'node:assert/strict'
import test from 'node:test'
import { openDatabase } from '../dist/index.js'

function setup(t) {
  const db = openDatabase()
  t.after(() => db.close())
  db.execute(
    "CREATE KEYSPACE lab WITH replication={'class':'SimpleStrategy','replication_factor':1}",
  )
  return db.session('lab')
}

function pages(db, query) {
  const ids = []
  let pageState
  do {
    const page = db.page(query, [], { pageSize: 1, pageState })
    ids.push(...page.rows.map((row) => row.id))
    pageState = page.pageState
  } while (pageState)
  return ids
}

function checkOrder(db, type, values, expected, bound, lower) {
  db.execute('CREATE TABLE samples (p int,k ' + type + ',id int,PRIMARY KEY(p,k))')
  for (const [id, k] of values.entries()) {
    db.execute('INSERT INTO samples(p,k,id) VALUES (1,?,?)', [k, id])
  }
  const query = 'SELECT id FROM samples WHERE p=1'
  const select = (suffix, params = []) =>
    db.execute(query + suffix, params).rows.map((row) => row.id)
  assert.deepEqual(select(''), expected)
  assert.deepEqual(select(' AND k < ?', [bound]), lower)
  assert.deepEqual(pages(db, query), expected)
  assert.deepEqual(pages(db, query + ' ORDER BY k DESC'), expected.toReversed())
}

for (const type of ['float', 'double']) {
  test(type + ' clustering pages preserve both signs of zero, infinities and NaN', (t) => {
    checkOrder(
      setup(t),
      type,
      [3, NaN, -0, 0, -4, -Infinity, Infinity],
      [5, 4, 2, 3, 0, 6, 1],
      0,
      [5, 4, 2],
    )
  })
  test(type + ' comparisons keep NaN distinct from every numeric value', (t) => {
    const db = setup(t)
    db.execute('CREATE TABLE samples(p int,id int,v ' + type + ',PRIMARY KEY(p,id))')
    for (const [id, v] of [NaN, -0, 0, 1, Infinity, -Infinity].entries()) {
      db.execute('INSERT INTO samples(p,id,v) VALUES (1,?,?)', [id, v])
    }
    const query = 'SELECT id FROM samples WHERE p=1 AND v='
    const ids = (value) =>
      db.execute(query + '? ALLOW FILTERING', [value]).rows.map((row) => row.id)
    assert.deepEqual(ids(1), [3])
    assert.deepEqual(ids(NaN), [0])
    assert.deepEqual(ids(-0), [1])
    assert.deepEqual(ids(0), [2])
    assert.equal(db.execute('UPDATE samples SET v=42 WHERE p=1 AND id=0 IF v=1').applied, false)
    assert.deepEqual(db.execute('SELECT min(v) AS lo,max(v) AS hi FROM samples WHERE p=1').rows, [
      { lo: -Infinity, hi: NaN },
    ])
    for (const [literal, id] of [
      ['NaN', 0],
      ['-NaN', 0],
      ['Infinity', 4],
      ['-Infinity', 5],
    ]) {
      assert.deepEqual(db.execute(query + literal + ' ALLOW FILTERING').rows, [{ id }])
    }
  })
}

test('tuple fields compare by type, with null before a present field', (t) => {
  checkOrder(
    setup(t),
    'tuple<text,int>',
    [
      ['z', 0],
      ['aa', 3],
      ['aa', -2],
      ['aa', null],
      ['aa', 0],
    ],
    [3, 2, 4, 1, 0],
    ['aa', 0],
    [3, 2],
  )
})

test('frozen records compare fields in schema order', (t) => {
  const db = setup(t)
  db.execute('CREATE TYPE rank_pair (label text, seq int)')
  checkOrder(
    db,
    'frozen<rank_pair>',
    [{ label: 'z', seq: 0 }, { label: 'aa', seq: 2 }, { label: 'aa', seq: -1 }, { label: 'aa' }],
    [3, 2, 1, 0],
    { label: 'aa', seq: 0 },
    [3, 2],
  )
})

test('nested lists compare elements before length, then compare the next tuple field', (t) => {
  checkOrder(
    setup(t),
    'tuple<frozen<list<int>>,text>',
    [
      [[4], 'z'],
      [[1, 2], 'aa'],
      [[-1], 'a'],
      [[1], 'z'],
      [[1], 'aa'],
    ],
    [2, 4, 3, 1, 0],
    [[1, 2], 'aa'],
    [2, 4, 3],
  )
})

test('frozen sets compare sorted elements before cardinality', (t) => {
  checkOrder(
    setup(t),
    'frozen<set<int>>',
    [[4], [1, 2], [-1], [1], [1, -3]],
    [4, 2, 3, 1, 0],
    [1, 2],
    [4, 2, 3],
  )
})

test('frozen maps compare each key and value before the next entry', (t) => {
  checkOrder(
    setup(t),
    'frozen<map<text,int>>',
    [{ z: 1 }, { aa: 3 }, { aa: -3 }, { aa: 3, zz: 5 }],
    [2, 1, 3, 0],
    { aa: 3 },
    [2],
  )
})

test('UUID order compares versions first and version 1 timestamps chronologically', (t) => {
  const values = [
    '00000000-0000-4000-8000-000000000001',
    'ffffffff-0000-1000-8000-000000000001',
    '00000001-0001-1000-8000-000000000001',
    '00000000-0000-3000-8000-000000000001',
  ]
  checkOrder(setup(t), 'uuid', values, [1, 2, 3, 0], values[3], [1, 2])
})

for (const type of ['uuid', 'timeuuid']) {
  test(type + ' resolves tied timestamps with the Cassandra byte ordering', (t) => {
    const values = ['00', '80', 'ff'].map((seq) => '00000001-0000-1000-81' + seq + '-000000000001')
    const signed = type === 'timeuuid'
    checkOrder(
      setup(t),
      type,
      values,
      signed ? [1, 2, 0] : [0, 1, 2],
      values[0],
      signed ? [1, 2] : [],
    )
  })
}

test('decimal clustering identity keeps the first scale and leaves partition bytes distinct', (t) => {
  const db = setup(t)
  db.execute('CREATE TABLE prices (p decimal,k decimal,v int,PRIMARY KEY(p,k))')
  db.execute('INSERT INTO prices(p,k,v) VALUES(1.0,2.00,10)')
  db.execute('INSERT INTO prices(p,k,v) VALUES(1.00,2.00,20)')
  const query = 'SELECT k,v FROM prices WHERE p=1.0'
  assert.deepEqual(db.execute(query + ' AND k=2.0').rows, [{ k: '2.00', v: 10 }])
  assert.deepEqual(db.execute(query + ' AND k IN (2,2.000)').rows, [{ k: '2.00', v: 10 }])
  assert.equal(db.execute('UPDATE prices SET v=11 WHERE p=1.0 AND k=2 IF v=10').applied, true)
  db.execute('INSERT INTO prices(p,k,v) VALUES(1.0,2.000,12)')
  assert.deepEqual(db.execute(query).rows, [{ k: '2.00', v: 12 }])
  assert.deepEqual(db.execute('SELECT v FROM prices WHERE p=1.00').rows, [{ v: 20 }])
  assert.deepEqual(db.execute('SELECT v FROM prices WHERE p=1.000').rows, [])
})

test('partition equality and IN agree on scans and direct lookups', (t) => {
  const db = setup(t)
  db.execute('CREATE TABLE prices(p decimal,s int,k decimal,v int,PRIMARY KEY((p,s),k))')
  db.execute('INSERT INTO prices(p,s,k,v) VALUES(1.0,1,2.00,10)')
  db.execute('INSERT INTO prices(p,s,k,v) VALUES(1.00,1,2.00,20)')
  const select = 'SELECT v FROM prices WHERE '
  function checkPrices() {
    assert.deepEqual(db.execute(select + 'p IN (1.0,3,4) AND s=1 AND k=2').rows, [{ v: 10 }])
    assert.deepEqual(db.execute(select + 'p=1.00 AND s IN (1,2,3) AND k=2').rows, [{ v: 20 }])
  }
  // Three candidates trigger a scan with two partitions and direct lookups with three.
  checkPrices()
  db.execute('INSERT INTO prices(p,s,k,v) VALUES(9,1,2,90)')
  checkPrices()
})

test('bound IN lists keep negative decimal scales for reads, updates and deletes', (t) => {
  const db = setup(t)
  db.execute('CREATE TABLE prices(p decimal PRIMARY KEY,v int)')
  db.execute('INSERT INTO prices(p,v) VALUES(1e2,1)')
  db.execute('INSERT INTO prices(p,v) VALUES(100,2)')
  const select = 'SELECT v FROM prices WHERE p IN ?'
  assert.deepEqual(db.execute(select, [['1e2']]).rows, [{ v: 1 }])
  db.execute('UPDATE prices SET v=3 WHERE p IN ?', [['1e2']])
  assert.deepEqual(db.execute('SELECT v FROM prices WHERE p=1e2').rows, [{ v: 3 }])
  db.execute('DELETE FROM prices WHERE p IN ?', [['1e2']])
  assert.deepEqual(db.execute('SELECT v FROM prices').rows, [{ v: 2 }])
})

test('nested decimal clustering keys match across scales, signs and powers of ten', (t) => {
  const db = setup(t)
  db.execute(
    'CREATE TABLE prices(p int,k tuple<int,frozen<list<decimal>>>,id int,PRIMARY KEY(p,k))',
  )
  const insert = 'INSERT INTO prices(p,k,id) VALUES (1,?,?)'
  const first = [4, ['-1.50', '0.00', '3000']]
  const alternate = [4, ['-1.500', '0', '3e3']]
  db.execute(insert, [first, 1])
  db.execute(insert, [alternate, 2])
  const select = 'SELECT k,id FROM prices WHERE p=1'
  assert.deepEqual(db.execute(select).rows, [{ k: first, id: 2 }])
  assert.deepEqual(db.execute(select + ' AND k=?', [alternate]).rows, [{ k: first, id: 2 }])
})

test('grouping, conditional batches and IN mutations share decimal clustering equality', (t) => {
  const db = setup(t)
  db.execute('CREATE TABLE prices(p int,k decimal,seq int,rate int,PRIMARY KEY(p,k,seq))')
  db.execute('INSERT INTO prices(p,k,seq,rate) VALUES(1,1.0,1,100)')
  db.execute('INSERT INTO prices(p,k,seq,rate) VALUES(1,1.00,2,101)')
  assert.deepEqual(db.execute('SELECT k,count(*) AS n FROM prices WHERE p=1 GROUP BY k').rows, [
    { k: '1.0', n: 2n },
  ])
  const result = db.execute(`BEGIN BATCH
  UPDATE prices SET rate=103 WHERE p=1 AND k=1 AND seq=1 IF rate=100;
  UPDATE prices SET rate=104 WHERE p=1 AND k=1 AND seq=2 IF rate=101;
  APPLY BATCH`)
  assert.equal(result.applied, true)
  assert.deepEqual(db.execute('SELECT rate FROM prices WHERE p=1 AND k=1').rows, [
    { rate: 103 },
    { rate: 104 },
  ])
  db.execute('CREATE TABLE counts(p int,k decimal,n counter,PRIMARY KEY(p,k))')
  db.execute('UPDATE counts SET n=n+1 WHERE p=1 AND k IN (1.0,1.00,2.00)')
  assert.deepEqual(db.execute('SELECT k,n FROM counts WHERE p=1').rows, [
    { k: '1.0', n: 1n },
    { k: '2.00', n: 1n },
  ])
})
