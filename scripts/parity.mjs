import assert from 'node:assert/strict'
import { randomBytes } from 'node:crypto'
import cassandra from 'cassandra-driver'
import { startServer } from '../dist/server.js'

const port = Number(process.env.CASSANDRA_PORT)
assert(
  Number.isInteger(port) && port > 0,
  'Set CASSANDRA_PORT to a disposable local Cassandra 5.0 instance',
)
const server = await startServer({ port: 0 })
const ks = 'parity_' + randomBytes(8).toString('hex')
const clients = [port, server.port].map(
  (port) =>
    new cassandra.Client({
      contactPoints: ['127.0.0.1:' + port],
      localDataCenter: 'datacenter1',
      protocolOptions: { maxVersion: 4 },
      encoding: { useBigIntAsLong: true, useBigIntAsVarint: true },
    }),
)
let checks = 0,
  failed = 0
const created = []
async function run(client, q, params, opts) {
  try {
    const response = await client.execute(q, params, opts)
    if (!response.rows) return []
    const rows = []
    for await (const row of response)
      rows.push(JSON.parse(JSON.stringify(row, (_, x) => (typeof x === 'bigint' ? x + 'n' : x))))
    return rows
  } catch (e) {
    if (!(e instanceof cassandra.errors.ResponseError)) throw e
    return { code: e.code, message: e.message }
  }
}
async function compare(cql, params = [], options = {}, error = false) {
  const q = cql.replaceAll('@', ks + '.')
  const [ref, actual] = await Promise.all(clients.map((c) => run(c, q, params, options)))
  checks++
  try {
    if (error) {
      assert.ok(ref.code, JSON.stringify(ref))
      assert.equal(actual.code, ref.code)
    } else {
      assert.ok(Array.isArray(ref), JSON.stringify(ref))
      assert.deepEqual(actual, ref)
    }
  } catch (e) {
    failed++
    console.error(cql, JSON.stringify({ ref, actual }))
  }
}
try {
  for (const c of clients) {
    await c.execute(
      'CREATE KEYSPACE ' +
        ks +
        " WITH replication = {'class':'SimpleStrategy','replication_factor':1}",
    )
    created.push(c)
  }
  await compare(
    'CREATE TABLE @events (tenant text, day int, seq int, title text, n bigint, owner text static, PRIMARY KEY ((tenant, day), seq)) WITH CLUSTERING ORDER BY (seq DESC)',
  )
  for (const [name, day, seq] of [
    ['東京', 1, 1],
    ['abc', 1, 1],
    ['abc', 1, 2],
    ['abc', 1, -3],
    ['abc', 1, 4],
    ['abc', 2, 2],
    ['long-key-1234567890', 3, 9],
  ]) {
    await compare(
      'INSERT INTO @events (tenant,day,seq,title,n) VALUES (?,?,?,?,?)',
      [name, day, seq, "it's " + seq, BigInt(seq)],
      { prepare: true },
    )
  }
  for (const q of [
    "UPDATE @events SET owner='Me' WHERE tenant='abc' AND day=1",
    'SELECT * FROM @events',
    "SELECT seq,title FROM @events WHERE tenant='abc' AND day=1 AND seq >= -3 AND seq < 4 ORDER BY seq ASC LIMIT 2",
    'SELECT DISTINCT tenant,day,owner FROM @events',
    'SELECT * FROM @events PER PARTITION LIMIT 1',
    'SELECT tenant,day,token(tenant,day) AS ring FROM @events',
    "SELECT * FROM @events WHERE token(tenant,day)>=token('abc',1)",
    'SELECT tenant,day,count(*) AS rows_in_group,sum(n) FROM @events GROUP BY tenant,day',
    "SELECT seq,count(*) FROM @events WHERE tenant='abc' AND day=1 GROUP BY seq LIMIT 2",
    "SELECT count(*),sum(n),min(seq),max(seq),avg(seq) FROM @events WHERE tenant='abc' AND day=1",
    'SELECT title AS label FROM @events WHERE seq=2 ALLOW FILTERING',
    "UPDATE @events SET title='new' WHERE tenant='abc' AND day=1 AND seq=1 IF title='bad'",
    "UPDATE @events SET title='new' WHERE tenant='abc' AND day=1 AND seq=1 IF title='it''s 1'",
    "INSERT INTO @events(tenant,day,seq,n) VALUES ('abc',1,1,0) IF NOT EXISTS",
    "DELETE FROM @events WHERE tenant='abc' AND day=1 AND seq >= 2",
    "SELECT * FROM @events WHERE tenant='abc' AND day=1",
    "DELETE title FROM @events WHERE tenant='abc' AND day=1 AND seq=1",
    'SELECT * FROM @events',
    'ALTER TABLE @events ADD active boolean',
    'SELECT * FROM @events',
    'ALTER TABLE @events DROP active',
  ])
    await compare(q)
  await compare(
    'SELECT * FROM @events WHERE tenant=? AND day=? AND seq IN ?',
    ['abc', 1, [-3, 1]],
    { prepare: true, fetchSize: 1 },
  )
  await compare('SELECT * FROM @events', [], { prepare: true, fetchSize: 2 })
  for (const q of [
    'CREATE TABLE @cells (k int PRIMARY KEY,a text,b int)',
    "INSERT INTO @cells (k,a,b) VALUES (1,'z',1) USING TIMESTAMP 100",
    "UPDATE @cells USING TIMESTAMP 99 SET a='y' WHERE k=1",
    "UPDATE @cells USING TIMESTAMP 100 SET a='a' WHERE k=1",
    'SELECT *,a FROM @cells',
    'SELECT k,a,b,writetime(a),writetime(b),ttl(a) FROM @cells',
    'DELETE b FROM @cells USING TIMESTAMP 100 WHERE k=1',
    'UPDATE @cells USING TIMESTAMP 100 SET b=3 WHERE k=1',
    'SELECT * FROM @cells',
    'DELETE FROM @cells USING TIMESTAMP 200 WHERE k=1',
    "INSERT INTO @cells(k,a) VALUES (1,'back') USING TIMESTAMP 190",
    'SELECT * FROM @cells',
    "BEGIN BATCH INSERT INTO @cells (k,a) VALUES (1,'fresh'); INSERT INTO @cells (k,a) VALUES (2,'second'); APPLY BATCH",
    'SELECT * FROM @cells',
    'CREATE TABLE @collections (k int PRIMARY KEY, a list<int>, b set<text>, c map<text,int>, d tuple<int,text>)',
    "INSERT INTO @collections(k,a,b,c,d) VALUES (0,[3,1],{'z','a'},{'x':1},(4,'abc'))",
    "UPDATE @collections SET a=a+[2],b=b-{'a'},c=c+{'y':2} WHERE k=0",
    'SELECT * FROM @collections',
    "SELECT k FROM @collections WHERE b CONTAINS 'z' ALLOW FILTERING",
    "SELECT k FROM @collections WHERE c CONTAINS KEY 'x' ALLOW FILTERING",
    'SELECT k FROM @collections WHERE c CONTAINS 42 ALLOW FILTERING',
    "UPDATE @collections SET a[0]=7,c['z']=3 WHERE k=0",
    'SELECT * FROM @collections',
    "DELETE a[1],c['y'] FROM @collections WHERE k=0",
    'SELECT * FROM @collections',
    'CREATE TABLE @counts(k int PRIMARY KEY,n counter)',
    'UPDATE @counts SET n=n+42 WHERE k=1',
    'UPDATE @counts SET n=n-7 WHERE k=1',
    'SELECT * FROM @counts',
    'CREATE TABLE @scalars(k int PRIMARY KEY,a tinyint,b smallint,c bigint,d boolean,e float,f double,g decimal,h varint,i uuid,j date,l time,m timestamp,n inet,o blob,p ascii)',
    "INSERT INTO @scalars(k,a,b,c,d,e,f,g,h,i,j,l,m,n,o,p) VALUES(1,-128,32767,-9223372036854775808,true,1.25,2.75,-123.456,922337203685477580800,01234567-1234-4abc-abcd-0123456789ab,'2025-02-23','01:02:03.123','2024-12-01T00:00:00Z','::1',0x00ff,'hello')",
    'SELECT * FROM @scalars',
    'CREATE TYPE @point (x int, y int, label text)',
    'CREATE TABLE @positions(k int PRIMARY KEY, pos frozen<point>, trail list<frozen<point>>)',
    "INSERT INTO @positions (k,pos,trail) VALUES (1,{x:3,y:4,label:'here'},[{x:2,y:3}])",
    'SELECT * FROM @positions',
    'CREATE TABLE @transfer(account int,sub int,balance int,PRIMARY KEY(account,sub))',
    'INSERT INTO @transfer(account,sub,balance) VALUES (1,1,50)',
    'INSERT INTO @transfer(account,sub,balance) VALUES (1,2,10)',
    'BEGIN BATCH UPDATE @transfer SET balance=30 WHERE account=1 AND sub=1 IF balance=50; UPDATE @transfer SET balance=30 WHERE account=1 AND sub=2 IF balance=5; APPLY BATCH',
    'SELECT * FROM @transfer',
    'BEGIN BATCH UPDATE @transfer SET balance=30 WHERE account=1 AND sub=1 IF balance=50; UPDATE @transfer SET balance=30 WHERE account=1 AND sub=2 IF balance=10; APPLY BATCH',
    'SELECT * FROM @transfer',
    'UPDATE @transfer SET balance=10 WHERE account IN (2,3) AND sub IN (1,2,3)',
    'SELECT * FROM @transfer',
    'DELETE FROM @transfer WHERE account IN (2,3) AND sub IN (1,2)',
    'SELECT * FROM @transfer',
    'TRUNCATE @cells',
    'SELECT * FROM @cells',
  ])
    await compare(q, [], {}, q === 'SELECT *,a FROM @cells')
  for (const q of [
    'SELECT bogus FROM @events',
    'SELECT * FROM @events WHERE seq=1',
    'DELETE FROM @events WHERE day=1',
    'INSERT INTO @events(day) VALUES (1)',
    'SELECT * FROM @events LIMIT 0',
    "UPDATE @events SET seq=4 WHERE tenant='abc' AND day=1 AND seq=1",
  ])
    await compare(q, [], {}, true)
  await compare(
    'CREATE TABLE @products (shop int, sku int, color text, price decimal, owner text static, attrs map<text,int>, tags set<text>, codes frozen<list<int>>, PRIMARY KEY(shop,sku)) WITH CLUSTERING ORDER BY (sku DESC)',
  )
  for (const shop of [1, 2, 3]) {
    for (const sku of [5, 1, 3, 2, 4]) {
      await compare(
        "INSERT INTO @products(shop, sku, color,price,owner,attrs,tags,codes) VALUES (?, ?, ?, 1.50, 'Ada', {'x':7}, {'red','big'}, [1,2])",
        [shop, sku, sku % 2 ? 'blue' : 'red'],
        { prepare: true },
      )
    }
  }
  for (const q of [
    'SELECT shop,sku FROM @products WHERE price=1.5 ALLOW FILTERING',
    'CREATE INDEX by_color ON @products(color)',
    'CREATE INDEX IF NOT EXISTS by_color ON @products(color)',
    'CREATE INDEX ON @products(tags)',
    'CREATE INDEX ON @products(keys(attrs))',
    'CREATE INDEX ON @products(values(attrs))',
    'CREATE INDEX ON @products(entries(attrs))',
    'CREATE INDEX ON @products(full(codes))',
    'CREATE INDEX ON @products(price)',
    'CREATE INDEX ON @products(sku)',
    'CREATE INDEX ON @products(owner)',
    "SELECT index_name, kind, options FROM system_schema.indexes WHERE keyspace_name='@KS' AND table_name='products'",
    "SELECT * FROM @products WHERE color='red'",
    "SELECT * FROM @products WHERE owner='Ada'",
    'SELECT * FROM @products WHERE sku=1',
    'SELECT * FROM @products WHERE price=1.5',
    'SELECT * FROM @products WHERE price=1.50',
    "SELECT sku FROM @products WHERE tags CONTAINS 'red'",
    "SELECT * FROM @products WHERE attrs CONTAINS KEY 'x'",
    'SELECT * FROM @products WHERE attrs CONTAINS 7',
    "SELECT * FROM @products WHERE attrs['x']=7",
    'SELECT * FROM @products WHERE codes=[1,2]',
    "SELECT * FROM @products WHERE shop=2 AND sku>=2 AND color='blue'",
    "SELECT * FROM @products WHERE color='blue' AND attrs CONTAINS 7 ALLOW FILTERING",
    "UPDATE @products SET color='black',attrs['x']=9 WHERE shop=1 AND sku=2",
    "SELECT shop,sku FROM @products WHERE attrs['x']=9",
    'DELETE FROM @products WHERE shop=3 AND sku>=3',
    'DELETE FROM @products WHERE shop=2',
    "SELECT * FROM @products WHERE color='blue'",
    "SELECT * FROM @products WHERE owner='Ada'",
    "SELECT * FROM @products WHERE tags CONTAINS 'red'",
  ])
    await compare(q.replace('@KS', ks))
  for (const q of [
    'CREATE INDEX ON @products(shop)',
    'CREATE INDEX ON @products(color)',
    'CREATE INDEX ON @products(keys(tags))',
    'ALTER TABLE @products DROP color',
    "SELECT * FROM @products WHERE color='red' AND sku=2",
    "SELECT * FROM @products WHERE color='blue' AND shop IN (1,2)",
    "SELECT * FROM @products WHERE color='blue' AND shop=3 ORDER BY sku ASC",
    'DROP INDEX @missing',
  ])
    await compare(q, [], {}, true)
  for (const [q, values] of [
    ['SELECT shop,sku FROM @products WHERE color=?', ['blue']],
    ['SELECT shop,sku FROM @products WHERE attrs[?]=?', ['x', 7]],
    ['SELECT shop,sku FROM @products WHERE shop=? AND sku>=? ORDER BY sku ASC LIMIT 3', [1, 2]],
    ['SELECT shop,sku FROM @products PER PARTITION LIMIT 2 LIMIT 3', []],
    ['SELECT shop,sku FROM @products WHERE shop IN (1,3)', []],
  ])
    await compare(q, values, { prepare: true, fetchSize: 1 })
  await compare('DROP INDEX @by_color')
  await compare('DROP INDEX IF EXISTS @by_color')
  await compare("SELECT * FROM @products WHERE color='red'", [], {}, true)
  await compare('TRUNCATE @products')
  await compare("SELECT * FROM @products WHERE tags CONTAINS 'red'")
  // Replay a deterministic stream of delayed mutations. Compare every visible row after each write.
  let seed = 0x5ea1
  function random(n) {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
    return Math.floor((seed / 4294967296) * n)
  }
  await compare('CREATE TABLE @replay(p int,c int,v text,n int,PRIMARY KEY(p,c))')
  for (let i = 0; i < 160; i++) {
    const p = random(4),
      c = random(7) - 3,
      stamp = 1000 + random(20),
      n = random(50),
      tag = 'val' + random(10)
    const where = ' WHERE p=' + p + ' AND c=' + c
    const using = ' USING TIMESTAMP ' + stamp
    const op = random(10)
    const q =
      op < 3
        ? 'INSERT INTO @replay(p,c,v,n) VALUES (' +
          [p, c, "'" + tag + "'", n].join(',') +
          ')' +
          using
        : op < 5
          ? 'UPDATE @replay' + using + " SET v='" + tag + "'" + where
          : op === 5
            ? 'UPDATE @replay' + using + ' SET n=' + n + where
            : op === 6
              ? 'DELETE v FROM @replay' + using + where
              : op === 7
                ? 'DELETE FROM @replay' + using + where
                : op === 8
                  ? 'DELETE FROM @replay' + using + ' WHERE p=' + p + ' AND c>=' + c
                  : 'DELETE FROM @replay' + using + ' WHERE p=' + p
    await compare(q)
    await compare('SELECT p,c,v,n,writetime(v),writetime(n) FROM @replay')
  }
  console.log(
    checks -
      failed +
      '/' +
      checks +
      ' matched Apache Cassandra ' +
      (await clients[0].execute('SELECT release_version FROM system.local')).first()
        .release_version,
  )
  assert.equal(failed, 0)
} finally {
  try {
    for (const c of created) await c.execute('DROP KEYSPACE ' + ks)
  } finally {
    await Promise.allSettled(clients.map((c) => c.shutdown()))
    await server.close()
  }
}
