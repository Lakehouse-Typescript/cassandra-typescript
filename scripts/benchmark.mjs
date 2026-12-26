import assert from 'node:assert/strict'
import { performance } from 'node:perf_hooks'
import { openDatabase } from '../dist/index.js'
import { startServer } from '../dist/server.js'
import cassandra from 'cassandra-driver'

const db = openDatabase()
const exec = (q, args) => db.execute(q, args).rows
exec("CREATE KEYSPACE bench WITH replication={'class':'SimpleStrategy','replication_factor':1}")
exec('USE bench')
exec('CREATE TABLE events (p int, c int, tag text, PRIMARY KEY(p,c))')
const insert = 'INSERT INTO events (p,c,tag) VALUES (?,?,?)'
const wide = 10000,
  partitions = 4096
const timings = {}
function median(nums) {
  return nums.sort((a, b) => a - b)[Math.floor(nums.length / 2)]
}
function bench(name, n, fn) {
  for (let i = 0; i < Math.min(4, n); i++) fn(i)
  const times = []
  for (let sample = 0; sample < 5; sample++) {
    const start = performance.now()
    for (let i = 0; i < n; i++) fn(i)
    times.push(((performance.now() - start) * 1000) / n)
  }
  timings[name] = +median(times).toFixed(2)
}
for (let p = 0; p < partitions; p++)
  for (let c = 0; c < 4; c++) exec(insert, [p, c, 't' + ((p * 4 + c) % 1024)])
for (let i = 0; i < wide; i++) exec(insert, [-1, (i * 977) % wide, 'wide'])
bench('pointRead', 2000, (i) => {
  const p = i % partitions
  assert.equal(
    exec('SELECT tag FROM events WHERE p=? AND c=?', [p, 1])[0].tag,
    't' + ((p * 4 + 1) % 1024),
  )
})
bench('pointWrite', 1500, (i) => exec(insert, [i % partitions, 1, 't' + ((i * 4 + 1) % 1024)]))
bench('partitionIn', 3, (i) =>
  assert.equal(
    exec('SELECT p,c FROM events WHERE p IN (?,?,?)', [i, i + 500, i + 3000]).length,
    12,
  ),
)
const cold = performance.now()
assert.equal(exec('SELECT c FROM events WHERE p=-1 ORDER BY c DESC LIMIT 10')[9].c, wide - 10)
timings.firstWideTop10 = +((performance.now() - cold) * 1000).toFixed(2)
bench('wideTop10', 8, () =>
  assert.equal(exec('SELECT c FROM events WHERE p=-1 ORDER BY c DESC LIMIT 10')[9].c, wide - 10),
)
bench('wideSlice', 8, (i) =>
  assert.equal(
    exec('SELECT c FROM events WHERE p=-1 AND c>=? AND c<? LIMIT 10', [7000 + i, 7500 + i])[9].c,
    7009 + i,
  ),
)
bench('tokenTop10', 3, () => assert.equal(exec('SELECT p FROM events LIMIT 10').length, 10))
bench('filteredTag', 3, (i) =>
  assert.equal(exec('SELECT p,c FROM events WHERE tag=? ALLOW FILTERING', ['t' + i]).length, 16),
)
bench('countAll', 3, () =>
  assert.equal(exec('SELECT count(*) AS n FROM events')[0].n, BigInt(wide + partitions * 4)),
)
const server = await startServer({ database: db, port: 0 })
const client = new cassandra.Client({
  contactPoints: [server.host + ':' + server.port],
  localDataCenter: 'datacenter1',
})
try {
  await client.connect()
  const pages = []
  for (let pass = 0; pass < 4; pass++) {
    const start = performance.now()
    const result = await client.execute('SELECT c FROM bench.events WHERE p=?', [-1], {
      prepare: true,
      fetchSize: 500,
    })
    let n = 0
    for await (const row of result) assert.equal(row.c, n++)
    assert.equal(n, wide)
    if (pass) pages.push((performance.now() - start) * 1000)
  }
  timings.driver20Pages = +median(pages).toFixed(2)
} finally {
  await client.shutdown()
  await server.close()
}
function changeTags(name) {
  let revision = 0
  bench(name, 1000, (i) => {
    if (!i) revision++
    exec(insert, [i, 1, 'new' + revision])
  })
  assert.equal(exec('SELECT tag FROM events WHERE p=500 AND c=1')[0].tag, 'new' + revision)
  for (let i = 0; i < 1000; i++) exec(insert, [i, 1, 't' + ((i * 4 + 1) % 1024)])
}
changeTags('changedWrite')
if (!process.argv.includes('--baseline')) {
  const start = performance.now()
  exec('CREATE INDEX by_tag ON events (tag)')
  timings.indexCreate = +((performance.now() - start) * 1000).toFixed(2)
  bench('indexedTag', 200, (i) =>
    assert.equal(exec('SELECT p,c FROM events WHERE tag=?', ['t' + i]).length, 16),
  )
  bench('denseIndexedTop10', 200, () =>
    assert.equal(exec("SELECT c FROM events WHERE tag='wide' LIMIT 10")[9].c, 9),
  )
  changeTags('indexedChangedWrite')
  assert.equal(exec("SELECT count(*) AS n FROM events WHERE tag='new6'")[0].n, 0n)
  assert.equal(exec("SELECT count(*) AS n FROM events WHERE tag='t1'")[0].n, 16n)
}
console.log(
  JSON.stringify(
    { node: process.version, rows: wide + partitions * 4, unit: 'microseconds', timings },
    null,
    2,
  ),
)
db.close()
