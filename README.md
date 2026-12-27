# Cassandra TypeScript — Embedded CQL database

Run Cassandra Query Language (CQL) in Node.js or connect a Cassandra driver to a local TypeScript database. The single-node engine includes storage and the native protocol, with zero runtime dependencies. The server listens on loopback.

[Quick start](#start-from-source) · [Paging](#index-and-page-through-readings) · [Features](https://github.com/Lakehouse-Typescript/cassandra-typescript/blob/main/FEATURES.md) · [CQL examples](#embedded-database) · [CLI](docs/cli.md) · [Compatibility](docs/compatibility.md)

Use it for local development, integration tests, and reproducible datasets. The compatibility target is Apache Cassandra 5.0 with native protocol v4. [Compatibility and verification](docs/compatibility.md) lists the verified CQL and driver workflows.

## Start from source

Use Node.js 22.15 or newer and npm. For in-process CQL, run the first two
commands and continue with [Embedded database](#embedded-database). To
connect a driver or `cqlsh`, run all three and leave the server running.

```sh
npm ci
npm run build
node dist/cli.js --port 9042 --path ./data
```

Connect to `127.0.0.1:9042` with local data center `datacenter1`. The server starts in memory when you omit `--path`. Use `--port 0` to pick an available port.

```sh
cqlsh 127.0.0.1 9042 -e 'SELECT cluster_name, data_center FROM system.local'
```

For a local npm install, run `npm pack` and install the resulting archive in your application. The package name is `@lakehouse-typescript/cassandra-typescript`. The installed [command line](docs/cli.md) exposes `cassandra`, `cassandra-ts`, and `cassandra-typescript`.

## Embedded database

Save this as `readings.mjs` in the built checkout and run `node readings.mjs`.
It runs in memory and prints `[{ seq: 2, temperature: 13 }]`. The partition key
selects one sensor and the descending clustering order puts its newest reading
first, so `LIMIT 1` fetches just that reading.

```js
import { openDatabase } from '@lakehouse-typescript/cassandra-typescript'

const db = openDatabase()
try {
  db.execute(`CREATE KEYSPACE lab WITH replication =
    {'class': 'SimpleStrategy', 'replication_factor': 1}`)
  const lab = db.session('lab')
  lab.execute(`CREATE TABLE readings (
    sensor text, seq int, temperature double,
    PRIMARY KEY (sensor, seq)
  ) WITH CLUSTERING ORDER BY (seq DESC)`)

  const cql = 'INSERT INTO readings (sensor, seq, temperature) VALUES (?, ?, ?)'
  lab.batch([
    { cql, params: ['roof', 1, 12.5] },
    { cql, params: ['roof', 2, 13.0] },
  ])
  const latest = lab.execute(
    'SELECT seq, temperature FROM readings WHERE sensor = ? LIMIT 1',
    ['roof'],
  )
  console.log(latest.rows) // [{ seq: 2, temperature: 13 }]
} finally {
  db.close()
}
```

`execute` and `batch` run synchronously. Sessions share data and maintain independent `USE` selections. A conditional result includes `applied` and the CQL result rows. Bind `null` to clear a cell, or import `UNSET` to keep its current value.

For TypeScript, pass the projected row type to `execute<Row>(cql, params)`. The type describes the result you expect. The database validates bound values against the schema at runtime.

## Index and page through readings

Run this inside the example above, before closing the database. The index includes the existing readings and tracks later changes. A lookup by temperature can now find readings across sensors.

```js
lab.execute('CREATE INDEX readings_by_temperature ON readings (temperature)')
const matches = lab.execute('SELECT sensor, seq FROM readings WHERE temperature = ?', [13])
console.log(matches.rows) // [{ sensor: 'roof', seq: 2 }]

const query = 'SELECT seq, temperature FROM readings WHERE sensor = ?'
let pageState
do {
  const page = lab.page(query, ['roof'], { pageSize: 1, pageState })
  console.log(page.rows)
  pageState = page.pageState
} while (pageState)
```

The two pages return sequence numbers `2` and `1` in that order. Try
`pageSize: 2` to retrieve both readings in one call. Use a larger page to
reduce round trips and a smaller one to limit the rows held at once.

Both `db.page<Row>()` and `session.page<Row>()` return a `QueryPage<Row>`. Pass the same CQL text and parameters with the returned Buffer to continue. You can change the page size between calls. The last page has an undefined `pageState`. See [read performance](docs/performance.md) for the cost of first reads, indexes and pagination.

## Use a driver in a test

Install `cassandra-driver` in the consuming application to run this example.

```js
import cassandra from 'cassandra-driver'
import { startServer } from '@lakehouse-typescript/cassandra-typescript/server'

const server = await startServer({ port: 0 })
const client = new cassandra.Client({
  contactPoints: [server.host + ':' + server.port],
  localDataCenter: 'datacenter1',
})
try {
  const result = await client.execute(
    'SELECT cluster_name FROM system.local WHERE key = ?',
    ['local'],
    { prepare: true },
  )
  console.log(result.first().cluster_name) // cassandra-typescript
} finally {
  await client.shutdown()
  await server.close()
}
```

Pass `{ database: db, port: 0 }` to share an existing embedded database with driver clients. The caller owns a supplied database and closes it after the server. The server owns and closes a database it creates.

## Persistence

`openDatabase({ path: './data' })` opens a directory for a single local writer. Each successful mutation or batch appends a checksummed record and syncs it to disk. Reopening replays complete records, trims a partial tail, and stops with the byte offset of any record whose checksum differs. TTL expiration uses wall time across restarts.

Call `db.checkpoint()` periodically to replace the journal with a snapshot of the current state. Checkpoints retain deletion timestamps so delayed writes reconcile correctly. The working set lives in memory, and checkpoints use extra memory and disk space for the snapshot. Back up the directory after `db.close()`. The snapshot format is specific to this package.

For repeatable TTL tests, provide a clock that returns milliseconds, such as `openDatabase({ clock: () => now })`. CQL `USING TIMESTAMP` takes microseconds and `USING TTL` takes seconds.

## Check recovery at a batch boundary

Replay a journal with a partial final batch. The storage tests verify that
complete batches keep their timestamps and binary values and that the next
write survives a second reopen.

```sh
npm ci
npm run build
node --test test/storage.test.mjs
```

## Handle errors

Import `CqlError` and `isCqlError` from
`@lakehouse-typescript/cassandra-typescript` or
`@lakehouse-typescript/cassandra-typescript/errors`. Use `isCqlError(error,
0x2200)` to narrow a caught value and its `code` in TypeScript. The guard
checks the error class and the exact code.