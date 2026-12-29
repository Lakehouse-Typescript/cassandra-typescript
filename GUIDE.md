# Cassandra driver, indexing and storage guide

[Quick start](README.md) · [Paging](#index-and-page-through-readings) · [Driver testing](#use-a-driver-in-a-test) · [Persistence](#persistence)

## Connect a driver

Use Node.js 22.15 or newer and npm. For in-process CQL, run the first two
commands and continue with [Embedded database](README.md#embedded-database). To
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

## Index and page through readings

Run this inside the [embedded example](README.md#embedded-database), before closing the database. The index includes the existing readings and tracks later changes. A lookup by temperature can now find readings across sensors.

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

## Commit stream progress with rows

Use an embedded session to save a source position together with its CQL mutations.
This example continues the [readings example](README.md#embedded-database).
The first event for this consumer has Kafka offset `42`, so the next position is `43`.

```js
const stream = 'readings:partition-0'
const expected = lab.readStreamCheckpoint('readings', stream)
if (expected.value === null) {
  const applied = lab.commitStreamBatch('readings', stream, expected, '43', [
    {
      cql: 'INSERT INTO readings (sensor, seq, temperature) VALUES (?, ?, ?)',
      params: ['roof', 3, 13.5],
    },
  ])
  if (applied) console.log('Ready to acknowledge offset 43')
}
```

Pass the exact table name in the session's selected keyspace and a stable,
nonempty stream key. `readStreamCheckpoint` returns `{ tableId, value }`.
A new stream starts with `value: null`. Choose a distinct text value for each
new position. For multiple partitions, a JSON object with offsets encoded as
decimal strings keeps the full integer precision.

Both methods are synchronous. The commit compares the table ID and previous value
before it evaluates the statements. A match returns `true` and publishes the rows
and next value together. On `false`, read the checkpoint again and rebuild the
pending batch from that position. A filtered batch can pass `[]` to advance just
the checkpoint.

Use unconditional `INSERT`, `UPDATE` and `DELETE` statements for that table.
The session assigns increasing microsecond timestamps in input order, including
when several events update one cell. `USING TTL` controls row expiration separately
from the stream position. Ordinary CQL batches retain their shared timestamp.

With a database path, one synced journal record contains the mutations and the
stream update. A database checkpoint, restart, index change or schema alteration
preserves progress. `TRUNCATE` clears rows and stream positions together. Dropping
and recreating the table gives it a fresh table ID.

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
