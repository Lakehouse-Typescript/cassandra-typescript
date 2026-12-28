# Cassandra TypeScript — Embedded CQL database for Node.js

Run Cassandra Query Language (CQL) inside Node.js or connect a Cassandra driver to a local server. The single-node TypeScript engine targets Apache Cassandra 5.0 and native protocol v4 for development and integration tests.

Node.js 22.15+ · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/cassandra-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/cassandra-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs)

<a id="start-from-source"></a>

## Quick start

Run these commands from the repository root.

```sh
npm ci
npm run build
```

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

[Driver and storage guide](GUIDE.md) · [Paging](GUIDE.md#index-and-page-through-readings) · [CLI](docs/cli.md) · [Compatibility](docs/compatibility.md)
