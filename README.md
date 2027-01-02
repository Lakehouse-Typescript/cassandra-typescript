# Cassandra TypeScript - Run CQL queries in an embedded Node.js database

Test Cassandra queries locally in Node.js. Run Cassandra Query Language (CQL) directly against the embedded engine or connect your usual driver to a local server. This single-node implementation targets Apache Cassandra 5.0 and native protocol v4.

Node.js 22.15+ · [`cassandra-typescript` on npm](https://www.npmjs.com/package/cassandra-typescript) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/cassandra-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/cassandra-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

<a id="start-from-source"></a>

## Quick start

Install the database in your Node.js project.

```sh
npm install cassandra-typescript
```

## Embedded database

Save this as `readings.mjs` in the same directory. Run `node readings.mjs` to store two temperature readings from a rooftop sensor and fetch the latest one.

```js
import { openDatabase } from 'cassandra-typescript'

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

The query returns `[{ seq: 2, temperature: 13 }]`. The partition key selects the `roof` sensor, and `seq DESC` puts its newest reading first. `LIMIT 1` picks that row.

`execute` and `batch` run synchronously. Sessions share the same data, and each session can select its own keyspace with `USE`.

Conditional queries return `applied` alongside the result rows. Bind `null` to clear a cell, or import `UNSET` to keep its current value.

For TypeScript, pass the projected row type to `execute<Row>(cql, params)`. The type describes the result you expect. The database validates bound values against the schema at runtime.

## Command line

Run `npx cassandra-typescript --help` for options or `npx cassandra-typescript --version` to check the installed version. The package also provides the `cassandra` command.

Run `npx cassandra-typescript -e "SELECT key FROM system.local"` to read the local system key. The response contains `{"key":"local"}`. The [schema replay example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/evolving-orders.md) shows how Cassandra serves the latest order while Delta keeps earlier revisions.

[Driver and storage guide](GUIDE.md) · [Paging](GUIDE.md#index-and-page-through-readings) · [CLI](docs/cli.md) · [Compatibility](docs/compatibility.md)

## Run the example locally

After installing dependencies, run `npm run demo` from the repository root to try the [local example](examples/quickstart.mjs). The latest rooftop reading is 13 degrees.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `cassandra`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `cassandra` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/cassandra" --version
```
