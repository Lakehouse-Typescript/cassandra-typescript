# Compatibility and verification

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[Execution model](#execution-model) · [Secondary indexes](#secondary-indexes) · [Paging](#paging) · [Embedded values](#embedded-values) · [Value order and upgrades](#value-order-and-upgrades) · [Reproduce the checks](#reproduce-the-checks)

The project targets a practical subset of [Apache Cassandra 5.0 CQL](https://cassandra.apache.org/doc/latest/cassandra/developing/cql/dml.html) and the [native v4 protocol](https://github.com/apache/cassandra/blob/cassandra-5.0/doc/native_protocol_v4.spec). The comparison suite runs identical queries through the Apache Node.js driver on both servers.

## Execution model

| Area | Behavior |
| --- | --- |
| Schema | CREATE and DROP for keyspaces, tables and user-defined types. ALTER TABLE ADD and DROP, default TTL, TRUNCATE, USE and DESCRIBE. |
| Keys | Composite partition keys, ordered clustering columns, static cells, equality and range restrictions, IN, and Murmur3 token scans. |
| Indexes | CREATE INDEX, DROP INDEX, DESCRIBE INDEX, driver discovery through `system_schema.indexes`, scalar equality and collection lookups. |
| Reads | Projections, aliases, DISTINCT, ORDER BY, GROUP BY, LIMIT, PER PARTITION LIMIT, ALLOW FILTERING, CONTAINS and CONTAINS KEY. |
| Functions | count, sum and avg for supported numeric types, min, max, ttl, writetime, token, uuid, now, currentTimeUUID and currentTimestamp. |
| Mutations | INSERT, UPDATE, DELETE, counters, collection updates, list and map element writes, timestamp reconciliation, TTL and row, partition and range deletes. |
| Conditions | IF EXISTS, IF NOT EXISTS, comparisons, and conditional batches within one table and partition. Every condition observes the same pre-batch state. |
| Drivers | Startup, options, schema registration, queries, prepared statements, batches, paging, and metadata for local discovery. |

The TCP listener binds to IPv4 loopback. Use a trusted local machine. Connections use plaintext and grant full access to the database. The server advertises the Cassandra 5.0.9 compatibility version for driver discovery.

A single process orders requests. Consistency and replication settings describe client requests and schema metadata. A conditional write is an atomic local operation. For replicated storage, distributed consensus, access control, TLS, storage-attached indexes (SAI), materialized views, vector search, or native SSTables, use Apache Cassandra.

Collections and user-defined values reconcile as whole cells. A collection edit rewrites the cell, including its timestamp and expiry. Compaction settings are retained as schema metadata. Use the embedded checkpoint API to compact local storage.

## Secondary indexes

The engine supports a subset of [Cassandra legacy secondary indexes](https://cassandra.apache.org/doc/latest/cassandra/developing/cql/indexing/2i/2i-overview.html). Index names are unique within a keyspace. Use `CREATE INDEX IF NOT EXISTS` and `DROP INDEX IF EXISTS` for repeatable schema setup.

| Target in CREATE INDEX | Example restriction |
| --- | --- |
| `events (tag)` | `tag = 'urgent'` |
| `events (labels)` for a list or set | `labels CONTAINS 'red'` |
| `events (VALUES(attrs))` for a map | `attrs CONTAINS 10` |
| `events (KEYS(attrs))` | `attrs CONTAINS KEY 'size'` |
| `events (ENTRIES(attrs))` | `attrs['size'] = 10` |
| `events (FULL(codes))` for a frozen list | `codes = [1, 2]` |

One indexed predicate can serve a cross-partition query. Use `ALLOW FILTERING` for additional filters. The planner chooses a matching index and checks the full predicate against live data. Index terms use the encoded CQL bytes, including decimal scale. To change an indexed column, drop its dependent indexes first. Index definitions persist in the journal. Use this build or a later compatible build to open journals with index edits.

## Paging

The embedded API and native protocol v4 share the same continuation logic. Ordinary scans resume after the last returned primary key, including when that row has since been deleted. Each request sees current data and TTLs. Inserts before the cursor stay behind it. Grouped results and globally ordered multi-partition reads recompute the result and resume by offset. Use a stable dataset for a consistent traversal.

Page states belong to the table, query text and bound values. Treat them as opaque local data. When upgrading from the earlier offset-only format, restart ongoing traversals at the first page.

## Embedded values

| CQL | JavaScript |
| --- | --- |
| ascii, text, varchar, uuid, timeuuid, inet | string |
| tinyint, smallint, int, float, double | number |
| bigint, counter, varint | bigint |
| decimal | exact decimal string |
| date, time, timestamp | calendar date string, bigint nanoseconds since midnight, Date |
| boolean, blob | boolean, Buffer |
| list, set, map | Array, Set, Map |
| tuple, user-defined type | positional array, object keyed by field name |

Use a JavaScript `bigint` for large integral inputs. Map inputs also accept objects with string keys. Driver clients use the value types of their respective libraries.

### Calendar dates

A CQL `date` covers every day from `-5877641-06-23` through `+5881580-07-11`.
The embedded reader returns an ISO calendar string. For a write, supply that
string or the unsigned 32-bit CQL day code. The code `2147483648` represents
`1970-01-01`, and each step adds one calendar day. The [Apache Cassandra
date serializer](https://github.com/apache/cassandra/blob/cassandra-5.0/src/java/org/apache/cassandra/serializers/SimpleDateSerializer.java)
uses the same offset. The Node.js driver's one-argument
`new cassandra.types.LocalDate(0)` counts **signed days from the epoch** and
represents that same date. Its four-byte wire value connects both conventions.

## Value order and upgrades

Clustering scans, range filters and conditional writes use CQL value order.
Tuples and user-defined values compare field by field. Lists, sets and maps
compare entries in order, with a shorter matching prefix first. For floats
and doubles, negative zero sorts before positive zero and `NaN` sorts last.

A decimal clustering key of `1.00` finds a row written with `1.0`. The row
keeps the original scale. Partition keys and index terms use the encoded
decimal bytes. Drivers can bind map and set columns in any iteration order.

For a decimal partition key, `1e2` and `100` identify different partitions
even though the embedded API displays both as `"100"`. Keep the original
scale when binding the key. For example, pass `[['1e2']]` as the parameters
for `WHERE p IN ?` to target only the partition written with `1e2`.

After upgrading, start fresh page traversals for tables using these key types.
When opening an older journal, the database rebuilds key lookups in memory.
If two stored keys identify the same row or partition, opening stops with the
table name and leaves the journal intact. Use the previous version on a copy
to review the affected rows, choose one record per logical key and import
the reconciled data into a fresh directory.

## Reproduce the checks

Run from the repository root after `npm ci`.

| Command | What it exercises |
| --- | --- |
| `npm test` | Local engine, Node.js driver, protocol framing, concurrency, disk recovery and failure cases |
| `npm run benchmark` | Opt-in [read, write and paging measurements](performance.md) on a seeded in-memory dataset |
| `npm run typecheck` and `npm run lint` | Strict TypeScript and formatting |
| `npm run test:package` | Offline installation of the packed archive, strict consumer types, both entry points, CLI aliases and persistence |
| `CASSANDRA_PORT=19142 npm run test:parity` | A disposable local Apache Cassandra 5.0 instance with data center datacenter1. The script creates and drops its own randomly named keyspace. |
| `CASSANDRA_HOME=/path/to/apache-cassandra-5.0.9 npm run test:clients` | Java driver and cqlsh shipped with the binary distribution. Set JAVA_HOME and CQLSH_PYTHON for the local JDK and Python interpreter. |
| `TEMPORAL_DIST=/path/to/temporal/dist npm run test:temporal` | A local build of the sibling Temporal project. Validates its history, matching and namespace schemas, nested event values and namespace lifecycle against an ephemeral server. |

The reference run used Apache Cassandra 5.0.9, Node.js driver 4.10.0, Java driver 3.12.1 and cqlsh 6.2.0. The parity checks include 160 seeded, out-of-order writes and deletes, each followed by a comparison of row contents and write times. The suite compares returned values and selected CQL error codes. Each check covers its particular workload.
