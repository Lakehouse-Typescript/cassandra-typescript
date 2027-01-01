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
