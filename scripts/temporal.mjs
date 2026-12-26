import assert from 'node:assert/strict'
import { pathToFileURL } from 'node:url'
import { resolve } from 'node:path'
import { startServer } from '../dist/server.js'

const root = resolve(process.env.TEMPORAL_DIST ?? '../temporal/dist', 'persistence')
const load = (file) => import(pathToFileURL(resolve(root, file + '.js')).href)
const { CassandraConnection } = await load('cassandra')
const server = await startServer({ port: 0 })
const config = {
  contactPoints: [server.host],
  port: server.port,
  keyspace: 'temporal',
  localDataCenter: 'datacenter1',
  connectTimeoutMs: 4000,
  requestTimeoutMs: 5000,
}
try {
  server.database.execute(
    "CREATE KEYSPACE temporal WITH replication={'class':'NetworkTopologyStrategy','datacenter1':1}",
  )
  const conn = await CassandraConnection.connect(config, {
    initializeHistorySchema: true,
    initializeMatchingSchema: true,
    initializeNamespaceSchema: true,
  })
  try {
    const result = await conn.execute(
      'SELECT count(*) FROM system_schema.tables WHERE keyspace_name=?',
      ['temporal'],
    )
    console.log('Temporal schema checks passed for ' + result.first().count + ' tables')
    const value = [{ encoding_type: 'binary', version: 1, data: Buffer.from([0, 255]) }]
    await conn.execute(
      'CREATE TABLE fixture(k int PRIMARY KEY, events list<frozen<serialized_event_batch>>)',
      [],
      { prepare: false },
    )
    await conn.execute('INSERT INTO fixture(k,events) VALUES (?,?)', [1, value])
    const events = (await conn.execute('SELECT events FROM fixture WHERE k=?', [1])).first().events
    assert.deepEqual(events, value)
    const { CassandraNamespaceStore } = await load('cassandra-namespaces')
    const store = new CassandraNamespaceStore(conn)
    const created = await store.ensureNamespace({
      id: crypto.randomUUID(),
      name: 'orders',
      description: 'Example',
      ownerEmail: '',
      retentionSeconds: 86400,
      createdAt: Date.now(),
    })
    assert.equal((await store.getNamespaceByName('orders')).id, created.id)
    assert.equal((await store.getNamespaceById(created.id)).name, 'orders')
    assert.equal(await store.deleteNamespace(created.id, 'orders-deleted', 0), true)
    assert.equal(await store.markNamespaceResourcesDeleted(created.id, 0), true)
    assert.equal((await store.getNamespaceDeletionLifecycle(created.id)).resourcesDeleted, true)
    assert.equal(await store.finalizeNamespaceDeletion(created.id, 1), true)
    assert.equal(await store.getNamespaceDeletionLifecycle(created.id), undefined)
    console.log('Nested event batches and namespace lifecycle passed')
  } finally {
    await conn.close()
  }
} finally {
  await server.close()
}
