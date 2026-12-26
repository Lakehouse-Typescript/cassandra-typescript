import { indexTarget } from './indexes.js'
import { randomUUID } from 'node:crypto'
import { keyId, primary, column, type Table, type Catalog, type Row } from './model.js'
import { type, typename, encode, type Type } from './values.js'

export function systemTables(catalog: Catalog, hostId: string) {
  const text = type('text'),
    id = type('uuid'),
    inet = type('inet'),
    int = type('int'),
    bool = type('boolean')
  const strings = type('map', text, text),
    set = type('set', text)
  const version = randomUUID()
  for (const ks of ['system', 'system_schema', 'system_virtual_schema']) {
    catalog.set(ks, {
      tables: new Map(),
      replication: new Map([['class', 'org.apache.cassandra.locator.LocalStrategy']]),
      durable: true,
    })
  }
  function table(ks: string, name: string, keys: string[], types: Record<string, Type>) {
    const t: Table = {
      ks,
      name,
      id: randomUUID(),
      columns: new Map(Object.entries(types)),
      statics: new Set(),
      partition: keys.slice(0, 1),
      clustering: keys.slice(1),
      desc: new Set(),
      ttl: 0,
      data: new Map(),
    }
    catalog.get(ks)!.tables.set(name, t)
    return (fields: Record<string, unknown>) => {
      const row: Row = {
        key: new Map(),
        cells: new Map(),
        marker: { time: 0n, value: Buffer.alloc(0) },
      }
      for (const [k, v] of Object.entries(fields)) {
        const value = encode(column(t, k), v)
        if (primary(t).includes(k)) row.key.set(k, value)
        else row.cells.set(k, { value, time: 0n })
      }
      const pk = keyId(t.partition, row.key)
      let p = t.data.get(pk)
      if (!p)
        t.data.set(
          pk,
          (p = {
            key: new Map([[keys[0], row.key.get(keys[0])!]]),
            rows: new Map(),
            statics: new Map(),
            deletes: [],
          }),
        )
      p.rows.set(keyId(t.clustering, row.key), row)
    }
  }
  const host = {
    data_center: text,
    rack: text,
    host_id: id,
    release_version: text,
    rpc_address: inet,
    schema_version: id,
    tokens: set,
  }
  table('system', 'local', ['key'], {
    ...host,
    key: text,
    cluster_name: text,
    partitioner: text,
    cql_version: text,
    native_protocol_version: text,
    broadcast_address: inet,
    listen_address: inet,
  })({
    key: 'local',
    data_center: 'datacenter1',
    rack: 'rack1',
    host_id: hostId,
    cluster_name: 'cassandra-typescript',
    partitioner: 'org.apache.cassandra.dht.Murmur3Partitioner',
    release_version: '5.0.9',
    cql_version: '3.4.7',
    native_protocol_version: '4',
    tokens: ['0'],
    schema_version: version,
    rpc_address: '127.0.0.1',
    broadcast_address: '127.0.0.1',
    listen_address: '127.0.0.1',
  })
  table('system', 'peers', ['peer'], { ...host, peer: inet, preferred_ip: inet })
  table('system', 'peers_v2', ['peer', 'peer_port'], {
    ...host,
    peer: inet,
    peer_port: int,
    native_address: inet,
    native_port: int,
  })
  const common = { keyspace_name: text, table_name: text }
  const space = table('system_schema', 'keyspaces', ['keyspace_name'], {
    keyspace_name: text,
    durable_writes: bool,
    replication: strings,
  })
  const schema = table('system_schema', 'tables', Object.keys(common), {
    ...common,
    id,
    flags: set,
    default_time_to_live: int,
    comment: text,
    compaction: strings,
    compression: strings,
    caching: strings,
    extensions: type('map', text, type('blob')),
  })
  const col = table('system_schema', 'columns', [...Object.keys(common), 'column_name'], {
    ...common,
    column_name: text,
    kind: text,
    position: int,
    clustering_order: text,
    type: text,
    column_name_bytes: type('blob'),
  })
  const userType = table('system_schema', 'types', ['keyspace_name', 'type_name'], {
    keyspace_name: text,
    type_name: text,
    field_names: type('list', text),
    field_types: type('list', text),
  })
  const index = table('system_schema', 'indexes', [...Object.keys(common), 'index_name'], {
    ...common,
    index_name: text,
    kind: text,
    options: strings,
  })
  for (const [name, key] of Object.entries({
    functions: 'function_name',
    aggregates: 'aggregate_name',
    views: 'view_name',
    triggers: 'trigger_name',
  })) {
    table(
      'system_schema',
      name,
      name === 'triggers' ? ['keyspace_name', 'table_name', key] : ['keyspace_name', key],
      { ...common, [key]: text },
    )
  }
  table('system_virtual_schema', 'keyspaces', ['keyspace_name'], { keyspace_name: text })
  table('system_virtual_schema', 'tables', Object.keys(common), common)
  table('system_virtual_schema', 'columns', [...Object.keys(common), 'column_name'], {
    ...common,
    column_name: text,
    kind: text,
    position: int,
    clustering_order: text,
    type: text,
  })
  for (const [keyspace_name, ks] of catalog) {
    space({ keyspace_name, durable_writes: ks.durable, replication: ks.replication })
    for (const [type_name, ty] of ks.types ?? [])
      userType({
        keyspace_name,
        type_name,
        field_names: ty.udt!.fields,
        field_types: ty.args.map(typename),
      })
    for (const [table_name, t] of ks.tables) {
      const names = { keyspace_name, table_name }
      for (const [index_name, def] of t.indexes ?? [])
        index({ ...names, index_name, kind: 'COMPOSITES', options: { target: indexTarget(def) } })
      schema({
        ...names,
        id: t.id,
        flags: ['compound'],
        default_time_to_live: t.ttl,
        comment: '',
        compaction: t.compaction ?? {},
        compression: {},
        caching: {},
        extensions: {},
      })
      for (const [name, ty] of t.columns) {
        const ck = t.clustering.indexOf(name),
          pk = t.partition.indexOf(name)
        col({
          ...names,
          column_name: name,
          column_name_bytes: Buffer.from(name),
          position: Math.max(pk, ck),
          kind:
            pk >= 0
              ? 'partition_key'
              : ck >= 0
                ? 'clustering'
                : t.statics.has(name)
                  ? 'static'
                  : 'regular',
          type: typename(ty),
          clustering_order: ck < 0 ? 'none' : t.desc.has(name) ? 'desc' : 'asc',
        })
      }
    }
  }
}
