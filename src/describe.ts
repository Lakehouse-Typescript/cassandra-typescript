import { indexTarget } from './indexes.js'
import { result, star, column, type Table, type Keyspace, type Catalog } from './model.js'
import { check, type, typename } from './values.js'

const quote = (s: string) => '"' + s.replaceAll('"', '""') + '"'
const literal = (s: string) => "'" + s.replaceAll("'", "''") + "'"
function keyspaceDDL(name: string, space: Keyspace) {
  const options = [...space.replication].map(([k, v]) => literal(k) + ': ' + literal(v)).join(', ')
  return (
    'CREATE KEYSPACE ' +
    quote(name) +
    ' WITH replication = {' +
    options +
    '} AND durable_writes = ' +
    space.durable +
    ';'
  )
}
function tableDDL(t: Table) {
  const cols = star(t).map(
    (k) => quote(k) + ' ' + typename(column(t, k)) + (t.statics.has(k) ? ' STATIC' : ''),
  )
  let pk = t.partition.map(quote).join(', ')
  if (t.partition.length > 1) pk = '(' + pk + ')'
  cols.push('PRIMARY KEY (' + [pk, ...t.clustering.map(quote)].join(', ') + ')')
  const options = []
  if (t.clustering.length)
    options.push(
      'CLUSTERING ORDER BY (' +
        t.clustering.map((k) => quote(k) + (t.desc.has(k) ? ' DESC' : ' ASC')).join(', ') +
        ')',
    )
  if (t.compaction)
    options.push(
      'compaction = {' +
        [...t.compaction].map(([k, v]) => literal(k) + ': ' + literal(v)).join(', ') +
        '}',
    )
  if (t.ttl) options.push('default_time_to_live = ' + t.ttl)
  return (
    'CREATE TABLE ' +
    quote(t.ks) +
    '.' +
    quote(t.name) +
    ' (\n    ' +
    cols.join(',\n    ') +
    '\n)' +
    (options.length ? ' WITH ' + options.join(' AND ') : '') +
    ';'
  )
}
export function describe(catalog: Catalog, kind: string, ks: string, name?: string) {
  const r = result('system', 'schema')
  function columns(...names: string[]) {
    r.columns = names.map((name) => ({ name, type: type('text') }))
  }
  const add = (...data: string[]) => r.rows.push(data.map((s) => Buffer.from(s)))
  if (kind === 'cluster') {
    columns('cluster', 'partitioner', 'snitch')
    add('cassandra-typescript', 'Murmur3Partitioner', 'SimpleSnitch')
    return r
  }
  const list = kind === 'tables' || kind === 'keyspaces' || kind === 'types'
  columns('keyspace_name', 'type', 'name', ...(list ? [] : ['create_statement']))
  if (ks) check(catalog.has(ks), 'Unknown keyspace ' + ks)
  for (const key of [...catalog.keys()].sort()) {
    if (kind === 'schema' && ['system', 'system_schema', 'system_virtual_schema'].includes(key))
      continue
    if (ks && ks !== key) continue
    const space = catalog.get(key)!
    if (kind === 'keyspaces') add(key, 'keyspace', key)
    if (kind === 'schema' || kind === 'keyspace') add(key, 'keyspace', key, keyspaceDDL(key, space))
    if (kind === 'keyspaces') continue
    if (kind !== 'table' && kind !== 'tables' && kind !== 'index') {
      if (kind === 'type' && name) check(space.types?.has(name), 'Unknown type ' + name)
      for (const [n, ty] of space.types ?? []) {
        if (name && n !== name) continue
        const fields = ty.udt!.fields.map((f, i) => quote(f) + ' ' + typename(ty.args[i]))
        add(
          key,
          'type',
          n,
          ...(list
            ? []
            : ['CREATE TYPE ' + quote(key) + '.' + quote(n) + ' (' + fields.join(', ') + ');']),
        )
      }
    }
    if (kind === 'types' || kind === 'type') continue
    if (kind === 'index')
      check(
        name && [...space.tables.values()].some((t) => t.indexes?.has(name)),
        'Unknown index ' + name,
      )
    else if (name) check(space.tables.has(name), 'Unknown table ' + name)
    for (const table of [...space.tables.keys()].sort()) {
      if (kind !== 'index' && name && name !== table) continue
      const t = space.tables.get(table)!
      if (kind !== 'index') add(key, 'table', table, ...(list ? [] : [tableDDL(t)]))
      if (!list)
        for (const [n, def] of [...(t.indexes ?? [])].sort(([a], [b]) => a.localeCompare(b))) {
          if (kind === 'index' && n !== name) continue
          add(
            key,
            'index',
            n,
            'CREATE INDEX ' +
              quote(n) +
              ' ON ' +
              quote(key) +
              '.' +
              quote(table) +
              ' (' +
              indexTarget(def) +
              ');',
          )
        }
    }
  }
  return r
}
