import {
  type Type,
  check,
  compare,
  clusteringBytes,
  framed,
  decode,
  encode,
  type Value,
} from './values.js'
export interface Column {
  name: string
  type: Type
}
export interface IndexDefinition {
  column: string
  mode: 'simple' | 'keys' | 'values' | 'entries' | 'full'
}
export interface Schema {
  indexes?: Map<string, IndexDefinition>
  ks: string
  name: string
  columns: Map<string, Type>
  partition: string[]
  clustering: string[]
  desc: Set<string>
  statics: Set<string>
  ttl: number
  id: string
  compaction?: Map<string, string>
}
export interface Cell {
  value: Buffer | null
  time: bigint
  expires?: number
}
export type Cells = Map<string, Cell>
export type Key = Map<string, Buffer>
export interface Row {
  key: Key
  cells: Cells
  marker?: Cell
  deleted?: bigint
}
export interface Condition {
  name: string
  op: string
  key?: Buffer
  values: (Buffer | null)[]
}
export interface Partition {
  key: Key
  rows: Map<string, Row>
  statics: Cells
  deletes: { time: bigint; where: Condition[] }[]
}
export interface Table extends Schema {
  data: Map<string, Partition>
  streams?: Map<string, string>
}
export interface Keyspace {
  types?: Map<string, Type>
  replication: Map<string, string>
  durable: boolean
  tables: Map<string, Table>
}
export type Catalog = Map<string, Keyspace>
export function column(s: Schema, k: string) {
  const t = s.columns.get(k)
  check(t, 'Unknown column ' + k)
  return t
}
export function primary(s: Schema) {
  return [...s.partition, ...s.clustering]
}
export function star(s: Schema) {
  const keys = primary(s)
  return [
    ...keys,
    ...[...s.statics].sort(),
    ...[...s.columns.keys()].filter((n) => !keys.includes(n) && !s.statics.has(n)).sort(),
  ]
}
export function keyId(keys: string[], values: Key, table?: Schema) {
  if (!keys.length) return ''
  function component(name: string) {
    const value = values.get(name)
    return value && table?.clustering.includes(name)
      ? clusteringBytes(column(table, name), value)
      : value
  }
  if (keys.length === 1) {
    const v = component(keys[0])
    if (v) {
      const bytes = Buffer.allocUnsafe(4 + v.length)
      bytes.writeInt32BE(v.length)
      v.copy(bytes, 4)
      return bytes.toString('base64')
    }
  }
  return Buffer.concat(keys.map((k) => framed(component(k) ?? null))).toString('base64')
}
export function matches(t: Schema, values: Map<string, Buffer>, conditions: Condition[]) {
  return conditions.every(({ name, op, key, values: args }) => {
    const value = values.get(name) ?? null
    const ty = column(t, name)
    // Scans must match the same partition bytes as direct key lookups.
    const exact = (op === '=' || op === 'in') && t.partition.includes(name)
    return args.some((arg) => {
      if (value === null || arg === null)
        return op === '!=' ? value !== arg : ['=', 'in'].includes(op) && value === arg
      if (exact) {
        return value.equals(arg)
      }
      if (op === 'entry') {
        for (const [k, v] of decode(ty, value) as Map<Value, Value>) {
          if (encode(ty.args[0], k).equals(key!) && encode(ty.args[1], v).equals(arg)) return true
        }
        return false
      }
      if (op === 'contains' || op === 'contains key') {
        const collection = decode(ty, value) as Map<Value, Value> | Value[] | Set<Value>
        const items = op === 'contains key' ? collection.keys() : collection.values()
        const itemType = ty.args[op === 'contains key' ? 0 : ty.args.length - 1]
        for (const item of items) if (encode(itemType, item).equals(arg)) return true
        return false
      }
      const c = compare(ty, value, arg)
      switch (op) {
        case '=':
        case 'in':
          return c === 0
        case '!=':
          return c !== 0
        case '>':
          return c > 0
        case '>=':
          return c >= 0
        case '<':
          return c < 0
        case '<=':
          return c <= 0
        default:
          return false
      }
    })
  })
}
export interface Result {
  pageState?: Buffer
  columns: Column[]
  rows: (Buffer | null)[][]
  ks: string
  table: string
  change?: string
  typeName?: string
  use?: string
}
export function result(ks = '', table = ''): Result {
  return { ks, table, columns: [], rows: [] }
}
export type Edit =
  | { kind: 'space'; ks: string; space?: Keyspace }
  | { kind: 'indexes'; ks: string; table: string; indexes: Map<string, IndexDefinition> }
  | { kind: 'schema'; ks: string; table: string; schema?: Table }
  | { kind: 'stream'; ks: string; table: string; key: string; value: string }
  | {
      kind: 'partition'
      ks: string
      table: string
      id: string
      key: Key
      row?: Row
      statics?: Cells
      deletion?: Partition['deletes'][number]
    }
export function apply(catalog: Catalog, edit: Edit, legacy = false) {
  if (edit.kind === 'space') {
    if (edit.space) catalog.set(edit.ks, edit.space)
    else catalog.delete(edit.ks)
  } else {
    const tables = catalog.get(edit.ks)!.tables
    if (edit.kind === 'indexes') {
      tables.set(edit.table, { ...tables.get(edit.table)!, indexes: edit.indexes })
    } else if (edit.kind === 'schema') {
      if (edit.schema) tables.set(edit.table, edit.schema)
      else tables.delete(edit.table)
    } else if (edit.kind === 'stream') {
      const table = tables.get(edit.table)!
      table.streams ??= new Map()
      table.streams.set(edit.key, edit.value)
    } else {
      const t = tables.get(edit.table)!
      let p = t.data.get(edit.id)
      if (!p)
        t.data.set(
          edit.id,
          (p = { key: edit.key, rows: new Map(), statics: new Map(), deletes: [] }),
        )
      if (edit.row) p.rows.set(keyId(t.clustering, edit.row.key, legacy ? undefined : t), edit.row)
      if (edit.statics) p.statics = edit.statics
      if (edit.deletion) p.deletes.push(edit.deletion)
    }
  }
}
