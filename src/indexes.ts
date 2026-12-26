import {
  column,
  type IndexDefinition,
  type Condition,
  type Table,
  type Row,
  type Partition,
  type Cells,
} from './model.js'
import { check, decode, encode, type Type, type Value } from './values.js'

export function indexTarget(def: IndexDefinition) {
  const k = def.column
  const name = /^[a-z][a-z0-9_]*$/.test(k) ? k : '"' + k.replaceAll('"', '""') + '"'
  return def.mode === 'simple' ? name : def.mode + '(' + name + ')'
}
export function indexDefinition(t: Table, k: string, mode: string): IndexDefinition {
  const ty = column(t, k)
  check(t.partition.length !== 1 || t.partition[0] !== k, 'Cannot index the only partition key')
  check(ty.name !== 'counter' && !ty.udt, 'Unsupported index type ' + ty.name)
  if (['map', 'set', 'list'].includes(ty.name)) {
    if (ty.frozen) check(mode === 'full', 'Use FULL for a frozen collection')
    else if (mode === 'simple' || mode === 'values') return { column: k, mode: 'values' }
    else check(ty.name === 'map' && (mode === 'keys' || mode === 'entries'), 'Expected a map index')
  } else check(mode === 'simple', 'Expected a collection for ' + mode)
  return { column: k, mode: mode as IndexDefinition['mode'] }
}
function supports(def: IndexDefinition, c: Condition) {
  if (c.name !== def.column) return false
  switch (def.mode) {
    case 'values':
      return c.op === 'contains'
    case 'keys':
      return c.op === 'contains key'
    case 'entries':
      return c.op === 'entry'
    default:
      return c.op === '='
  }
}
export function hasIndex(t: Table, c: Condition) {
  if (t.indexes) for (const def of t.indexes.values()) if (supports(def, c)) return true
  return false
}

// Postings point at physical keys. Reads always apply the current TTL, tombstones and
// predicates, so time passing and range deletions need no synchronous index sweep.
export type Candidates = Map<Partition, Set<string> | null>
interface Index {
  def: IndexDefinition
  ty: Type
  byPartition: boolean
  postings: Map<string, Candidates>
}
const cache = new WeakMap<Table, Index[]>()

// Legacy secondary indexes use the exact CQL bytes, including decimal scale.
function searchTerm(c: Condition) {
  const value = c.values[0]!.toString('base64')
  return c.op === 'entry' ? c.key!.toString('base64') + ':' + value : value
}
function terms(index: Index, b: Buffer) {
  const { ty, def } = index
  if (def.mode === 'simple' || def.mode === 'full') return [b.toString('base64')]
  const items = decode(ty, b) as Map<Value, Value> | Set<Value> | Value[]
  if (def.mode === 'entries') {
    return [...(items as Map<Value, Value>)].map(
      ([k, v]) =>
        encode(ty.args[0], k).toString('base64') + ':' + encode(ty.args[1], v).toString('base64'),
    )
  }
  const keys = def.mode === 'keys'
  const arg = keys ? ty.args[0] : ty.args.at(-1)!
  return [...(keys ? items.keys() : items.values())].map((x) => encode(arg, x).toString('base64'))
}
function change(
  index: Index,
  p: Partition,
  id: string,
  b: Buffer | undefined | null,
  add: boolean,
) {
  if (!b) return
  for (const key of terms(index, b)) {
    let hits = index.postings.get(key)
    if (add) {
      if (!hits) index.postings.set(key, (hits = new Map()))
      if (index.byPartition) hits.set(p, null)
      else {
        let rows = hits.get(p)
        if (!rows) hits.set(p, (rows = new Set()))
        rows.add(id)
      }
    } else if (hits) {
      const rows = hits.get(p)
      rows?.delete(id)
      if (!rows?.size) hits.delete(p)
      if (!hits.size) index.postings.delete(key)
    }
  }
}
function value(row: Row | undefined, k: string) {
  if (!row) return
  const cell = row.cells.get(k)
  if (row.key.has(k)) return row.key.get(k)
  if (cell && (row.deleted === undefined || cell.time > row.deleted)) return cell.value
}
export function buildIndexes(t: Table) {
  const indexes: Index[] = []
  for (const def of t.indexes?.values() ?? []) {
    const k = def.column
    const index: Index = {
      def,
      ty: column(t, k),
      byPartition: t.statics.has(k) || t.partition.includes(k),
      postings: new Map(),
    }
    for (const p of t.data.values()) {
      if (index.byPartition) change(index, p, '', p.key.get(k) ?? p.statics.get(k)?.value, true)
      else for (const [id, row] of p.rows) change(index, p, id, value(row, k), true)
    }
    indexes.push(index)
  }
  cache.set(t, indexes)
  return indexes
}
export function discardIndexes(t: Table) {
  cache.delete(t)
}
export function indexWrite(
  t: Table,
  p: Partition,
  created: boolean,
  oldStatics: Cells | undefined,
  id: string | undefined,
  oldRow: Row | undefined,
  row: Row | undefined,
) {
  const indexes = cache.get(t)
  if (!indexes) return
  for (const index of indexes) {
    const k = index.def.column
    if (!index.byPartition && !row) continue
    const before = index.byPartition
      ? created
        ? undefined
        : (p.key.get(k) ?? oldStatics?.get(k)?.value)
      : value(oldRow, k)
    const after = index.byPartition ? (p.key.get(k) ?? p.statics.get(k)?.value) : value(row, k)
    if (before === after || (before && after && before.equals(after))) continue
    change(index, p, id ?? '', before, false)
    change(index, p, id ?? '', after, true)
  }
}
export function indexedRows(t: Table, where: Condition[]): Candidates | undefined {
  if (!t.indexes?.size || !where.some((c) => hasIndex(t, c))) return
  const indexes = cache.get(t) ?? buildIndexes(t)
  let smallest: Candidates | undefined
  for (const index of indexes) {
    const c = where.find((c) => supports(index.def, c))
    if (!c) continue
    const hits = index.postings.get(searchTerm(c))
    if (!hits) return new Map()
    if (!smallest || hits.size < smallest.size) smallest = hits
  }
  return smallest
}
