import {
  column,
  keyId,
  type Table,
  type Key,
  type Row,
  type Partition,
  type Condition,
} from './model.js'
import type { Query } from './parser.js'
import { type Candidates } from './indexes.js'
import { routingKey, token } from './token.js'
import { compare } from './values.js'

interface RingEntry {
  p: Partition
  bytes: Buffer
  token: bigint
}
interface Entry {
  key: Key
  id: string
}
const rings = new WeakMap<Table, RingEntry[]>()
const ordered = new WeakMap<Partition, Entry[]>()
const locations = new WeakMap<Partition, RingEntry>()
function location(t: Table, p: Partition) {
  let entry = locations.get(p)
  if (!entry) {
    const bytes = routingKey(t, p.key)
    locations.set(p, (entry = { p, bytes, token: token(bytes) }))
  }
  return entry
}
function byToken(a: RingEntry, b: Pick<RingEntry, 'token' | 'bytes'>) {
  return a.token < b.token ? -1 : a.token > b.token ? 1 : a.bytes.compare(b.bytes)
}
export function byClustering(t: Table, a: Key, b: Key) {
  for (const k of t.clustering) {
    const x = a.get(k),
      y = b.get(k)
    if (!x || !y) continue
    const c = compare(column(t, k), x, y)
    if (c) return t.desc.has(k) ? -c : c
  }
  return 0
}
function lower<T>(entries: T[], before: (item: T) => boolean, start = 0, end = entries.length) {
  while (start < end) {
    const mid = start + Math.floor((end - start) / 2)
    if (before(entries[mid])) start = mid + 1
    else end = mid
  }
  return start
}
// The cache contains only keys. Updates, TTL expiry and tombstones never replace
// the sorted keys. The row map remains the authority for the current cells.
export function addKeys(t: Table, p: Partition, newPartition: boolean, id?: string, row?: Row) {
  if (newPartition) {
    const ring = rings.get(t)
    if (ring) {
      const entry = location(t, p)
      ring.splice(
        lower(ring, (x) => byToken(x, entry) < 0),
        0,
        entry,
      )
    }
  }
  if (row && id !== undefined) {
    const entries = ordered.get(p)
    if (entries)
      entries.splice(
        lower(entries, (x) => byClustering(t, x.key, row.key) < 0),
        0,
        { key: row.key, id },
      )
  }
}
export function discardOrder(t: Table, p?: Partition) {
  rings.delete(t)
  if (p) ordered.delete(p)
}

// Expand small IN products into direct lookups. For a larger product scanning
// the existing keys bounds both memory and work by the size of the table.
function direct(keys: string[], where: Condition[], size: number, table?: Table) {
  if (!keys.length) return ['']
  const parts: Buffer[][] = []
  let total = 1
  for (const k of keys) {
    const c = where.find((c) => c.name === k && (c.op === '=' || c.op === 'in'))
    if (!c) return
    const values = c.values as Buffer[]
    total *= values.length
    if (total > Math.min(4096, Math.max(1, size))) return
    if (!total) return []
    parts.push(values)
  }
  if (total === 1) return [keyId(keys, new Map(keys.map((k, i) => [k, parts[i][0]])), table)]
  const ids = new Set<string>()
  const key: Key = new Map()
  for (let i = 0; i < total; i++) {
    let n = i
    for (let j = 0; j < keys.length; j++) {
      const a = parts[j]
      key.set(keys[j], a[n % a.length])
      n = Math.floor(n / a.length)
    }
    ids.add(keyId(keys, key, table))
  }
  return [...ids]
}
export function* partitions(q: Query, hits?: Candidates, after?: Key) {
  const t = q.table
  if (hits?.size === 0) return
  const ids = direct(t.partition, q.where, t.data.size)
  let entries: RingEntry[]
  let filterRing = false
  if (ids && (!hits || ids.length <= hits.size)) {
    const found: Partition[] = []
    for (const id of ids) {
      const p = t.data.get(id)
      if (p && (!hits || hits.has(p))) found.push(p)
    }
    if (found.length <= 1 && !q.tokenBounds.length && !after) {
      yield* found
      return
    }
    entries = found.map((p) => location(t, p)).sort(byToken)
  } else if (hits && (hits.size < 64 || hits.size * 4 < t.data.size)) {
    entries = Array.from(hits.keys(), (p) => location(t, p)).sort(byToken)
  } else {
    filterRing = !!hits
    let ring = rings.get(t)
    if (!ring) {
      ring = Array.from(t.data.values(), (p) => location(t, p)).sort(byToken)
      rings.set(t, ring)
    }
    entries = ring
  }
  let start = 0,
    end = entries.length
  if (after) {
    const bytes = routingKey(t, after)
    const last = { token: token(bytes), bytes }
    start = lower(entries, (x) => byToken(x, last) < 0)
  }
  for (const { op, value } of q.tokenBounds) {
    if (op === '>' || op === '>=' || op === '=')
      start = lower(
        entries,
        (x) => x.token < value || (op === '>' && x.token === value),
        start,
        end,
      )
    if (op === '<' || op === '<=' || op === '=')
      end = lower(entries, (x) => x.token < value || (op !== '<' && x.token === value), start, end)
  }
  for (let i = start; i < end; i++) if (!filterRing || hits!.has(entries[i].p)) yield entries[i].p
}
export function* rows(
  q: Query,
  p: Partition,
  reverse: boolean,
  hits?: Set<string> | null,
  after?: Key,
) {
  const t = q.table
  const ids = direct(t.clustering, q.where, p.rows.size, t)
  if (ids || (hits && (hits.size < 64 || hits.size * 4 < p.rows.size))) {
    const found: Row[] = []
    for (const id of ids ?? hits!) {
      if (hits && !hits.has(id)) continue
      const row = p.rows.get(id)
      if (row && (!after || byClustering(t, row.key, after) * (reverse ? -1 : 1) > 0))
        found.push(row)
    }
    if (found.length > 1) found.sort((a, b) => byClustering(t, a.key, b.key) * (reverse ? -1 : 1))
    yield* found
    return
  }
  let sorted = ordered.get(p)
  if (!sorted) {
    sorted = Array.from(p.rows, ([id, row]) => ({ key: row.key, id }))
    sorted.sort((a, b) => byClustering(t, a.key, b.key))
    ordered.set(p, sorted)
  }
  let start = 0,
    end = sorted.length
  for (const k of t.clustering) {
    const ty = column(t, k),
      dir = t.desc.has(k) ? -1 : 1
    let fixed = false
    for (const c of q.where) {
      if (c.name !== k || !['=', '>', '>=', '<', '<='].includes(c.op)) continue
      const b = c.values[0]!
      const cmp = (e: Entry) => dir * compare(ty, e.key.get(k)!, b)
      const gt = c.op.startsWith('>'),
        lt = c.op.startsWith('<')
      const inclusive = c.op === '=' || c.op.length === 2
      if (c.op === '=' || (dir === 1 ? gt : lt))
        start = lower(sorted, (x) => (inclusive ? cmp(x) < 0 : cmp(x) <= 0), start, end)
      if (c.op === '=' || (dir === 1 ? lt : gt))
        end = lower(sorted, (x) => (inclusive ? cmp(x) <= 0 : cmp(x) < 0), start, end)
      fixed = c.op === '='
    }
    if (!fixed) break
  }
  if (after) {
    if (reverse) end = lower(sorted, (x) => byClustering(t, x.key, after) < 0, start, end)
    else start = lower(sorted, (x) => byClustering(t, x.key, after) <= 0, start, end)
  }
  for (let i = reverse ? end - 1 : start; i >= start && i < end; i += reverse ? -1 : 1) {
    const { id } = sorted[i]
    if (!hits || hits.has(id)) yield p.rows.get(id)!
  }
}
