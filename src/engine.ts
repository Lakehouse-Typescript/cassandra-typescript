import { hasIndex, indexedRows } from './indexes.js'
import { partitions, rows, byClustering } from './access.js'
import type { Window } from './paging.js'
import {
  column,
  primary,
  star,
  matches,
  keyId,
  result,
  type Cell,
  type Cells,
  type Partition,
  type Table,
  type Key,
  type Result,
  type Row,
  type Edit,
} from './model.js'
import { type Query, type Selector } from './parser.js'
import { routingKey, token } from './token.js'
import {
  check,
  type,
  encode,
  decode,
  compare,
  clusteringBytes,
  int32,
  UNSET,
  type Type,
  type Value,
} from './values.js'

function isAggregate(s: Selector) {
  return !!s.fn && ['sum', 'avg', 'count', 'min', 'max'].includes(s.fn)
}
function eq(q: Query, k: string) {
  return q.where.find((c) => c.name === k && c.op === '=')
}
function restricted(q: Query, k: string) {
  return q.where.some((c) => c.name === k && (c.op === '=' || c.op === 'in'))
}
function staticOnly(q: Query) {
  return (
    q.sets.size > 0 &&
    [...q.sets.keys()].every((k) => q.table.statics.has(k)) &&
    !q.where.some((c) => q.table.clustering.includes(c.name))
  )
}
export function validate(q: Query) {
  const t = q.table,
    keys = primary(t)
  const fixed = t.partition.every((k) => restricted(q, k)),
    read = q.kind === 'select'
  const range = q.kind === 'delete' && !q.sets.size && !q.conditional
  const indexRead =
    read && q.where.some((c) => hasIndex(t, c) && (!fixed || !keys.includes(c.name)))
  if (indexRead) {
    check(!q.order.length, 'ORDER BY with secondary indexes is unsupported')
    check(
      !q.where.some((c) => t.partition.includes(c.name) && c.op === 'in'),
      'Partition IN with secondary index',
    )
    if (!q.filter) {
      const extra = q.where.filter((c) => !fixed || !keys.includes(c.name))
      check(
        extra.length === 1 && hasIndex(t, extra[0]),
        'Additional restrictions require ALLOW FILTERING',
      )
    }
  }
  if (!read || (!q.filter && q.where.length && (!indexRead || fixed))) {
    check(fixed, 'Partition key required')
    check(
      q.where.every((c) => keys.includes(c.name) || (read && hasIndex(t, c))),
      'Non-key condition requires ALLOW FILTERING on SELECT',
    )
    let gap = false
    for (const key of keys) {
      const constraints = q.where.filter((c) => c.name === key)
      const equal = constraints.some((c) => ['=', 'in'].includes(c.op))
      check(!(constraints.length && gap), 'Clustering restrictions must follow key order')
      if (equal) check(constraints.length === 1, 'Duplicate key restriction')
      else {
        check(!t.partition.includes(key), 'Partition key must use equality or IN')
        check(
          constraints.filter((c) => c.op.startsWith('>')).length <= 1 &&
            constraints.filter((c) => c.op.startsWith('<')).length <= 1,
          'Duplicate range bound',
        )
        gap = true
      }
      if (!read) {
        check(
          !q.conditional || !constraints.some((c) => c.op === 'in'),
          'IN cannot be combined with conditional writes',
        )
        if (!range && !staticOnly(q)) check(equal, 'Missing primary key ' + key)
      }
    }
  }
  if (read) {
    check(
      !q.tokenBounds.length || !q.where.some((c) => t.partition.includes(c.name)),
      'Use either TOKEN or partition key restrictions',
    )
    if (q.groupBy.length) {
      let i = 0
      for (const k of q.groupBy) {
        while (i < keys.length && keys[i] !== k && eq(q, keys[i])) i++
        check(keys[i++] === k, 'GROUP BY must follow the primary key')
      }
      check(
        t.partition.every((k) => eq(q, k) || q.groupBy.includes(k)),
        'GROUP BY requires partition keys',
      )
    }
    if (q.order.length) {
      check(fixed, 'ORDER BY requires a partition key')
      const reverse = t.desc.has(q.order[0][0]) !== q.order[0][1]
      const start = t.clustering.indexOf(q.order[0][0])
      check(
        start >= 0 && t.clustering.slice(0, start).every((k) => eq(q, k)),
        'Invalid ORDER BY column',
      )
      q.order.forEach(([k, desc], i) =>
        check(
          k === t.clustering[start + i] && (t.desc.has(k) !== desc) === reverse,
          'Invalid clustering order',
        ),
      )
    }
    if (q.distinct)
      check(
        q.selectors.every((s) => t.partition.includes(s.source) || t.statics.has(s.source)),
        'DISTINCT requires partition or static columns',
      )
    for (const s of q.selectors)
      if (s.fn === 'sum' || s.fn === 'avg')
        check(
          ['tinyint', 'smallint', 'int', 'bigint', 'float', 'double', 'varint', 'counter'].includes(
            s.type.name,
          ),
          'Expected numeric column',
        )
    return
  }
  if (q.conditional) {
    check(q.time === undefined, 'Conditional writes cannot set timestamps')
    if (Array.isArray(q.conditional))
      check(
        q.conditional.every((c) => !keys.includes(c.name)),
        'Primary key in IF clause',
      )
  }
  const counters = [...t.columns.values()].some((ty) => ty.name === 'counter')
  if (counters)
    check(
      q.kind !== 'insert' && !q.conditional && q.ttl === undefined && q.time === undefined,
      'Invalid counter mutation',
    )
  for (const [k, { op }] of q.sets) {
    const ty = column(t, k)
    check(!keys.includes(k), 'Cannot modify primary key ' + k)
    if (op !== '=')
      check(
        ty.name === 'counter' || (['map', 'set', 'list'].includes(ty.name) && !ty.frozen),
        'Invalid operation on ' + k,
      )
    else
      check(ty.name !== 'counter' || q.kind === 'delete', 'Counters require increment or decrement')
  }
}
interface View {
  values: Key
  cells: Cells
  live: boolean
}
function view(t: Table, p: Partition, row: Row | undefined, now: number): View {
  let deleted = row?.deleted,
    partitionDelete: bigint | undefined
  const values = new Map(row?.key ?? p.key),
    cells: Cells = new Map()
  for (const tomb of p.deletes) {
    if (!tomb.where.length && (partitionDelete === undefined || partitionDelete < tomb.time))
      partitionDelete = tomb.time
    if ((deleted === undefined || deleted < tomb.time) && matches(t, values, tomb.where))
      deleted = tomb.time
  }
  function visible(cell?: Cell, cutoff?: bigint) {
    return (
      !!cell &&
      cell.value !== null &&
      (cutoff === undefined || cell.time > cutoff) &&
      (cell.expires === undefined || cell.expires > now)
    )
  }
  let live = visible(row?.marker, deleted)
  for (const [k, c] of row?.cells ?? []) {
    if (visible(c, deleted)) {
      live = true
      values.set(k, c.value!)
      cells.set(k, c)
    }
  }
  for (const [k, c] of p.statics) {
    if (visible(c, partitionDelete)) {
      values.set(k, c.value!)
      cells.set(k, c)
      if (!row) live = true
    }
  }
  return { live, values, cells }
}
function wins(old: Cell | undefined, next: Cell) {
  if (!old || next.time !== old.time) return !old || next.time > old.time
  if (next.value === null || old.value === null) return next.value === null
  if (next.expires !== old.expires) return (next.expires ?? 0) > (old.expires ?? 0)
  return next.value.compare(old.value) >= 0
}
export function expandKeys(q: Query) {
  let queries = [q]
  for (const [i, c] of q.where.entries()) {
    if (c.op !== 'in') continue
    const distinct = new Map<string, Buffer>()
    const clustering = q.table.clustering.includes(c.name) && column(q.table, c.name)
    for (const value of c.values as Buffer[]) {
      const id = (clustering ? clusteringBytes(clustering, value) : value).toString('hex')
      if (!distinct.has(id)) distinct.set(id, value)
    }
    const values = [...distinct.values()]
    check(queries.length * values.length <= 65535, 'Too many key combinations in mutation')
    queries = queries.flatMap((previous) =>
      values.map((value) => {
        const where = previous.where.slice()
        where[i] = { name: c.name, op: '=', values: [value] }
        return { ...previous, where }
      }),
    )
  }
  return queries
}
function setElement(t: Type, prior: Buffer | undefined, index: Buffer, value: Buffer | null) {
  if (t.name === 'list') {
    const list = prior ? (decode(t, prior) as Value[]) : []
    const i = index.readInt32BE()
    check(i >= 0 && i < list.length, 'List index out of bounds')
    if (value === null) list.splice(i, 1)
    else list[i] = decode(t.args[0], value)
    return list.length ? encode(t, list) : null
  }
  const map = prior ? (decode(t, prior) as Map<Value, Value>) : new Map<Value, Value>()
  for (const k of map.keys()) if (encode(t.args[0], k).equals(index)) map.delete(k)
  if (value !== null) map.set(decode(t.args[0], index), decode(t.args[1], value))
  return map.size ? encode(t, map) : null
}
function updateValue(t: Type, prev: Buffer | undefined, op: string, b: Buffer) {
  if (t.name === 'counter') {
    const base = prev?.readBigInt64BE() ?? 0n
    return encode(t, BigInt.asIntN(64, base + (op === '+' ? 1n : -1n) * b.readBigInt64BE()))
  }
  const map = t.name === 'map'
  const current = prev ? decode(t, prev) : map ? new Map() : []
  const delta = decode(map && op === '-' ? type('set', t.args[0]) : t, b)
  if (op === '+') return encode(t, [...(current as Value[]), ...(delta as Value[])])
  const ids = new Set([...(delta as Value[])].map((v) => encode(t.args[0], v).toString('hex')))
  const remaining = [...(current as Value[])].filter(
    (x) => !ids.has(encode(t.args[0], map ? (x as Value[])[0] : x).toString('hex')),
  )
  return remaining.length ? encode(t, remaining) : null
}
export function mutate(
  q: Query,
  now: number,
  timestamp: bigint,
): { edit?: Extract<Edit, { kind: 'partition' }>; response: Result } {
  const t = q.table
  const keys = primary(t)
  const key: Key = new Map()
  for (const k of keys) {
    const v = eq(q, k)?.values[0]
    if (v) key.set(k, v)
  }
  const part = new Map(t.partition.map((k) => [k, key.get(k)!]))
  const bytes = routingKey(t, part)
  check(bytes.length > 0 && bytes.length <= 65535, 'Invalid partition key length')
  const id = keyId(t.partition, part)
  const p: Partition = t.data.get(id) ?? {
    key: part,
    rows: new Map(),
    statics: new Map(),
    deletes: [],
  }
  const full = key.size === keys.length
  const prior = full ? p.rows.get(keyId(t.clustering, key, t)) : undefined
  const row: Row = { ...prior, key: prior?.key ?? key, cells: new Map(prior?.cells) }
  const current = view(t, p, full ? row : undefined, now)
  const response = result(t.ks, t.name)
  if (q.conditional) {
    const cond = q.conditional
    const ok =
      cond === 'absent'
        ? !current.live
        : cond === 'exists'
          ? current.live
          : matches(t, current.values, cond)
    response.columns = [{ name: '[applied]', type: type('boolean') }]
    response.rows = [[Buffer.from([+ok])]]
    if (!ok) {
      const cols =
        cond === 'absent' ? star(t) : cond === 'exists' ? [] : [...new Set(cond.map((c) => c.name))]
      for (const k of cols) {
        response.columns.push({ name: k, type: column(t, k) })
        const omitStatic =
          cond === 'absent' && t.statics.has(k) && ![...q.sets.keys()].some((c) => t.statics.has(c))
        response.rows[0].push(omitStatic ? null : (current.values.get(k) ?? null))
      }
      return { response }
    }
  }
  const time = q.time ?? timestamp,
    ttl = q.ttl ?? t.ttl
  const edit: Extract<Edit, { kind: 'partition' }> = {
    kind: 'partition',
    ks: t.ks,
    table: t.name,
    key: part,
    id,
  }
  const cell = (value: Buffer | null): Cell => ({
    value,
    time,
    expires: ttl && value !== null ? now + ttl : undefined,
  })
  if (q.kind === 'delete' && !q.sets.size) {
    if (!full) {
      edit.deletion = { time, where: q.where.filter((c) => !t.partition.includes(c.name)) }
      return { edit, response }
    }
    if (row.deleted === undefined || row.deleted < time) row.deleted = time
  }
  if (q.kind === 'insert' && full) {
    const marker = cell(Buffer.alloc(0))
    if (wins(row.marker, marker)) row.marker = marker
  }
  for (const [k, assignment] of q.sets) {
    let { value } = assignment
    if (value === UNSET) continue
    const ty = column(t, k)
    if (assignment.index) value = setElement(ty, current.values.get(k), assignment.index, value)
    else if (assignment.op !== '=') {
      check(value !== null, 'Expected value for ' + k)
      value = updateValue(ty, current.values.get(k), assignment.op, value)
    }
    if (
      value &&
      !ty.frozen &&
      ['map', 'set', 'list'].includes(ty.name) &&
      value.readInt32BE() === 0
    )
      value = null
    const cells = t.statics.has(k) ? (edit.statics ??= new Map(p.statics)) : row.cells
    const next = cell(value)
    if (wins(cells.get(k), next) || ty.name === 'counter') cells.set(k, next)
  }
  if (full) edit.row = row
  return { edit, response }
}
function aggregate(s: Selector, views: View[]) {
  if (s.fn === 'count' && s.source === '*') return encode(s.type, views.length)
  // Read the selected cells directly instead of materializing two arrays per aggregate.
  if (s.fn === 'min' || s.fn === 'max') {
    const direction = s.fn === 'min' ? 1 : -1
    let best: Buffer | null = null
    for (const view of views) {
      const cell = view.values.get(s.source)
      if (cell && (!best || compare(s.type, best, cell) * direction >= 0)) best = cell
    }
    return best
  }
  let count = 0
  if (s.fn === 'count') {
    for (const view of views) if (view.values.get(s.source)) count++
    return encode(s.type, count)
  }
  if (s.type.name === 'float' || s.type.name === 'double') {
    let sum = 0
    let scale = 1
    for (const view of views) {
      const cell = view.values.get(s.source)
      if (!cell) continue
      count++
      const value = Number(decode(s.type, cell))
      const next = sum + value / scale
      if (
        s.fn === 'avg' &&
        !Number.isFinite(next) &&
        Number.isFinite(sum) &&
        Number.isFinite(value)
      ) {
        // A power of two makes room for a full array of finite doubles.
        scale = 2 ** 32
        sum = sum / scale + value / scale
      } else sum = next
    }
    return encode(s.type, s.fn === 'avg' && count ? (sum / count) * scale : sum)
  }
  let sum = 0n
  for (const view of views) {
    const cell = view.values.get(s.source)
    if (!cell) continue
    count++
    sum += BigInt(decode(s.type, cell) as number)
  }
  return encode(s.type, s.fn === 'avg' && count ? sum / BigInt(count) : sum)
}
export function select(q: Query, now: number, page?: Window): Result {
  const t = q.table,
    r = result(t.ks, t.name)
  r.columns = q.selectors
  const aggregateRead = q.selectors.some(isAggregate)
  const counts =
    !q.groupBy.length && q.selectors.every((s) => s.fn === 'count')
      ? q.selectors.map(() => 0)
      : undefined
  const merge = q.order.length > 0 && !t.partition.every((k) => eq(q, k))
  const materialize = aggregateRead || merge || q.groupBy.length > 0
  const reverse = q.order.length > 0 && t.desc.has(q.order[0][0]) !== q.order[0][1]
  const offset = page?.position.offset ?? 0
  const after = page?.position.key
  const hits = indexedRows(t, q.where)
  const views: View[] = []
  const grouped: View[][] = []
  let lastCount = 0
  const remaining = materialize ? Infinity : q.limit - offset
  const take = materialize ? Infinity : Math.min(page?.size ?? Infinity, remaining)
  const lastPartition = after && keyId(t.partition, after)
  scan: for (const p of partitions(q, hits, after)) {
    const same = after && keyId(t.partition, p.key) === lastPartition
    const from = same ? after : undefined
    let count = same ? page!.position.count : 0
    const max = q.distinct ? 1 : q.perPartition
    if (count >= max || (from && from.size < primary(t).length)) continue
    const groups = q.groupBy.length ? new Map<string, View[]>() : undefined
    function collect(v: View) {
      if (!matches(t, v.values, q.where)) return
      if (counts) {
        for (let i = 0; i < counts.length; i++) {
          const source = q.selectors[i].source
          if (source === '*' || v.values.has(source)) counts[i]++
        }
        if (++count >= max) return 'next'
        return
      }
      if (groups) {
        const key = keyId(q.groupBy, v.values, t)
        let bucket = groups.get(key)
        if (!bucket) groups.set(key, (bucket = []))
        bucket.push(v)
      } else {
        if (views.length >= take) {
          if (page && take < remaining)
            r.pageState = page.resume(offset + views.length, lastCount, views.at(-1)!.values)
          return 'stop'
        }
        views.push(v)
        lastCount = ++count
        if (views.length >= remaining) return 'stop'
        if (count >= max) return 'next'
      }
    }
    let hasRow = false
    for (const row of rows(q, p, reverse, hits?.get(p), from)) {
      const v = view(t, p, row, now)
      if (!v.live) continue
      hasRow = true
      const action = collect(v)
      if (action === 'stop') break scan
      if (action === 'next') continue scan
    }
    if (!hasRow && !from && p.statics.size) {
      const single = view(t, p, undefined, now)
      if (single.live && collect(single) === 'stop') break
    }
    if (groups)
      for (const bucket of [...groups.values()].slice(0, q.perPartition)) grouped.push(bucket)
  }
  if (merge) views.sort((a, b) => byClustering(t, a.values, b.values) * (reverse ? -1 : 1))
  function project(v?: View, items = views) {
    return q.selectors.map((s) => {
      if (isAggregate(s)) return aggregate(s, items)
      if (s.fn === 'token') return v ? encode(s.type, token(routingKey(t, v.values))) : null
      const c = v?.cells.get(s.source)
      if (s.fn === 'ttl') return c?.expires ? int32(c.expires - now) : null
      if (s.fn === 'writetime') return c ? encode(s.type, c.time) : null
      return v?.values.get(s.source) ?? null
    })
  }
  if (counts) r.rows = [counts.map((n, i) => encode(q.selectors[i].type, n))]
  else if (!materialize) r.rows = views.map((v) => project(v))
  else {
    const end = Math.min(q.limit, offset + (page?.size ?? Infinity))
    const total = q.groupBy.length ? grouped.length : aggregateRead ? 1 : views.length
    if (page && end < Math.min(total, q.limit)) r.pageState = page.resume(end)
    r.rows = q.groupBy.length
      ? grouped.slice(offset, end).map((group) => project(group[0], group))
      : aggregateRead
        ? [project(views[0])]
        : views.slice(offset, end).map((v) => project(v))
  }
  return r
}

// All IF clauses observe the partition as it stood before the batch began.
export function batchConditions(queries: Query[], now: number): Result {
  const table = queries[0].table
  const response = result(table.ks, table.name)
  const snapshots = new Map<string, View>()
  const columns = new Set(primary(table))
  let partition: string | undefined,
    all = false,
    ok = true
  for (const q of queries) {
    check(q.table === table, 'Conditional batches require a single table')
    check(q.time === undefined, 'Conditional batches cannot set timestamps')
    const key: Key = new Map()
    for (const k of primary(table)) {
      const value = eq(q, k)?.values[0]
      if (value) key.set(k, value)
    }
    const pk = keyId(table.partition, key)
    partition ??= pk
    check(partition === pk, 'Conditional batches require a single partition')
    if (!q.conditional) continue
    const p = table.data.get(pk)
    const id = staticOnly(q) ? 'static' : keyId(table.clustering, key, table)
    const row = p?.rows.get(id)
    const snapshot = p
      ? view(table, p, staticOnly(q) ? undefined : (row ?? { key, cells: new Map() }), now)
      : { live: false, values: key, cells: new Map() }
    snapshots.set(id, snapshot)
    if (Array.isArray(q.conditional)) {
      for (const c of q.conditional) columns.add(c.name)
      if (!matches(table, snapshot.values, q.conditional)) ok = false
    } else {
      all = true
      if (snapshot.live !== (q.conditional === 'exists')) ok = false
    }
  }
  response.columns = [{ name: '[applied]', type: type('boolean') }]
  if (!ok) {
    const names = all ? star(table) : [...columns]
    const live = [...snapshots.values()].filter((v) => v.live)
    live.sort((a, b) => {
      for (const k of table.clustering) {
        const x = a.values.get(k),
          y = b.values.get(k)
        if (x && y) {
          const c = compare(column(table, k), x, y)
          if (c) return table.desc.has(k) ? -c : c
        }
      }
      return 0
    })
    if (live.length) {
      for (const k of names) response.columns.push({ name: k, type: column(table, k) })
      for (const v of live)
        response.rows.push([Buffer.from([0]), ...names.map((k) => v.values.get(k) ?? null)])
    }
  }
  if (!response.rows.length) response.rows = [[Buffer.from([+ok])]]
  return response
}
