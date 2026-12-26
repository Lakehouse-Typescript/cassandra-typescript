import { createHash } from 'node:crypto'
import { primary, column, type Key } from './model.js'
import type { Query } from './parser.js'
import { check, framed, int32, decode } from './values.js'

export interface PageOptions {
  pageSize: number
  pageState?: Buffer
}
export interface Position {
  offset: number
  count: number
  key?: Key
}
export interface Window {
  size: number
  position: Position
  resume: (offset: number, count?: number, key?: Key) => Buffer
}
// State is self-contained, so driver connections and embedded sessions can resume
// the same query without pinning a result set or allocating a server-side cursor.
export function windowFor(q: Query, cql: string, options: PageOptions): Window {
  const { pageSize: size, pageState: state } = options
  check(Number.isInteger(size) && size > 0 && size <= 0x7fffffff, 'Invalid page size')
  const names = primary(q.table)
  // Hash explicit lengths and bytes. Runtime object serialization can change
  // representation between identical executions of a statement.
  function tag(data: Buffer) {
    const hash = createHash('sha256')
    hash.update(
      JSON.stringify([
        q.table.id,
        cql,
        q.limit,
        q.perPartition,
        q.tokenBounds.map((b) => [b.op, String(b.value)]),
      ]),
    )
    for (const c of q.where) {
      hash.update(int32(c.values.length))
      hash.update(framed(c.key ?? null))
      for (const b of c.values) hash.update(framed(b))
    }
    return hash.update(data).digest().subarray(0, 16)
  }
  function resume(offset: number, count = 0, key?: Key) {
    const parts = [int32(offset), int32(count)]
    if (key) for (const name of names) parts.push(framed(key.get(name) ?? null))
    const data = Buffer.concat(parts)
    return Buffer.concat([tag(data), data])
  }
  const position: Position = { offset: 0, count: 0 }
  if (state !== undefined) {
    check(
      Buffer.isBuffer(state) &&
        state.length >= 24 &&
        state.subarray(0, 16).equals(tag(state.subarray(16))),
      'Invalid paging state',
    )
    position.offset = state.readUInt32BE(16)
    position.count = state.readUInt32BE(20)
    if (state.length > 24) {
      const key: Key = new Map()
      let at = 24
      for (const name of names) {
        check(at + 4 <= state.length, 'Invalid paging state')
        const n = state.readInt32BE(at)
        at += 4
        if (n === -1 && q.table.clustering.includes(name)) continue
        check(n >= 0 && at + n <= state.length, 'Invalid paging state')
        const b = state.subarray(at, at + n)
        decode(column(q.table, name), b)
        key.set(name, b)
        at += n
      }
      check(at === state.length, 'Invalid paging state')
      position.key = key
    }
  }
  return { size, position, resume }
}
