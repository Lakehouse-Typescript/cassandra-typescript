import { createHash } from 'node:crypto'
import type { Session, Statement } from './database.js'
import type { Column, Result } from './model.js'
import { check, CqlError, framed, ids, int32, type Type, UNSET } from './values.js'

const join = (...parts: Buffer[]) => Buffer.concat(parts)
const short = (n: number) => {
  const b = Buffer.alloc(2)
  b.writeUInt16BE(n)
  return b
}
const bytes = (b: Buffer) => join(short(b.length), b)
const str = (s: string) => bytes(Buffer.from(s))
function option(t: Type): Buffer {
  if (t.udt)
    return join(
      short(48),
      str(t.udt.ks),
      str(t.udt.name),
      short(t.args.length),
      ...t.udt.fields.flatMap((field, i) => [str(field), option(t.args[i])]),
    )
  return join(
    short(ids.get(t.name)!),
    ...(t.name === 'tuple' ? [short(t.args.length)] : []),
    ...t.args.map(option),
  )
}
class Reader {
  pos = 0
  constructor(private body: Buffer) {}
  take(n: number) {
    check(n >= 0 && n <= this.body.length - this.pos, 'Invalid message length', 10)
    this.pos += n
    return this.body.subarray(this.pos - n, this.pos)
  }
  byte() {
    return this.take(1)[0]
  }
  short() {
    return this.take(2).readUInt16BE()
  }
  int() {
    return this.take(4).readInt32BE()
  }
  string() {
    return this.take(this.short()).toString()
  }
  query() {
    return this.take(this.int()).toString()
  }
  value() {
    const n = this.int()
    return n === -1 ? null : n === -2 ? UNSET : this.take(n)
  }
  list<T>(read: () => T) {
    return Array.from({ length: this.short() }, read)
  }
  end() {
    check(this.pos === this.body.length, 'Trailing message bytes', 10)
  }
}
function metadata(
  ks: string,
  table: string,
  cols: Column[],
  routing?: number[],
  page?: Buffer,
  skip = false,
) {
  const global = cols.length && !skip
  const flags = (global ? 1 : 0) | (page ? 2 : 0) | (skip ? 4 : 0)
  const parts: Buffer[] = [int32(flags), int32(cols.length)]
  if (routing) parts.push(int32(routing.length), ...routing.map(short))
  if (page) parts.push(framed(page))
  if (global) parts.push(str(ks), str(table), ...cols.flatMap((c) => [str(c.name), option(c.type)]))
  return Buffer.concat(parts)
}
function allocateFrame(stream: number, opcode: number, size: number) {
  const out = Buffer.allocUnsafe(9 + size)
  out[0] = 0x84
  out[1] = 0
  out.writeInt16BE(stream, 2)
  out[4] = opcode
  out.writeInt32BE(size, 5)
  return out
}
function frame(stream: number, opcode: number, body: Buffer = Buffer.alloc(0)) {
  const out = allocateFrame(stream, opcode, body.length)
  body.copy(out, 9)
  return out
}
// A row page can contain many short cells. Prefix each with its length
// directly in the final frame, keeping null (-1) distinct from empty (0).
function rowsFrame(stream: number, meta: Buffer, rows: Result['rows']) {
  let size = 8 + meta.length
  for (const row of rows) for (const value of row) size += 4 + (value?.length ?? 0)
  const out = allocateFrame(stream, 8, size)
  let at = out.writeInt32BE(2, 9)
  at += meta.copy(out, at)
  at = out.writeInt32BE(rows.length, at)
  for (const row of rows) {
    for (const value of row) {
      at = out.writeInt32BE(value?.length ?? -1, at)
      if (value) at += value.copy(out, at)
    }
  }
  return out
}
export function failure(stream: number, code: number, message: string, id?: Buffer) {
  return frame(
    stream,
    0,
    join(int32(code), str(message.slice(0, 12000)), id ? bytes(id) : Buffer.alloc(0)),
  )
}
function schema(r: Result) {
  return join(
    str(r.change!),
    str(r.typeName ? 'TYPE' : r.table ? 'TABLE' : 'KEYSPACE'),
    str(r.ks),
    ...(r.table ? [str(r.table)] : []),
  )
}
interface Prepared {
  cql: string
  ks: string
}
export class Protocol {
  private prepared = new Map<string, Prepared>()
  private listeners = new Set<(frame: Buffer) => void>()
  connection(session: Session, send: (frame: Buffer) => void) {
    let started = false
    const prepareMap = this.prepared
    function lookup(reader: Reader) {
      const id = reader.take(reader.short())
      const p = prepareMap.get(id.toString('hex'))
      if (!p) throw Object.assign(new CqlError('Unknown prepared statement', 0x2500), { id })
      return p
    }
    function params(r: Reader, batch = false) {
      const consistency = r.short()
      check(consistency <= 10, 'Unknown consistency', 10)
      const flags = r.byte()
      check(!(flags & (batch ? 0xcf : 0x80)), 'Unsupported query flags', 10)
      const named = new Map<string, unknown>()
      const values =
        flags & 1
          ? r.list(() => {
              const name = flags & 64 ? r.string() : undefined
              const v = r.value()
              if (name !== undefined) named.set(name, v)
              return v
            })
          : []
      const size = flags & 4 ? r.int() : Infinity
      check(size > 0, 'Invalid page size', 10)
      const state = flags & 8 ? r.take(r.int()) : undefined
      if (flags & 16) check([8, 9].includes(r.short()), 'Invalid serial consistency', 10)
      const stamp = flags & 32 ? r.take(8).readBigInt64BE() : undefined
      r.end()
      return { values, size, state, stamp, named, skip: !!(flags & 2) }
    }
    const process = (header: Buffer, body: Buffer) => {
      const stream = header.readInt16BE(2),
        op = header[4]
      const result = (b: Buffer) => frame(stream, 8, b)
      try {
        check(header[0] === 4, 'Invalid or unsupported protocol version ' + header[0], 10)
        check(!(header[1] & 1), 'Compression unavailable', 10)
        const r = new Reader(body)
        if (header[1] & 4)
          r.list(() => {
            r.string()
            r.value()
          })
        if (op === 5) {
          r.end()
          return frame(
            stream,
            6,
            join(
              short(2),
              str('CQL_VERSION'),
              short(1),
              str('3.0.0'),
              str('COMPRESSION'),
              short(0),
            ),
          )
        }
        if (op === 1) {
          check(!started, 'Already started', 10)
          const options = new Map(r.list(() => [r.string(), r.string()] as const))
          r.end()
          check(!options.has('COMPRESSION'), 'Compression unavailable', 10)
          started = true
          return frame(stream, 2)
        }
        check(started, 'Expected STARTUP', 10)
        if (op === 11) {
          const names = r.list(() => r.string())
          r.end()
          if (names.includes('SCHEMA_CHANGE')) this.listeners.add(send)
          return frame(stream, 2)
        }
        if (op === 9) {
          const cql = r.query()
          r.end()
          const d = session.describe({ cql })
          const id = createHash('sha256')
            .update(JSON.stringify([session.keyspace, cql]))
            .digest()
            .subarray(0, 16)
          if (prepareMap.size >= 1024) prepareMap.delete(prepareMap.keys().next().value!)
          prepareMap.set(id.toString('hex'), { ks: session.keyspace, cql })
          return result(
            join(
              int32(4),
              bytes(id),
              metadata(d.ks, d.table, d.binds, d.routing),
              metadata(d.ks, d.table, d.columns),
            ),
          )
        }
        if (op === 13) {
          check(r.byte() <= 2, 'Unknown batch type', 10)
          const statements: Statement[] = r.list(() => {
            const kind = r.byte()
            check(kind < 2, 'Unknown statement kind', 10)
            const p = kind ? lookup(r) : { cql: r.query(), ks: session.keyspace }
            check(!p.ks || p.ks === session.keyspace, 'Batch keyspace changed')
            return { cql: p.cql, params: r.list(() => r.value()) }
          })
          const { stamp } = params(r, true)
          const out = session.requestBatch(statements, true, stamp)
          if (!out.columns.length) return result(int32(1))
          return rowsFrame(stream, metadata(out.ks, out.table, out.columns), out.rows)
        }
        check(op === 7 || op === 10, 'Unsupported request opcode', 10)
        const p = op === 7 ? { cql: r.query(), ks: session.keyspace } : lookup(r)
        const target = p.ks === session.keyspace ? session : session.inKeyspace(p.ks)
        const options = params(r)
        const values = options.named.size
          ? target.describe(p).binds.map((c) => options.named.get(c.name))
          : options.values
        const { size, state, stamp, skip } = options
        const response = target.request(
          { cql: p.cql, params: values },
          true,
          stamp,
          Number.isFinite(size) || state
            ? { pageSize: Number.isFinite(size) ? size : 0x7fffffff, pageState: state }
            : undefined,
        )
        if (response.change) {
          const change = schema(response)
          const event = frame(-1, 12, join(str('SCHEMA_CHANGE'), change))
          for (const listener of this.listeners) listener(event)
          return result(join(int32(5), change))
        }
        if (response.use) return result(join(int32(3), str(response.use)))
        if (!response.columns.length) return result(int32(1))
        const { rows, pageState: page } = response
        const meta = metadata(
          response.ks,
          response.table,
          response.columns,
          undefined,
          page,
          skip && response.columns[0].name !== '[applied]',
        )
        return rowsFrame(stream, meta, rows)
      } catch (e) {
        if (e instanceof CqlError)
          return failure(stream, e.code, e.message, (e as CqlError & { id?: Buffer }).id)
        return failure(stream, 0, e instanceof Error ? e.message : 'Request failed')
      }
    }
    return { process, dispose: () => this.listeners.delete(send) }
  }
}
