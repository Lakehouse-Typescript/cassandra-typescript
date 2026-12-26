import { isIP } from 'node:net'
import { randomBytes, randomUUID } from 'node:crypto'

export class CqlError extends Error {
  constructor(
    message: string,
    readonly code = 0x2200,
  ) {
    super(message)
    this.name = 'CqlError'
  }
}
export function check(ok: unknown, message: string, code?: number): asserts ok {
  if (!ok) throw new CqlError(message, code)
}
export const ids = new Map(
  Object.entries({
    ascii: 1,
    bigint: 2,
    blob: 3,
    boolean: 4,
    counter: 5,
    decimal: 6,
    double: 7,
    float: 8,
    int: 9,
    timestamp: 11,
    uuid: 12,
    text: 13,
    varint: 14,
    timeuuid: 15,
    inet: 16,
    date: 17,
    time: 18,
    smallint: 19,
    tinyint: 20,
    list: 32,
    map: 33,
    set: 34,
    tuple: 49,
  }),
)
export interface Type {
  name: string
  args: Type[]
  frozen?: boolean
  udt?: { ks: string; name: string; fields: string[] }
}
export function type(name: string, ...args: Type[]): Type {
  if (name === 'varchar') name = 'text'
  check(ids.has(name), 'Unknown CQL type ' + name)
  check(
    name === 'tuple'
      ? args.length > 0
      : args.length === (name === 'map' ? 2 : ['list', 'set'].includes(name) ? 1 : 0),
    'Wrong type arguments for ' + name,
  )
  return { name, args }
}
export function typename(t: Type): string {
  const inner = t.udt
    ? /^[a-z][a-z0-9_]*$/.test(t.udt.name)
      ? t.udt.name
      : '"' + t.udt.name.replaceAll('"', '""') + '"'
    : t.name + (t.args.length ? '<' + t.args.map(typename).join(', ') + '>' : '')
  return t.frozen ? 'frozen<' + inner + '>' : inner
}
export type Value =
  | string
  | number
  | boolean
  | bigint
  | Date
  | Buffer
  | Value[]
  | Set<Value>
  | Map<Value, Value>
  | { [key: string]: Value }
  | null
export const UNSET = Symbol('unset')
export const int32 = (n: number) => {
  const b = Buffer.alloc(4)
  b.writeInt32BE(n)
  return b
}
export function framed(b: Buffer | null) {
  return b === null ? int32(-1) : Buffer.concat([int32(b.length), b])
}
const widths = new Map(
  Object.entries({ tinyint: 1, smallint: 2, int: 4, bigint: 8, counter: 8, timestamp: 8, time: 8 }),
)
function integer(value: unknown, size?: number) {
  check(
    (typeof value === 'number' && Number.isSafeInteger(value)) ||
      typeof value === 'bigint' ||
      (typeof value === 'string' && /^[+-]?\d+$/.test(value)),
    'Expected integer',
  )
  if (size && size <= 4) {
    const n = Number(value),
      bound = 2 ** (8 * size - 1)
    check(n >= -bound && n < bound, 'Integer out of range')
    const b = Buffer.allocUnsafe(size)
    b.writeIntBE(n, 0, size)
    return b
  }
  const n = BigInt(value)
  if (size === 8) {
    check(BigInt.asIntN(64, n) === n, 'Integer out of range')
    const b = Buffer.allocUnsafe(8)
    b.writeBigInt64BE(n)
    return b
  }
  const bits = (n < 0n ? ~n : n).toString(2).length + 1
  const width = size ?? Math.ceil(bits / 8)
  check(bits <= width * 8, 'Integer out of range')
  return Buffer.from(
    BigInt.asUintN(width * 8, n)
      .toString(16)
      .padStart(width * 2, '0'),
    'hex',
  )
}
function signed(b: Buffer) {
  check(b.length, 'Empty integer')
  return BigInt.asIntN(b.length * 8, BigInt('0x' + b.toString('hex')))
}
function ipBytes(s: string) {
  const family = isIP(s)
  check(family && !s.includes('%'), 'Invalid inet value')
  if (family === 4) return Buffer.from(s.split('.').map(Number))
  s = s.replace(/\d+\.\d+\.\d+\.\d+$/, (v) =>
    ipBytes(v)
      .toString('hex')
      .replace(/^(.{4})/, '$1:'),
  )
  const [left, right] = s.split('::').map((x) => (x ? x.split(':') : []))
  return Buffer.from(
    (right ? [...left, ...Array(8 - left.length - right.length).fill('0'), ...right] : left)
      .map((x) => x.padStart(4, '0'))
      .join(''),
    'hex',
  )
}
export function uuid(b: Buffer) {
  return b.toString('hex').replace(/^(.{8})(.{4})(.{4})(.{4})/, '$1-$2-$3-$4-')
}
let last = 0n
const nodeId = randomBytes(8)
nodeId[0] = (nodeId[0] & 63) | 128
nodeId[2] |= 1
export function makeUUID(time = false) {
  if (!time) return randomUUID()
  const now = BigInt(Date.now()) * 10000n + 122192928000000000n
  last = now > last ? now : last + 1n
  const s = last.toString(16).padStart(15, '0')
  return uuid(
    Buffer.from(s.slice(7) + s.slice(3, 7) + '1' + s.slice(0, 3) + nodeId.toString('hex'), 'hex'),
  )
}
function decimal(v: string) {
  const m = /^([+-]?)(\d+)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/.exec(v)
  check(m, 'Invalid decimal')
  const scale = (m[3]?.length ?? 0) - Number(m[4] ?? 0)
  check(Math.abs(scale) <= 10000, 'Decimal scale out of range')
  return Buffer.concat([int32(scale), integer(m[1] + m[2] + (m[3] ?? ''))])
}
export function encode(t: Type, v: unknown): Buffer {
  const { name: n, args: a } = t
  check(v != null, 'Unexpected null for ' + n)
  if (n === 'timestamp') {
    if (v instanceof Date) v = v.getTime()
    if (typeof v === 'string' && !/^-?\d+$/.test(v)) v = Date.parse(v)
    check(Number.isFinite(new Date(Number(v)).getTime()), 'Invalid timestamp')
  }
  if (n === 'time') {
    if (typeof v === 'string' && v.includes(':')) {
      const m = /^([01]\d|2[0-3]):([0-5]\d):([0-5]\d)(?:\.(\d{1,9}))?$/.exec(v)
      check(m, 'Invalid time')
      v = (+m[1] * 3600 + +m[2] * 60 + +m[3]) * 1e9 + Number((m[4] ?? '').padEnd(9, '0'))
    }
    check(Number(v) >= 0 && Number(v) < 86400e9, 'Time out of range')
  }
  if (widths.has(n)) return integer(v, widths.get(n))
  switch (n) {
    case 'varint':
      return integer(v)
    case 'decimal':
      return decimal(String(v))
    case 'date': {
      check(
        typeof v === 'string' &&
          /^\d{4}-\d\d-\d\d$/.test(v) &&
          Number.isFinite(Date.parse(v)) &&
          new Date(v).toISOString().startsWith(v),
        'Invalid date',
      )
      return int32(Math.floor(Date.parse(v) / 86400000) ^ 0x80000000)
    }
    case 'boolean':
      check(typeof v === 'boolean', 'Expected boolean')
      return Buffer.from([Number(v)])
    case 'float':
    case 'double': {
      check(
        typeof v === 'number' ||
          (typeof v === 'string' && v.trim() !== '' && !Number.isNaN(Number(v))),
        'Expected floating point number',
      )
      const b = Buffer.alloc(n === 'float' ? 4 : 8)
      if (n === 'float') b.writeFloatBE(Number(v))
      else b.writeDoubleBE(Number(v))
      return b
    }
    case 'blob':
      check(v instanceof Uint8Array, 'Expected binary data')
      return Buffer.from(v)
    case 'ascii':
    case 'text':
      check(typeof v === 'string' && (n !== 'ascii' || /^[\x00-\x7f]*$/.test(v)), 'Expected ' + n)
      return Buffer.from(v)
    case 'uuid':
    case 'timeuuid': {
      check(
        typeof v === 'string' &&
          /^[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}$/i.test(v) &&
          (n !== 'timeuuid' || v[14] === '1'),
        'Invalid ' + n,
      )
      return Buffer.from(v.replaceAll('-', ''), 'hex')
    }
    case 'inet':
      return ipBytes(String(v))
    case 'udt': {
      const fields = t.udt!.fields
      check(
        v &&
          typeof v === 'object' &&
          !Array.isArray(v) &&
          Object.keys(v).every((k) => fields.includes(k)),
        'Invalid fields for ' + t.udt!.name,
      )
      const item = v as Record<string, unknown>
      return encode(
        type('tuple', ...a),
        fields.map((k) => (Object.hasOwn(item, k) ? item[k] : null)),
      )
    }
    case 'tuple':
      check(Array.isArray(v) && v.length <= a.length, 'Invalid tuple')
      return Buffer.concat(a.map((arg, i) => framed(v[i] == null ? null : encode(arg, v[i]))))
    case 'list':
    case 'set':
    case 'map': {
      const map = n === 'map'
      const items = map
        ? v instanceof Map
          ? [...v]
          : Array.isArray(v)
            ? v
            : typeof v === 'object'
              ? Object.entries(v!)
              : null
        : v instanceof Set
          ? [...v]
          : v
      check(Array.isArray(items), 'Expected ' + n)
      let parts = items.map((x) => {
        if (map) check(Array.isArray(x) && x.length === 2, 'Invalid map entry')
        return map ? [encode(a[0], x[0]), encode(a[1], x[1])] : [encode(a[0], x)]
      })
      if (n !== 'list') {
        parts.sort((x, y) => compare(a[0], x[0], y[0]))
        parts = parts.filter((x, i) => !parts[i + 1]?.[0].equals(x[0]))
      }
      return Buffer.concat([int32(parts.length), ...parts.flatMap((pair) => pair.map(framed))])
    }
    default:
      throw new CqlError('Unsupported type ' + n)
  }
}
export function decode(t: Type, b: Buffer): Value {
  const { name: n, args: a } = t
  const width = widths.get(n)
  if (width) {
    check(b.length === width, 'Wrong byte length for ' + n)
    if (n === 'timestamp') {
      const d = new Date(Number(b.readBigInt64BE()))
      check(Number.isFinite(d.getTime()), 'Invalid timestamp')
      return d
    }
    if (n === 'time')
      check(b.readBigInt64BE() >= 0n && b.readBigInt64BE() < 86400_000_000_000n, 'Invalid time')
    return width === 8 ? b.readBigInt64BE() : b.readIntBE(0, width)
  }
  switch (n) {
    case 'varint':
      return signed(b)
    case 'decimal': {
      check(b.length >= 5, 'Invalid decimal')
      const scale = b.readInt32BE()
      check(Math.abs(scale) <= 10000, 'Invalid decimal scale')
      const x = signed(b.subarray(4)),
        s = (x < 0n ? -x : x).toString().padStart(scale + 1, '0')
      return (
        (x < 0n ? '-' : '') +
        (scale > 0 ? s.slice(0, -scale) + '.' + s.slice(-scale) : s + '0'.repeat(-scale))
      )
    }
    case 'date':
      check(b.length === 4, 'Invalid date')
      return new Date((b.readUInt32BE() - 2147483648) * 86400000).toISOString().split('T')[0]
    case 'boolean':
      check(b.length === 1 && b[0] < 2, 'Invalid boolean')
      return !!b[0]
    case 'double':
      check(b.length === 8, 'Invalid double')
      return b.readDoubleBE()
    case 'float':
      check(b.length === 4, 'Invalid float')
      return b.readFloatBE()
    case 'uuid':
    case 'timeuuid':
      check(b.length === 16 && (n !== 'timeuuid' || b[6] >> 4 === 1), 'Invalid ' + n)
      return uuid(b)
    case 'blob':
      return Buffer.from(b)
    case 'ascii':
    case 'text': {
      const s = b.toString()
      check(encode(t, s).equals(b), 'Invalid UTF-8')
      return s
    }
    case 'inet':
      check(b.length === 4 || b.length === 16, 'Invalid inet')
      return b.length === 4
        ? [...b].join('.')
        : Array.from({ length: 8 }, (_, i) => b.readUInt16BE(i * 2).toString(16)).join(':')
    case 'udt': {
      const values = decode(type('tuple', ...a), b) as Value[]
      return Object.fromEntries(t.udt!.fields.map((k, i) => [k, values[i]]))
    }
    case 'map':
    case 'set':
    case 'list':
    case 'tuple': {
      let pos = 0
      function length() {
        check(pos + 4 <= b.length, 'Truncated collection')
        pos += 4
        return b.readInt32BE(pos - 4)
      }
      function read(arg: Type): Value {
        const len = length()
        if (len === -1 && n === 'tuple') return null
        check(len >= 0 && pos + len <= b.length, 'Invalid element length')
        pos += len
        return decode(arg, b.subarray(pos - len, pos))
      }
      let value: Value
      if (n === 'tuple') value = a.map((arg) => (pos === b.length ? null : read(arg)))
      else {
        const count = length()
        check(count >= 0 && count <= (b.length - 4) / 4, 'Invalid collection size')
        if (n === 'map') {
          const map = new Map<Value, Value>()
          for (let i = 0; i < count; i++) map.set(read(a[0]), read(a[1]))
          value = map
        } else {
          const items = Array.from({ length: count }, () => read(a[0]))
          value = n === 'list' ? items : new Set(items)
        }
      }
      check(pos === b.length, 'Trailing collection bytes')
      return value
    }
    default:
      throw new CqlError('Unsupported type ' + n)
  }
}
export function compare(t: Type, x: Buffer, y: Buffer): number {
  if (t.name === 'int') return x.readInt32BE() - y.readInt32BE()
  if (t.name === 'timeuuid') {
    for (const i of [6, 7, 4, 5, 0, 1, 2, 3]) if (x[i] !== y[i]) return x[i] - y[i]
  }
  if (t.name === 'decimal') {
    const delta = x.readInt32BE() - y.readInt32BE()
    check(Math.abs(delta) <= 20000, 'Invalid scale')
    const d =
      signed(x.subarray(4)) * 10n ** BigInt(Math.max(-delta, 0)) -
      signed(y.subarray(4)) * 10n ** BigInt(Math.max(delta, 0))
    return d < 0n ? -1 : d > 0n ? 1 : 0
  }
  if (widths.has(t.name) || ['float', 'double', 'varint'].includes(t.name)) {
    const a = decode(t, x) as number,
      b = decode(t, y) as number
    return a < b ? -1 : a > b ? 1 : 0
  }
  return x.compare(y)
}
