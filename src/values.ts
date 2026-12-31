import { isUtf8 } from 'node:buffer'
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
// CQL encodes 1970-01-01 as 2^31. Shift complete 400-year Gregorian
// cycles into 1970..2369 so every legal day fits inside a JavaScript Date.
const dateCenter = 2 ** 31
const cycleDays = 146097
const millisPerDay = 86400000

function encodeDate(value: unknown): Buffer {
  if (
    typeof value === 'number' ||
    typeof value === 'bigint' ||
    (typeof value === 'string' && /^-?\d+$/.test(value))
  ) {
    const raw = Number(value)
    check(Number.isInteger(raw) && raw >= 0 && raw <= 0xffffffff, 'Invalid date')
    return int32(raw | 0)
  }
  check(typeof value === 'string', 'Invalid date')
  const parts = /^(\d{4}|-\d{4,7}|\+\d{5,7})-(\d{2})-(\d{2})$/.exec(value)
  check(parts, 'Invalid date')
  const year = Number(parts[1]),
    month = Number(parts[2]),
    day = Number(parts[3])
  check(!Object.is(year, -0) && month >= 1 && month <= 12 && day >= 1 && day <= 31, 'Invalid date')
  const cycles = Math.floor((year - 1970) / 400)
  const utc = Date.UTC(year - cycles * 400, month - 1, day)
  check(new Date(utc).getUTCDate() === day, 'Invalid date')
  const days = utc / millisPerDay + cycles * cycleDays
  check(days >= -dateCenter && days < dateCenter, 'Invalid date')
  return int32(days ^ dateCenter)
}

function decodeDate(bytes: Buffer): string {
  check(bytes.length === 4, 'Invalid date')
  const days = bytes.readUInt32BE() - dateCenter
  const cycles = Math.floor(days / cycleDays)
  const iso = new Date((days - cycles * cycleDays) * millisPerDay).toISOString()
  const year = Number(iso.slice(0, 4)) + cycles * 400
  const sign = year < 0 ? '-' : year > 9999 ? '+' : ''
  return sign + String(Math.abs(year)).padStart(4, '0') + iso.slice(4, 10)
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
    case 'date':
      return encodeDate(v)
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
      const parts = items.map((x) => {
        if (map) check(Array.isArray(x) && x.length === 2, 'Invalid map entry')
        return map ? [encode(a[0], x[0]), encode(a[1], x[1])] : [encode(a[0], x)]
      })
      return collectionBytes(t, parts)
    }
    default:
      throw new CqlError('Unsupported type ' + n)
  }
}

function collectionBytes(t: Type, parts: Buffer[][]) {
  if (t.name !== 'list') {
    parts.sort((x, y) => compare(t.args[0], x[0], y[0]))
    parts = parts.filter((x, i) => !parts[i + 1]?.[0].equals(x[0]))
  }
  return Buffer.concat([int32(parts.length), ...parts.flatMap((pair) => pair.map(framed))])
}

// Tuples and UDTs contain one sequence of fields. Collections repeat their
// element type or key/value pair, preceded by an entry count.
class Components {
  readonly count: number
  private readonly tuple: boolean
  private pos = 0
  constructor(
    t: Type,
    private readonly bytes: Buffer,
  ) {
    this.tuple = t.name === 'tuple' || t.name === 'udt'
    this.count = this.tuple ? 1 : this.length()
    if (!this.tuple)
      check(this.count >= 0 && this.count <= (bytes.length - 4) / 4, 'Invalid collection size')
  }
  private length() {
    check(this.pos + 4 <= this.bytes.length, 'Truncated collection')
    this.pos += 4
    return this.bytes.readInt32BE(this.pos - 4)
  }
  read() {
    if (this.tuple && this.pos === this.bytes.length) return null
    const length = this.length()
    if (length === -1 && this.tuple) return null
    check(length >= 0 && this.pos + length <= this.bytes.length, 'Invalid element length')
    this.pos += length
    return this.bytes.subarray(this.pos - length, this.pos)
  }
  end() {
    check(this.pos === this.bytes.length, 'Trailing collection bytes')
  }
}

// Bind each IN element as if it were supplied separately. A round trip through
// JS values can change partition bytes, e.g. 1e2 becomes 100, or a tuple gains nulls.
export function inValues(list: Type, bytes: Buffer) {
  const input = new Components(list, bytes)
  const values = Array.from({ length: input.count }, () =>
    orderCollection(list.args[0], input.read()!),
  )
  input.end()
  return values
}

// Native drivers can send map and set entries in iteration order. Sort the
// original slices so values such as decimals keep their exact wire encoding.
export function orderCollection(t: Type, bytes: Buffer): Buffer {
  if (t.name !== 'map' && t.name !== 'set') return bytes
  const input = new Components(t, bytes)
  const parts = Array.from({ length: input.count }, () => t.args.map(() => input.read()!))
  input.end()
  if (parts.every((part, i) => !i || compare(t.args[0], parts[i - 1][0], part[0]) < 0)) return bytes
  return collectionBytes(t, parts)
}

export function hasKeyAliases(t: Type): boolean {
  return (
    t.name === 'decimal' ||
    t.name === 'float' ||
    t.name === 'double' ||
    t.name === 'tuple' ||
    t.name === 'udt' ||
    t.args.some(hasKeyAliases)
  )
}

// Equivalent clustering values share a lookup ID. Retain the original column
// bytes for projections, including decimal scale and trailing tuple fields.
export function clusteringBytes(t: Type, bytes: Buffer): Buffer {
  if (t.name === 'float' || t.name === 'double')
    return Number.isNaN(decode(t, bytes)) ? encode(t, NaN) : bytes
  if (t.name === 'decimal') {
    const digits = signed(bytes.subarray(4)).toString()
    if (digits === '0') return Buffer.alloc(5)
    let end = digits.length
    while (digits[end - 1] === '0') end--
    const scale = bytes.readInt32BE() - (digits.length - end)
    return Buffer.concat([int32(scale), integer(digits.slice(0, end))])
  }
  if (!t.args.length || !hasKeyAliases(t)) return bytes
  const input = new Components(t, bytes)
  const parts = t.name === 'tuple' || t.udt ? [] : [int32(input.count)]
  for (let i = 0; i < input.count; i++) {
    for (const arg of t.args) {
      const value = input.read()
      parts.push(framed(value && clusteringBytes(arg, value)))
    }
  }
  input.end()
  return Buffer.concat(parts)
}

// A native bind already carries the bytes stored by the engine. Validate
// their wire representation directly when every value of that width is legal.
export function validateBinding(t: Type, b: Buffer) {
  const name = t.name
  if (name === 'date') check(b.length === 4, 'Invalid date')
  else if (name === 'varint') check(b.length, 'Empty integer')
  else if (name === 'text') check(isUtf8(b), 'Invalid UTF-8')
  else if (name !== 'blob') {
    const width = widths.get(name)
    if (width && name !== 'timestamp' && name !== 'time')
      check(b.length === width, 'Wrong byte length for ' + name)
    else decode(t, b)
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
      return decodeDate(b)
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
      const parts = new Components(t, b)
      function read(arg: Type): Value {
        const part = parts.read()
        return part === null ? null : decode(arg, part)
      }
      let value: Value
      if (n === 'tuple') value = a.map(read)
      else if (n === 'map') {
        const map = new Map<Value, Value>()
        for (let i = 0; i < parts.count; i++) map.set(read(a[0]), read(a[1]))
        value = map
      } else {
        const items = Array.from({ length: parts.count }, () => read(a[0]))
        value = n === 'list' ? items : new Set(items)
      }
      parts.end()
      return value
    }
    default:
      throw new CqlError('Unsupported type ' + n)
  }
}
export function compare(t: Type, x: Buffer, y: Buffer): number {
  if (t.name === 'int') return x.readInt32BE() - y.readInt32BE()
  if (t.args.length) {
    const left = new Components(t, x),
      right = new Components(t, y)
    for (let i = 0; i < Math.min(left.count, right.count); i++) {
      for (const arg of t.args) {
        const a = left.read(),
          b = right.read()
        if (a === null || b === null) {
          if (a !== b) return a === null ? -1 : 1
          continue
        }
        const order = compare(arg, a, b)
        if (order) return order
      }
    }
    return left.count - right.count
  }
  if (t.name === 'uuid' || t.name === 'timeuuid') {
    const version = x[6] >> 4,
      other = y[6] >> 4
    if (version !== other) return version - other
    if (version === 1) {
      for (const i of [6, 7, 4, 5, 0, 1, 2, 3]) if (x[i] !== y[i]) return x[i] - y[i]
      // Only timeuuid uses signed bytes to break ties in the timestamp.
      if (t.name === 'timeuuid')
        for (let i = 8; i < 16; i++) if (x[i] !== y[i]) return x.readInt8(i) - y.readInt8(i)
    }
    return x.compare(y)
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
    if (t.name === 'float' || t.name === 'double') {
      // Java orders negative zero before positive zero and NaN last.
      if (Number.isNaN(a) || Number.isNaN(b))
        return Number(Number.isNaN(a)) - Number(Number.isNaN(b))
      if (a === 0 && b === 0) return x.readInt8(0) - y.readInt8(0)
    }
    return a < b ? -1 : a > b ? 1 : 0
  }
  return x.compare(y)
}
