import { indexDefinition } from './indexes.js'
import { token, routingKey } from './token.js'
import { describe } from './describe.js'
import { randomUUID } from 'node:crypto'
import {
  check,
  CqlError,
  type,
  encode,
  decode,
  validateBinding,
  orderCollection,
  makeUUID,
  ids,
  UNSET,
  type Type,
} from './values.js'
import {
  column,
  primary,
  star,
  result,
  type Column,
  type Table,
  type Catalog,
  type Condition,
  type Edit,
  type Result,
} from './model.js'

const lexeme =
  /\s+|--[^\n]*|\/\/[^\n]*|\/\*[\s\S]*?\*\/|'(?:''|[^'])*'|"(?:""|[^"])*"|[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}|0x[\da-f]*|(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?|[a-z_]\w*|<=|>=|!=|./giy
export function tokenize(s: string) {
  const out: string[] = []
  for (const match of s.matchAll(lexeme)) {
    const x = match[0]
    if (!/^(?:\s|--|\/\/|\/\*)/.test(x))
      out.push(x[0] === "'" || x[0] === '"' ? x : x.toLowerCase())
  }
  return out
}
export type Bound = Buffer | null | typeof UNSET
export interface Selector extends Column {
  source: string
  fn?: string
}
export interface Query {
  kind: 'select' | 'update' | 'insert' | 'delete'
  table: Table
  where: Condition[]
  sets: Map<string, { op: string; value: Bound; index?: Buffer }>
  ttl?: number
  time?: bigint
  conditional?: 'exists' | 'absent' | Condition[]
  selectors: Selector[]
  groupBy: string[]
  tokenBounds: { op: string; value: bigint }[]
  order: [string, boolean][]
  limit: number
  perPartition: number
  distinct: boolean
  filter: boolean
}
export type Plan =
  | Query
  | { kind: 'ddl'; edit?: Edit; result: Result }
  | { kind: 'batch'; queries: Query[]; time?: bigint }
export class Parser {
  private i = 0
  readonly binds: Column[] = []
  readonly routing: number[] = []
  constructor(
    private tokens: readonly string[],
    private catalog: Catalog,
    private ks: string,
    private params: readonly unknown[] = [],
    private raw = false,
    private prepare = false,
  ) {}
  peek() {
    return this.tokens[this.i] ?? ''
  }
  take() {
    const x = this.peek()
    check(x, 'Unexpected end of CQL', 0x2000)
    this.i++
    return x
  }
  eat(x: string) {
    if (this.peek() !== x) return false
    this.i++
    return true
  }
  need(x: string) {
    check(this.eat(x), 'Expected ' + x + ' near ' + (this.peek() || 'end of statement'), 0x2000)
  }
  id() {
    const x = this.take()
    if (x.startsWith('"') && x.length > 2) return x.slice(1, -1).replaceAll('""', '"')
    check(/^[a-z][a-z0-9_]*$/.test(x), 'Invalid identifier ' + x, 0x2000)
    return x
  }
  list<T>(read: () => T, sep = ',') {
    const items = [read()]
    while (this.eat(sep)) items.push(read())
    return items
  }
  group<T>(read: () => T) {
    this.need('(')
    const items = this.list(read)
    this.need(')')
    return items
  }
  qualified() {
    let name = this.id(),
      ks = this.ks
    if (this.eat('.')) {
      ks = name
      name = this.id()
    }
    check(ks, 'Select a keyspace with USE or qualify the table')
    return { ks, name }
  }
  dataType(ks: string, depth = 0): Type {
    check(depth < 24, 'Type nesting too deep')
    const name = this.id()
    const args = this.eat('<') ? this.list(() => this.dataType(ks, depth + 1)) : []
    if (args.length) this.need('>')
    if (name === 'frozen') {
      check(args.length === 1 && args[0].args.length, 'Expected a collection or tuple')
      return { ...args[0], frozen: true }
    }
    const local = this.catalog.get(ks)?.types?.get(name)
    if (local && !args.length) return local
    return type(name, ...args)
  }
  string() {
    const x = this.take()
    check(x.startsWith("'"), 'Expected quoted text', 0x2000)
    return x.slice(1, -1).replaceAll("''", "'")
  }
  replication() {
    this.need('{')
    const entries = this.list(() => {
      const k = this.string()
      this.need(':')
      const v = this.peek().startsWith("'") ? this.string() : this.take()
      return [k, v]
    })
    this.need('}')
    return entries
  }
  literal(t: Type): unknown {
    const x = this.peek(),
      n = t.name
    if (this.eat('null')) return null
    if (x.startsWith("'")) {
      check(
        ['text', 'ascii', 'inet', 'timestamp', 'time', 'date'].includes(n),
        'Invalid string literal for ' + n,
      )
      return this.string()
    }
    if (this.eat('true')) return true
    if (this.eat('false')) return false
    if (['uuid', 'now', 'currenttimeuuid', 'currenttimestamp'].includes(x)) {
      this.take()
      this.need('(')
      this.need(')')
      return x === 'currenttimestamp' ? new Date() : makeUUID(x !== 'uuid')
    }
    if (t.udt) {
      this.need('{')
      if (this.eat('}')) return {}
      const fields = t.udt.fields
      const data = new Map<string, unknown>()
      this.list(() => {
        const key = this.id(),
          i = fields.indexOf(key)
        check(i >= 0 && !data.has(key), 'Invalid field ' + key)
        this.need(':')
        data.set(key, this.literal(t.args[i]))
      })
      this.need('}')
      return Object.fromEntries(data)
    }
    if (t.args.length) {
      const [open, close] = n === 'tuple' ? ['(', ')'] : n === 'list' ? ['[', ']'] : ['{', '}']
      this.need(open)
      if (this.eat(close)) return []
      let index = 0
      const items = this.list(() => {
        const arg = t.args[n === 'tuple' ? index++ : 0]
        check(arg, 'Too many tuple fields')
        const value = this.literal(arg)
        if (n !== 'map') return value
        this.need(':')
        return [value, this.literal(t.args[1])]
      })
      this.need(close)
      return items
    }
    if (n === 'blob') {
      check(/^0x(?:[\da-f]{2})*$/.test(x), 'Invalid blob')
      return Buffer.from(this.take().slice(2), 'hex')
    }
    check(!['ascii', 'text', 'inet'].includes(n), 'Expected quoted ' + n)
    const sign = this.eat('-') ? '-' : ''
    if (n === 'float' || n === 'double') {
      if (this.eat('nan')) return NaN
      if (this.eat('infinity')) return sign ? -Infinity : Infinity
    }
    return sign + this.take()
  }
  value(t: Type, name: string, pk = -1): Bound {
    if (this.eat('?') || this.peek() === ':') {
      if (this.eat(':')) name = this.id()
      const i = this.binds.length
      this.binds.push({ name, type: t })
      if (pk >= 0) this.routing[pk] = i
      if (this.prepare) return null
      const v = this.params[i]
      if (v === null || v === UNSET) return v
      if (this.raw) {
        check(Buffer.isBuffer(v), 'Missing value for ' + name)
        validateBinding(t, v)
        return orderCollection(t, v)
      }
      return encode(t, v)
    }
    const v = this.literal(t)
    return v === null ? null : encode(t, v)
  }
  required(t: Type, name: string, pk = -1) {
    const v = this.value(t, name, pk)
    check(this.prepare || Buffer.isBuffer(v), 'Missing value for ' + name)
    return v as Buffer
  }
  number(name: string) {
    const b = this.required(type('int'), name)
    return b ? b.readInt32BE() : 1
  }
  stamp() {
    return this.required(type('bigint'), '[timestamp]')?.readBigInt64BE()
  }
  parse(): Plan {
    const word = this.take()
    let plan: Plan
    if (word === 'describe' || word === 'desc') {
      let kind = this.peek(),
        ks = '',
        name: string | undefined
      if (
        [
          'cluster',
          'keyspaces',
          'schema',
          'tables',
          'types',
          'keyspace',
          'table',
          'type',
          'index',
        ].includes(kind)
      )
        this.take()
      else kind = this.catalog.has(kind) ? 'keyspace' : 'table'
      if (kind === 'table' || kind === 'type' || kind === 'index') ({ ks, name } = this.qualified())
      else if (kind === 'keyspace') {
        ks = ['', ';'].includes(this.peek()) ? this.ks : this.id()
        check(ks, 'Expected keyspace name')
      } else if (kind === 'tables' || kind === 'types') ks = this.ks
      plan = { kind: 'ddl', result: describe(this.catalog, kind, ks, name) }
    } else if (word === 'begin') {
      this.eat('unlogged') || this.eat('counter')
      this.need('batch')
      let time: bigint | undefined
      if (this.eat('using')) {
        this.need('timestamp')
        time = this.stamp()
      }
      const queries: Query[] = []
      while (!this.eat('apply')) {
        queries.push(this.query(this.take()))
        this.eat(';')
      }
      this.need('batch')
      plan = { kind: 'batch', queries, time }
    } else if (['create', 'drop', 'alter', 'use', 'truncate'].includes(word)) plan = this.ddl(word)
    else plan = this.query(word)
    this.eat(';')
    check(!this.peek(), 'Unexpected token ' + this.peek(), 0x2000)
    check(
      this.prepare || this.params.length === this.binds.length,
      'Expected ' + this.binds.length + ' parameters, received ' + this.params.length,
    )
    return plan
  }
  private indexDDL(create: boolean): Plan {
    const guard = this.eat('if')
    if (guard) {
      if (create) this.need('not')
      this.need('exists')
    }
    let name = create && this.peek() !== 'on' ? this.id() : ''
    if (create) this.need('on')
    const target = this.qualified()
    const { ks } = target
    const space = this.catalog.get(ks)
    check(space, 'Unknown keyspace ' + ks)
    check(
      !['system', 'system_schema', 'system_virtual_schema'].includes(ks),
      'System tables are read-only',
    )
    const noop: Plan = { kind: 'ddl', result: result() }
    if (!create) name = target.name
    const tables = [...space.tables.values()]
    const owner = (n: string) => tables.find((t) => t.indexes?.has(n))
    const table = create ? space.tables.get(target.name) : owner(name)
    if (!table && !create && guard) return noop
    check(table, create ? 'Unknown table ' + target.name : 'Unknown index ' + name)
    const indexes = new Map(table.indexes)
    if (create) {
      this.need('(')
      let k = this.id(),
        mode = 'simple'
      if (this.eat('(')) {
        mode = k
        check(['values', 'keys', 'entries', 'full'].includes(mode), 'Invalid index target')
        k = this.id()
        this.need(')')
      }
      this.need(')')
      const def = indexDefinition(table, k, mode)
      if (!name) {
        const base = (table.name + '_' + k + '_idx').replace(/[^a-z0-9_]/gi, '')
        name = base
        for (let i = 1; owner(name); i++) name = base + '_' + i
      }
      if (owner(name) || [...indexes.values()].some((x) => x.column === k && x.mode === def.mode)) {
        check(guard, 'Duplicate index ' + name)
        return noop
      }
      indexes.set(name, def)
    } else indexes.delete(name)
    return {
      kind: 'ddl',
      result: { ...result(ks, table.name), change: 'UPDATED' },
      edit: { kind: 'indexes', ks, table: table.name, indexes },
    }
  }
  ddl(action: string): Plan {
    if (action === 'use') {
      const ks = this.id()
      check(this.catalog.has(ks), 'Unknown keyspace ' + ks)
      return { kind: 'ddl', result: { ...result(ks), use: ks } }
    }
    const create = action === 'create',
      drop = action === 'drop'
    if ((create || drop) && this.eat('index')) return this.indexDDL(create)
    const isSpace = action !== 'truncate' && this.eat('keyspace')
    const isType = action !== 'truncate' && !isSpace && this.eat('type')
    if (!isType && !isSpace && !this.eat('table') && action !== 'truncate')
      throw new CqlError('Expected TABLE or KEYSPACE', 0x2000)
    const guard = (create || drop) && this.eat('if')
    if (guard) {
      if (create) this.need('not')
      this.need('exists')
    }
    const { ks, name } = isSpace ? { ks: this.id(), name: '' } : this.qualified()
    check(
      !['system', 'system_schema', 'system_virtual_schema'].includes(ks),
      'System tables are read-only',
    )
    const space = this.catalog.get(ks),
      existing = space?.tables.get(name)
    const r = result(ks, name)
    if (isType) {
      check(space, 'Unknown keyspace ' + ks)
      check(create || drop, 'Expected CREATE TYPE or DROP TYPE')
      const types = new Map(space.types)
      const exists = types.has(name)
      if (create) {
        check(!ids.has(name) && name !== 'varchar' && name !== 'frozen', 'Reserved type name')
        const fields: string[] = []
        const args = this.group(() => {
          const k = this.id()
          check(!fields.includes(k), 'Duplicate field ' + k)
          fields.push(k)
          return this.dataType(ks)
        })
        types.set(name, { name: 'udt', args, udt: { ks, name, fields } })
      } else {
        const uses = (t: Type): boolean => t.udt?.name === name || t.args.some(uses)
        for (const t of space.tables.values())
          check(![...t.columns.values()].some(uses), 'Type is used by ' + t.name)
        types.delete(name)
        check(![...types.values()].some(uses), 'Type is in use')
      }
      if (create === exists) {
        check(guard, create ? 'Type already exists' : 'Unknown type ' + name)
        return { kind: 'ddl', result: r }
      }
      r.typeName = name
      r.change = create ? 'CREATED' : 'DROPPED'
      return { kind: 'ddl', result: r, edit: { kind: 'space', ks, space: { ...space, types } } }
    }
    const skip = create ? !!(isSpace ? space : existing) : !(isSpace ? space : existing)
    if (skip && !guard)
      throw new CqlError((name || ks) + (create ? ' already exists' : ' does not exist'))
    function done(edit: Edit): Plan {
      if (skip) return { kind: 'ddl', result: r }
      if (action !== 'truncate') r.change = create ? 'CREATED' : drop ? 'DROPPED' : 'UPDATED'
      return { kind: 'ddl', result: r, edit }
    }
    if (isSpace) {
      if (drop) return done({ kind: 'space', ks })
      this.need('with')
      this.need('replication')
      this.need('=')
      const replication = new Map(this.replication() as [string, string][])
      const strategy = replication.get('class')?.split('.').at(-1)
      check(
        strategy === 'SimpleStrategy' || strategy === 'NetworkTopologyStrategy',
        'Invalid replication strategy',
      )
      replication.set('class', 'org.apache.cassandra.locator.' + strategy)
      check(
        replication.size > 1 &&
          (strategy !== 'SimpleStrategy' || replication.has('replication_factor')),
        'Missing replication factor',
      )
      for (const [k, v] of replication)
        if (k !== 'class') check(/^[1-9]\d*$/.test(v), 'Invalid replication factor')
      let durable = space?.durable ?? true
      if (this.eat('and')) {
        this.need('durable_writes')
        this.need('=')
        const flag = this.take()
        check(['true', 'false'].includes(flag), 'Expected boolean')
        durable = flag === 'true'
      }
      return done({
        kind: 'space',
        ks,
        space: { types: space?.types, tables: space?.tables ?? new Map(), replication, durable },
      })
    }
    check(space || skip, 'Unknown keyspace ' + ks)
    const edit = { kind: 'schema' as const, ks, table: name }
    if (drop) return done(edit)
    if (action === 'truncate')
      return done({ ...edit, schema: { ...existing!, data: new Map(), streams: undefined } })
    const t: Table =
      existing && !create
        ? { ...existing, columns: new Map(existing.columns), statics: new Set(existing.statics) }
        : {
            ks,
            name,
            id: randomUUID(),
            columns: new Map(),
            partition: [],
            clustering: [],
            statics: new Set(),
            desc: new Set(),
            ttl: 0,
            data: new Map(),
          }
    let ifMissing = false
    const add = () => {
      const key = this.id()
      const ty = this.dataType(ks),
        isStatic = this.eat('static')
      if (ifMissing && t.columns.has(key)) return
      check(!t.columns.has(key), 'Duplicate column ' + key)
      t.columns.set(key, ty)
      if (isStatic) t.statics.add(key)
      if (create && this.eat('primary')) {
        this.need('key')
        check(!t.partition.length, 'Duplicate primary key')
        t.partition = [key]
      }
    }
    if (create) {
      this.group(() => {
        if (!this.eat('primary')) return add()
        this.need('key')
        this.need('(')
        check(!t.partition.length, 'Duplicate primary key')
        t.partition = this.peek() === '(' ? this.group(() => this.id()) : [this.id()]
        if (this.eat(',')) t.clustering = this.list(() => this.id())
        this.need(')')
      })
      check(t.partition.length, 'Missing primary key')
      check(new Set(primary(t)).size === primary(t).length, 'Duplicate key column')
      for (const key of primary(t)) {
        const ty = column(t, key)
        check(
          !t.statics.has(key) &&
            ty.name !== 'counter' &&
            (!ty.args.length || ty.frozen || ty.name === 'tuple'),
          'Invalid primary key column ' + key,
        )
      }
    } else if (this.eat('add')) {
      if (this.eat('if')) {
        this.need('not')
        this.need('exists')
        ifMissing = true
      }
      if (this.peek() === '(') this.group(add)
      else add()
    } else if (this.eat('drop')) {
      const k = this.id()
      column(t, k)
      check(!primary(t).includes(k), 'Cannot drop primary key')
      check(
        ![...(t.indexes?.values() ?? [])].some((index) => index.column === k),
        'Drop dependent indexes before dropping ' + k,
      )
      t.columns.delete(k)
      t.statics.delete(k)
      t.data = new Map(
        [...t.data].map(([id, p]) => {
          const statics = new Map(p.statics)
          statics.delete(k)
          const rows = new Map(
            [...p.rows].map(([rk, row]) => {
              const cells = new Map(row.cells)
              cells.delete(k)
              return [rk, { ...row, cells }]
            }),
          )
          return [id, { ...p, statics, rows }]
        }),
      )
    } else check(this.peek() === 'with', 'Expected ADD, DROP or WITH')
    if (this.eat('with'))
      this.list(() => {
        if (create && this.eat('clustering')) {
          this.need('order')
          this.need('by')
          let index = 0
          this.group(() => {
            const key = this.id()
            check(t.clustering[index++] === key, 'Invalid clustering order')
            if (this.eat('desc')) t.desc.add(key)
            else this.need('asc')
          })
        } else if (this.eat('compaction')) {
          this.need('=')
          t.compaction = new Map(this.replication() as [string, string][])
          check(t.compaction.get('class'), 'Expected compaction class')
        } else {
          this.need('default_time_to_live')
          this.need('=')
          t.ttl = this.number('[ttl]')
          check(t.ttl >= 0 && t.ttl <= 630720000, 'Invalid TTL')
        }
      }, 'and')
    check(!t.statics.size || t.clustering.length, 'Static columns require clustering columns')
    const regular = star(t).slice(primary(t).length)
    if (regular.some((k) => column(t, k).name === 'counter'))
      check(
        regular.every((k) => column(t, k).name === 'counter') && !t.ttl,
        'Cannot mix counter and regular columns',
      )
    return done({ ...edit, schema: t })
  }
  conditions(t: Table, conditional = false, query?: Query): Condition[] {
    return this.list((): Condition | undefined => {
      const name = this.id()
      if (name === 'token' && this.peek() === '(') {
        check(query?.kind === 'select', 'TOKEN requires SELECT')
        const cols = this.group(() => this.id())
        check(
          cols.length === t.partition.length && cols.every((c, i) => c === t.partition[i]),
          'TOKEN requires the partition key in order',
        )
        const op = this.take()
        check(['=', '>', '<', '<=', '>='].includes(op), 'Invalid TOKEN constraint')
        let value: bigint
        if (this.eat('token')) {
          let i = 0
          const entries = this.group(() => {
            const k = cols[i++]
            return [k, this.required(column(t, k), k)] as const
          })
          check(i === cols.length, 'Expected all partition key values')
          value = this.prepare ? 0n : token(routingKey(t, new Map(entries)))
        } else value = this.required(type('bigint'), 'partition key token')?.readBigInt64BE() ?? 0n
        query.tokenBounds.push({ op, value })
        return
      }
      const ty = column(t, name),
        op = this.take()
      if (op === '[') {
        check(ty.name === 'map' && !ty.frozen, 'Expected a map')
        const key = this.required(ty.args[0], 'key(' + name + ')')
        this.need(']')
        this.need('=')
        return {
          name,
          op: 'entry',
          key,
          values: [this.required(ty.args[1], 'value(' + name + ')')],
        }
      }
      if (op === 'contains') {
        const key = this.eat('key')
        check(
          key ? ty.name === 'map' : ['map', 'set', 'list'].includes(ty.name),
          'Expected collection',
        )
        return {
          name,
          op: key ? 'contains key' : op,
          values: [this.required(ty.args[key ? 0 : ty.args.length - 1], name)],
        }
      }
      check(
        ['=', '>', '<', '<=', '>=', 'in', ...(conditional ? ['!='] : [])].includes(op),
        'Invalid relation ' + op,
      )
      const one = () => {
        const v = this.value(ty, name, op === '=' ? t.partition.indexOf(name) : -1)
        check(
          v !== UNSET && (conditional || this.prepare || v !== null),
          'Invalid condition value for ' + name,
        )
        return v
      }
      let values: (Buffer | null)[]
      if (op === 'in' && this.peek() !== '(') {
        const list = type('list', ty),
          v = this.required(list, 'in(' + name + ')')
        values = v ? (decode(list, v) as unknown[]).map((x) => encode(ty, x)) : []
      } else if (op === 'in') {
        this.need('(')
        values = this.peek() === ')' ? [] : this.list(one)
        this.need(')')
      } else values = [one()]
      return { name, op, values }
    }, 'and').filter((c): c is Condition => c !== undefined)
  }
  element(ty: Type, k: string) {
    if (!this.eat('[')) return
    check(!ty.frozen && (ty.name === 'map' || ty.name === 'list'), 'Expected a mutable map or list')
    const index = this.required(ty.name === 'list' ? type('int') : ty.args[0], 'key(' + k + ')')
    this.need(']')
    return index
  }
  query(kind: string): Query {
    check(
      kind === 'select' || kind === 'insert' || kind === 'delete' || kind === 'update',
      'Unknown statement ' + kind,
      0x2000,
    )
    let distinct = false
    const selections: { source: string; fn?: string; alias?: string }[] = []
    if (kind === 'select') {
      distinct = this.eat('distinct')
      if (!this.eat('*'))
        this.list(() => {
          let source = this.id(),
            fn: string | undefined
          if (this.eat('(')) {
            fn = source
            source =
              fn === 'token'
                ? this.list(() => this.id()).join(', ')
                : this.eat('*') || this.eat('1')
                  ? '*'
                  : this.id()
            this.need(')')
          }
          selections.push({ source, fn, alias: this.eat('as') ? this.id() : undefined })
        })
      this.need('from')
    }
    if (kind === 'insert') this.need('into')
    const sets: Query['sets'] = new Map()
    const deletionStart = this.i
    if (kind === 'delete') {
      this.i = this.tokens.indexOf('from', this.i)
      check(this.i >= 0, 'Expected FROM', 0x2000)
      this.need('from')
    }
    const { ks, name } = this.qualified()
    const table = this.catalog.get(ks)?.tables.get(name)
    check(table, 'Unknown table ' + ks + '.' + name)
    check(
      kind === 'select' || !['system', 'system_schema', 'system_virtual_schema'].includes(ks),
      'System tables are read-only',
    )
    const t = table
    if (kind === 'delete') {
      const afterTable = this.i
      this.i = deletionStart
      if (this.peek() !== 'from')
        this.list(() => {
          const k = this.id(),
            ty = column(t, k)
          check(!sets.has(k), 'Duplicate deletion ' + k)
          const index = this.element(ty, k)
          sets.set(k, { op: '=', value: null, index })
        })
      this.need('from')
      this.i = afterTable
    }
    const q: Query = {
      kind,
      table,
      sets,
      where: [],
      selectors: [],
      order: [],
      groupBy: [],
      tokenBounds: [],
      limit: Infinity,
      perPartition: Infinity,
      distinct,
      filter: false,
    }
    const using = () => {
      if (this.eat('using'))
        this.list(() => {
          if (this.eat('timestamp')) {
            check(q.time === undefined, 'Duplicate timestamp')
            q.time = this.stamp()
          } else {
            this.need('ttl')
            check(kind !== 'delete' && q.ttl === undefined, 'Invalid TTL clause')
            q.ttl = this.number('[ttl]')
            check(q.ttl >= 0 && q.ttl <= 630720000, 'Invalid TTL')
          }
        }, 'and')
    }
    if (kind === 'select') {
      if (!selections.length) for (const source of star(t)) selections.push({ source })
      for (const { source, fn, alias } of selections) {
        if (fn === 'token') {
          check(source === t.partition.join(', '), 'TOKEN requires all partition columns')
          q.selectors.push({
            source,
            fn,
            type: type('bigint'),
            name: alias ?? 'system.token(' + source + ')',
          })
          continue
        }
        check(
          !fn || ['count', 'min', 'max', 'sum', 'avg', 'ttl', 'writetime'].includes(fn),
          'Unknown function ' + fn,
        )
        const arg = fn === 'count' && source === '*' ? type('bigint') : column(t, source)
        if (fn === 'ttl' || fn === 'writetime')
          check(!primary(t).includes(source), 'Expected non-key column')
        const output =
          fn === 'count' || fn === 'writetime' ? type('bigint') : fn === 'ttl' ? type('int') : arg
        q.selectors.push({
          source,
          fn,
          type: output,
          name:
            alias ??
            (fn
              ? fn === 'count' && source === '*'
                ? 'count'
                : (['ttl', 'writetime'].includes(fn) ? '' : 'system.') + fn + '(' + source + ')'
              : source),
        })
      }
    } else if (kind === 'insert') {
      const names = this.group(() => this.id())
      check(new Set(names).size === names.length, 'Duplicate INSERT column')
      this.need('values')
      let i = 0
      this.group(() => {
        const k = names[i++],
          ty = column(t, k)
        const value = this.value(ty, k, t.partition.indexOf(k))
        if (primary(t).includes(k)) {
          check(this.prepare || Buffer.isBuffer(value), 'Missing primary key ' + k)
          q.where.push({ name: k, op: '=', values: [value as Buffer] })
        } else sets.set(k, { op: '=', value })
      })
      check(names.length === i, 'Mismatched INSERT values')
      if (this.eat('if')) {
        this.need('not')
        this.need('exists')
        q.conditional = 'absent'
      }
      using()
      return q
    } else {
      using()
      if (kind === 'update') {
        this.need('set')
        this.list(() => {
          const k = this.id(),
            ty = column(t, k)
          check(!sets.has(k), 'Duplicate assignment ' + k)
          const index = this.element(ty, k)
          this.need('=')
          if (index !== undefined) {
            sets.set(k, { op: '=', index, value: this.value(ty.args.at(-1)!, k) })
            return
          }
          let op = '='
          if (this.peek() === k || this.peek() === '"' + k + '"') {
            this.take()
            op = this.take()
            check(op === '+' || op === '-', 'Expected + or -')
          }
          const value = this.value(
            op === '-' && ty.name === 'map' ? type('set', ty.args[0]) : ty,
            k,
          )
          sets.set(k, { op, value })
        })
      }
      for (const k of sets.keys()) column(t, k)
    }
    if (this.eat('where')) q.where = this.conditions(t, false, q)
    else check(kind === 'select', 'Missing WHERE clause')
    if (kind === 'select') {
      if (this.eat('group')) {
        this.need('by')
        q.groupBy = this.list(() => this.id())
      }
      if (this.eat('order')) {
        this.need('by')
        q.order = this.list(() => {
          const key = this.id(),
            desc = this.eat('desc')
          if (!desc) this.eat('asc')
          return [key, desc]
        })
      }
      if (this.eat('per')) {
        this.need('partition')
        this.need('limit')
        q.perPartition = this.number('[per_partition_limit]')
      }
      if (this.eat('limit')) q.limit = this.number('[limit]')
      if (this.eat('allow')) {
        this.need('filtering')
        q.filter = true
      }
      check(q.limit > 0 && q.perPartition > 0, 'LIMIT must be positive')
    } else if (this.eat('if'))
      q.conditional = this.eat('exists') ? 'exists' : this.conditions(t, true)
    return q
  }
}
