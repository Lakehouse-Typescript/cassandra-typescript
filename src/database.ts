import { buildIndexes, discardIndexes, indexWrite } from './indexes.js'
import { addKeys, discardOrder } from './access.js'
import { windowFor, type Window, type PageOptions } from './paging.js'
import { randomUUID } from 'node:crypto'
import { Parser, tokenize, type Query, type Plan } from './parser.js'
import { validate, select, mutate, batchConditions, expandKeys } from './engine.js'
import { apply, keyId, result, type Result, type Edit, type Catalog } from './model.js'
import { Journal } from './storage.js'
import { systemTables } from './system.js'
import { check, decode, type Value } from './values.js'

export interface DatabaseOptions {
  /** Directory for the journal. Omit for an in-memory database. */
  path?: string
  /** Wall time in milliseconds. */
  clock?: () => number
}
export interface Statement {
  cql: string
  params?: readonly unknown[]
}
export interface StreamCheckpoint {
  readonly tableId: string
  readonly value: string | null
}
export interface QueryPage<R = Record<string, Value>> {
  rows: R[]
  pageState?: Buffer
}
export interface QueryResult<R = Record<string, Value>> {
  rows: R[]
  applied?: boolean
}
function unpack<R>(response: Result): QueryResult<R> {
  const rows = response.rows.map(
    (row) =>
      Object.fromEntries(
        response.columns.map(({ name, type }, i) => [
          name,
          row[i] === null ? null : decode(type, row[i]),
        ]),
      ) as R,
  )
  return response.columns[0]?.name === '[applied]'
    ? { rows, applied: !!response.rows[0]?.[0]?.[0] }
    : { rows }
}
export class Database {
  private catalog: Catalog = new Map()
  private journal?: Journal
  private clock: () => number
  private last = 0n
  private closed = false
  private committingStream = false
  private hostId = randomUUID()
  private local: Session
  private lexemes = new Map<string, readonly string[]>()
  constructor(options: DatabaseOptions = {}) {
    this.clock = options.clock ?? Date.now
    if (options.path) this.journal = new Journal(options.path, this.catalog)
    this.last = this.journal?.last ?? 0n
    systemTables(this.catalog, this.hostId)
    this.local = this.session()
  }
  session(keyspace = '') {
    return new Session(this, keyspace)
  }
  execute<R = Record<string, Value>>(cql: string, params: readonly unknown[] = []) {
    return this.local.execute<R>(cql, params)
  }
  page<R = Record<string, Value>>(
    cql: string,
    params: readonly unknown[],
    options: PageOptions,
  ): QueryPage<R> {
    return this.local.page<R>(cql, params, options)
  }
  batch(statements: readonly Statement[]) {
    return this.local.batch(statements)
  }
  checkpoint() {
    this.assertOpen()
    this.journal?.checkpoint(this.catalog)
  }
  close() {
    if (!this.closed) {
      this.assertOpen()
      this.closed = true
      this.journal?.close()
    }
  }
  [Symbol.dispose]() {
    this.close()
  }
  private assertOpen() {
    check(!this.closed, 'Database is closed')
    check(!this.committingStream, 'A stream batch is already in progress')
  }
  /** @internal */
  parse(s: Statement, ks: string, binary: boolean, prepare = false) {
    this.assertOpen()
    return this.compile(s, ks, binary, prepare)
  }
  private compile(s: Statement, ks: string, binary: boolean, prepare = false) {
    // Tokens are immutable. Binding and validation still use the current session and schema.
    let tokens = this.lexemes.get(s.cql)
    if (!tokens) {
      tokens = tokenize(s.cql)
      if (s.cql.length <= 4096 && (prepare || s.params?.length || tokens[0] === 'select')) {
        if (this.lexemes.size >= 256) this.lexemes.delete(this.lexemes.keys().next().value!)
        this.lexemes.set(s.cql, tokens)
      }
    }
    const parser = new Parser(tokens, this.catalog, ks, s.params, binary, prepare)
    const plan = parser.parse()
    if (plan.kind === 'batch') plan.queries.forEach(validate)
    else if (plan.kind !== 'ddl') validate(plan)
    return { parser, plan }
  }
  /** @internal */
  run(plan: Plan, stamp?: bigint, page?: Window): Result {
    this.assertOpen()
    if (plan.kind === 'ddl') {
      if (plan.edit) {
        this.journal?.append([plan.edit])
        apply(this.catalog, plan.edit)
        if (plan.edit.kind === 'indexes')
          buildIndexes(this.catalog.get(plan.edit.ks)!.tables.get(plan.edit.table)!)
        systemTables(this.catalog, this.hostId)
      }
      return plan.result
    }
    const ms = Math.trunc(this.clock()),
      now = Math.floor(ms / 1000)
    if (plan.kind === 'select') return select(plan, now, page)
    if (plan.kind === 'batch') {
      check(
        plan.queries.every((q) => q.kind !== 'select'),
        'Batch expects mutations',
      )
      if (plan.queries.some((q) => q.conditional)) {
        check(plan.time === undefined, 'Conditional batches cannot set timestamps')
        check(
          plan.queries.every((q) => q.where.every((c) => c.op !== 'in')),
          'IN in conditional batch',
        )
        const response = batchConditions(plan.queries, now)
        if (response.rows[0][0]?.[0])
          this.commit(
            plan.queries.map((q) => ({ ...q, conditional: undefined })),
            now,
            this.nextTime(ms),
          )
        return response
      }
      return this.commit(plan.queries, now, plan.time ?? stamp ?? this.nextTime(ms))
    }
    return this.commit([plan], now, stamp ?? this.nextTime(ms))
  }
  private nextTime(ms: number) {
    const current = BigInt(ms) * 1000n
    this.last = current > this.last ? current : this.last + 1n
    return this.last
  }
  private streamTable(ks: string, name: string, key: string) {
    this.assertOpen()
    check(ks, 'Select a keyspace for stream checkpoints')
    check(
      !['system', 'system_schema', 'system_virtual_schema'].includes(ks),
      'System tables are read-only',
    )
    check(typeof key === 'string' && key.length, 'A stream key must be a non-empty string')
    const table = this.catalog.get(ks)?.tables.get(name)
    check(table, 'Unknown table ' + ks + '.' + name)
    return table
  }
  /** @internal */
  readStreamCheckpoint(ks: string, name: string, key: string): StreamCheckpoint {
    const table = this.streamTable(ks, name, key)
    return { tableId: table.id, value: table.streams?.get(key) ?? null }
  }
  /** @internal */
  commitStreamBatch(
    ks: string,
    name: string,
    key: string,
    expected: StreamCheckpoint,
    nextValue: string,
    statements: readonly Statement[],
  ): boolean {
    const table = this.streamTable(ks, name, key)
    // User code can run in getters, parameter conversions and the database clock.
    this.committingStream = true
    const previous = this.last
    try {
      if (expected.tableId !== table.id || expected.value !== (table.streams?.get(key) ?? null))
        return false
      check(typeof nextValue === 'string', 'A stream checkpoint must be a string')
      check(Array.isArray(statements), 'Expected stream statements')
      const queries: Query[] = []
      for (const { cql, params } of statements) {
        const { plan } = this.compile({ cql, params }, ks, false)
        check(
          plan.kind === 'insert' || plan.kind === 'update' || plan.kind === 'delete',
          'Stream batches require INSERT, UPDATE or DELETE',
        )
        check(plan.table === table, 'Stream batch must target ' + ks + '.' + name)
        check(plan.conditional === undefined, 'Stream batches require unconditional mutations')
        check(plan.time === undefined, 'Stream batches assign automatic timestamps')
        queries.push(plan)
      }
      const ms = Math.trunc(this.clock())
      // Normal CQL batches share a timestamp. Stream order must resolve writes to the same cell.
      for (const query of queries) query.time = this.nextTime(ms)
      this.commit(queries, Math.floor(ms / 1000), this.last, {
        kind: 'stream',
        ks,
        table: name,
        key,
        value: nextValue,
      })
      return true
    } catch (error) {
      this.last = previous
      throw error
    } finally {
      this.committingStream = false
    }
  }
  private commit(
    queries: Query[],
    now: number,
    stamp: bigint,
    stream?: Extract<Edit, { kind: 'stream' }>,
  ) {
    const edits: Edit[] = [],
      undo: (() => void)[] = []
    let response = result()
    try {
      for (const q of queries.flatMap(expandKeys)) {
        const out = mutate(q, now, stamp)
        response = out.response
        const e = out.edit
        if (!e) continue
        const t = q.table,
          p = t.data.get(e.id)
        const rowId = e.row && keyId(t.clustering, e.row.key, t)
        const old = rowId !== undefined ? p?.rows.get(rowId) : undefined
        const oldStatics = p?.statics
        if (!p)
          undo.push(() => {
            t.data.delete(e.id)
            discardIndexes(t)
            discardOrder(t)
          })
        else {
          const statics = p.statics,
            n = p.deletes.length
          undo.push(() => {
            if (rowId !== undefined) {
              if (old) p.rows.set(rowId, old)
              else p.rows.delete(rowId)
            }
            p.statics = statics
            p.deletes.length = n
            discardIndexes(t)
            discardOrder(t, p)
          })
        }
        // Later statements in a batch see earlier mutations. Roll them all back if the journal fails.
        apply(this.catalog, e)
        const current = p ?? t.data.get(e.id)!
        if (!p || (!old && e.row)) addKeys(t, current, !p, rowId, e.row)
        if (t.indexes?.size) indexWrite(t, current, !p, oldStatics, rowId, old, e.row)
        edits.push(e)
      }
      if (stream) edits.push(stream)
      if (edits.length) this.journal?.append(edits, this.last)
    } catch (e) {
      for (const revert of undo.reverse()) revert()
      throw e
    }
    if (stream) apply(this.catalog, stream)
    return response
  }
}
export class Session {
  constructor(
    private db: Database,
    private ks: string,
  ) {}
  get keyspace() {
    return this.ks
  }
  /** @internal */
  inKeyspace(ks: string) {
    return this.db.session(ks)
  }
  execute<R = Record<string, Value>>(cql: string, params: readonly unknown[] = []): QueryResult<R> {
    return unpack<R>(this.request({ cql, params }))
  }
  page<R = Record<string, Value>>(
    cql: string,
    params: readonly unknown[],
    options: PageOptions,
  ): QueryPage<R> {
    const { plan } = this.db.parse({ cql, params }, this.ks, false)
    check(plan.kind === 'select', 'Paging requires SELECT')
    const r = this.db.run(plan, undefined, windowFor(plan, cql, options))
    return { ...unpack<R>(r), pageState: r.pageState }
  }
  batch(statements: readonly Statement[]) {
    return unpack<Record<string, Value>>(this.requestBatch(statements))
  }
  /** Read a stream's opaque checkpoint in the current keyspace. A new stream has a null value. */
  readStreamCheckpoint(table: string, key: string): StreamCheckpoint {
    return this.db.readStreamCheckpoint(this.ks, table, key)
  }
  /** Commit ordered mutations and progress together. A stale checkpoint returns false. */
  commitStreamBatch(
    table: string,
    key: string,
    expected: StreamCheckpoint,
    nextValue: string,
    statements: readonly Statement[],
  ): boolean {
    return this.db.commitStreamBatch(this.ks, table, key, expected, nextValue, statements)
  }
  /** @internal */
  describe(s: Statement) {
    const { parser, plan } = this.db.parse(s, this.ks, true, true)
    const q = plan.kind === 'batch' ? plan.queries[0] : plan.kind === 'ddl' ? undefined : plan
    const t = q?.table
    const routing =
      t && t.partition.every((_, i) => parser.routing[i] !== undefined) ? parser.routing : []
    return {
      ks: t?.ks ?? this.ks,
      table: t?.name ?? '',
      binds: parser.binds,
      routing,
      columns: q?.selectors ?? [],
    }
  }
  /** @internal */
  request(s: Statement, binary = false, stamp?: bigint, options?: PageOptions) {
    const { plan } = this.db.parse(s, this.ks, binary)
    if (options?.pageState) check(plan.kind === 'select', 'Invalid paging state')
    const window = options && plan.kind === 'select' ? windowFor(plan, s.cql, options) : undefined
    const r = this.db.run(plan, stamp, window)
    if (r.use) this.ks = r.use
    return r
  }
  /** @internal */
  requestBatch(statements: readonly Statement[], binary = false, time?: bigint) {
    const queries = statements.map((s) => {
      const { plan } = this.db.parse(s, this.ks, binary)
      check(
        plan.kind !== 'ddl' && plan.kind !== 'batch' && plan.kind !== 'select',
        'Only mutations can be batched',
      )
      return plan
    })
    return this.db.run({ kind: 'batch', queries }, time)
  }
}
export function openDatabase(options?: DatabaseOptions) {
  return new Database(options)
}
