import {
  closeSync,
  existsSync,
  fsyncSync,
  fstatSync,
  readSync,
  ftruncateSync,
  linkSync,
  mkdirSync,
  openSync,
  readFileSync,
  renameSync,
  unlinkSync,
  writeFileSync,
  writeSync,
} from 'node:fs'
import { join } from 'node:path'
import { deserialize, serialize } from 'node:v8'
import { randomUUID } from 'node:crypto'
import { crc32 } from 'node:zlib'
import { apply, type Edit, type Catalog } from './model.js'
import { check } from './values.js'

function frame(edits: Edit[], last: bigint) {
  const data = serialize({ edits, last })
  const header = Buffer.alloc(16)
  header.write('CQL1')
  header.writeUInt32BE(data.length, 4)
  header.writeUInt32BE(crc32(data), 8)
  header.writeUInt32BE(crc32(header.subarray(0, 12)), 12)
  return Buffer.concat([header, data])
}
function restore(fd: number, catalog: Catalog) {
  let pos = 0,
    last = 0n
  const size = fstatSync(fd).size
  function read(length: number, at: number) {
    const b = Buffer.allocUnsafe(length)
    let done = 0
    while (done < length) {
      const n = readSync(fd, b, done, length - done, at + done)
      check(n > 0, 'Unexpected end of journal')
      done += n
    }
    return b
  }
  while (size - pos >= 16) {
    const h = read(16, pos)
    check(
      h.toString('ascii', 0, 4) === 'CQL1' && h.readUInt32BE(12) === crc32(h.subarray(0, 12)),
      'Corrupt journal header at ' + pos,
    )
    const length = h.readUInt32BE(4)
    if (pos + 16 + length > size) break
    const data = read(length, pos + 16)
    check(h.readUInt32BE(8) === crc32(data), 'Corrupt journal record at ' + pos)
    const record = deserialize(data) as { edits: Edit[]; last: bigint } | Edit[]
    for (const edit of Array.isArray(record) ? record : record.edits) apply(catalog, edit)
    if (!Array.isArray(record)) last = record.last
    pos += 16 + length
  }
  if (pos < size) {
    ftruncateSync(fd, pos)
    fsyncSync(fd)
  }
  return { length: pos, last }
}
export class Journal {
  private fd!: number
  private file: string
  private lock: string
  last = 0n
  private length = 0
  private broken = false
  constructor(
    private directory: string,
    catalog: Catalog,
  ) {
    mkdirSync(directory, { recursive: true })
    this.file = join(directory, 'data.cql')
    this.lock = join(directory, 'writer.lock')
    const claim = join(directory, randomUUID() + '.tmp')
    writeFileSync(claim, process.pid + ':' + randomUUID(), { flag: 'wx' })
    try {
      if (existsSync(this.lock)) {
        const owner = readFileSync(this.lock, 'utf8')
        const pid = Number(owner.split(':')[0])
        check(Number.isSafeInteger(pid) && pid > 0, 'Invalid writer lock')
        try {
          process.kill(pid, 0)
        } catch (error) {
          if ((error as NodeJS.ErrnoException).code !== 'ESRCH') throw error
          // Permit one contender to reclaim a dead process's lock. Recheck after winning the race.
          const guard = join(directory, 'recover-' + pid)
          linkSync(claim, guard)
          try {
            if (readFileSync(this.lock, 'utf8') === owner) unlinkSync(this.lock)
          } finally {
            unlinkSync(guard)
          }
        }
      }
      linkSync(claim, this.lock)
    } finally {
      unlinkSync(claim)
    }
    try {
      this.fd = openSync(this.file, 'a+')
      const restored = restore(this.fd, catalog)
      this.length = restored.length
      this.last = restored.last
      this.syncDirectory()
    } catch (e) {
      if (this.fd !== undefined) closeSync(this.fd)
      unlinkSync(this.lock)
      throw e
    }
  }
  private syncDirectory() {
    if (process.platform === 'win32') return
    const fd = openSync(this.directory, 'r')
    try {
      fsyncSync(fd)
    } finally {
      closeSync(fd)
    }
  }
  append(edits: Edit[], last = this.last) {
    check(!this.broken, 'Reopen the database after a disk error')
    const data = frame(edits, last)
    try {
      let offset = 0
      while (offset < data.length) {
        const n = writeSync(this.fd, data, offset, data.length - offset)
        check(n > 0, 'Journal write failed')
        offset += n
      }
      fsyncSync(this.fd)
      this.length += data.length
      this.last = last
    } catch (e) {
      this.broken = true
      ftruncateSync(this.fd, this.length)
      fsyncSync(this.fd)
      throw e
    }
  }
  checkpoint(catalog: Catalog) {
    check(!this.broken, 'Reopen the database after a disk error')
    const tmp = this.file + '.' + randomUUID()
    const data = frame(
      [...catalog]
        .filter(([ks]) => !['system', 'system_schema', 'system_virtual_schema'].includes(ks))
        .map(([ks, space]) => ({ kind: 'space', ks, space })),
      this.last,
    )
    const next = openSync(tmp, 'ax')
    try {
      writeFileSync(next, data)
      fsyncSync(next)
      renameSync(tmp, this.file)
    } catch (e) {
      closeSync(next)
      if (existsSync(tmp)) unlinkSync(tmp)
      throw e
    }
    const old = this.fd
    this.fd = next
    this.length = data.length
    closeSync(old)
    this.syncDirectory()
  }
  close() {
    try {
      closeSync(this.fd)
    } finally {
      unlinkSync(this.lock)
    }
  }
}
