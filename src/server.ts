import { createServer, type Socket } from 'node:net'
import { openDatabase, type Database, type DatabaseOptions } from './database.js'
import { Protocol, failure } from './protocol.js'
import { check } from './values.js'

export interface ServerOptions extends DatabaseOptions {
  database?: Database
  port?: number
  maxFrameBytes?: number
}
export async function startServer(options: ServerOptions = {}) {
  const max = options.maxFrameBytes ?? 16 * 1024 * 1024
  check(Number.isSafeInteger(max) && max > 0 && max <= 0x7fffffff, 'Invalid frame limit')
  check(
    !options.database || (!options.path && !options.clock),
    'Configure path and clock on the supplied database',
  )
  const database = options.database ?? openDatabase(options)
  const protocol = new Protocol()
  const sockets = new Set<Socket>()
  const server = createServer((socket) => {
    sockets.add(socket)
    function send(buf: Buffer) {
      if (!socket.destroyed && !socket.write(buf)) socket.pause()
    }
    const connection = protocol.connection(database.session(), send)
    socket.on('error', () => socket.destroy())
    socket.on('close', () => {
      connection.dispose()
      sockets.delete(socket)
    })
    socket.on('drain', () => socket.resume())
    const header = Buffer.alloc(9)
    let body: Buffer | undefined,
      read = 0
    socket.on('data', (chunk: Buffer) => {
      let pos = 0
      while (pos < chunk.length) {
        const target = body ?? header
        const n = chunk.copy(target, read, pos, pos + target.length - read)
        pos += n
        read += n
        if (read !== target.length) break
        read = 0
        if (!body) {
          const len = header.readInt32BE(5)
          if (len < 0 || len > max) {
            socket.pause()
            socket.end(failure(header.readInt16BE(2), 10, 'Invalid frame size'))
            return
          }
          body = Buffer.alloc(len)
          if (len) continue
        }
        send(connection.process(header, body))
        body = undefined
      }
    })
  })
  try {
    await new Promise<void>((resolve, reject) => {
      server.once('error', reject)
      server.listen(options.port ?? 9042, '127.0.0.1', () => {
        server.off('error', reject)
        resolve()
      })
    })
  } catch (e) {
    if (!options.database) database.close()
    throw e
  }
  const address = server.address()!
  check(typeof address === 'object', 'Expected TCP address')
  let closing: Promise<void> | undefined
  function close() {
    return (closing ??= new Promise<void>((resolve) => {
      server.close(() => {
        if (!options.database) database.close()
        resolve()
      })
      for (const s of sockets) s.destroy()
    }))
  }
  return {
    host: address.address,
    port: address.port,
    database,
    close,
    [Symbol.asyncDispose]: close,
  }
}
