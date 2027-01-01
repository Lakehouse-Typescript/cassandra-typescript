#!/usr/bin/env node
import { createRequire } from 'node:module'
import { parseArgs } from 'node:util'
import { openDatabase } from './database.js'
import { startServer } from './server.js'

const invokedName = process.argv[1]?.split(/[\\/]/).pop()
const cliName =
  invokedName === 'cassandra-ts' || invokedName === 'cassandra-typescript'
    ? invokedName
    : 'cassandra'

async function main() {
  if (process.argv.length === 3 && process.argv[2] === '--version') {
    const { version } = createRequire(import.meta.url)('../package.json') as { version: string }
    console.log(version)
    return
  }
  const { values } = parseArgs({
    options: {
      port: { type: 'string' },
      path: { type: 'string' },
      execute: { type: 'string', short: 'e' },
      help: { type: 'boolean', short: 'h' },
    },
  })
  if (values.help) {
    console.log(`Usage:
  ${cliName} [--path DIR] [--port 9042]
  ${cliName} [--path DIR] -e "CQL statement"

Start a CQL server or execute one statement and print its result as JSON.

Options:
  -e, --execute CQL  Run a CQL statement
  -h, --help         Show this help
  --version          Print the installed version

Example:
  ${cliName} -e "SELECT key FROM system.local"`)
    return
  }
  if (values.execute !== undefined) {
    const db = openDatabase({ path: values.path })
    try {
      const res = db.execute(values.execute)
      console.log(
        JSON.stringify(res, (_, v) =>
          typeof v === 'bigint'
            ? v.toString()
            : v instanceof Set
              ? [...v]
              : v instanceof Map
                ? Object.fromEntries(v)
                : v,
        ),
      )
    } finally {
      db.close()
    }
    return
  }
  const server = await startServer({
    port: values.port === undefined ? 9042 : Number(values.port),
    path: values.path,
  })
  console.log('CQL listening on ' + server.host + ':' + server.port)
  for (const signal of ['SIGINT', 'SIGTERM']) process.once(signal, () => void server.close())
}
main().catch((e) => {
  console.error(
    `${cliName}: ${e.message.split('. To specify a positional argument')[0]}\nRun ${cliName} --help for usage.`,
  )
  process.exitCode = 1
})
