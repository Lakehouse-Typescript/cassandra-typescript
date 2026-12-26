import { promisify } from 'node:util'
import { execFile } from 'node:child_process'
import { join } from 'node:path'
import assert from 'node:assert/strict'
import { startServer } from '../dist/server.js'
const home = process.env.CASSANDRA_HOME
assert(home, 'Set CASSANDRA_HOME to an extracted Apache Cassandra 5.0 binary distribution')
const run = promisify(execFile)
const s = await startServer({ port: 0 })
try {
  const port = String(s.port)
  const java = await run(
    process.env.JAVA_HOME ? join(process.env.JAVA_HOME, 'bin/java') : 'java',
    ['-XX:ActiveProcessorCount=2', '-cp', join(home, 'lib', '*'), 'scripts/DriverSmoke.java', port],
    { timeout: 45000 },
  )
  assert.match(java.stdout, /Java driver passed/)
  console.log('Java prepared statements, paging and schema discovery passed')
  const shell = await run(
    join(home, 'bin/cqlsh'),
    [
      s.host,
      port,
      '-e',
      "SELECT body FROM smoke.messages WHERE channel='orders' AND seq=4; DESCRIBE TABLE smoke.messages;",
    ],
    { timeout: 30000, env: { ...process.env, CQL_HISTORY: '/dev/null' } },
  )
  assert.match(shell.stdout, /item-4/)
  assert.match(shell.stdout, /CREATE TABLE/)
  console.log('cqlsh read the Java data and described the table')
} finally {
  await s.close()
}
