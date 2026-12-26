import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { mkdtempSync, rmSync, writeFileSync, readFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'

const dir = mkdtempSync(join(tmpdir(), 'cassandra-package-'))
const pkg = JSON.parse(readFileSync('package.json', 'utf8'))
function run(command, args, cwd = dir) {
  return execFileSync(command, args, { cwd, encoding: 'utf8', timeout: 60000 }).trim()
}
try {
  const tar = run('npm', ['pack', '--silent', '--pack-destination', dir], process.cwd())
    .split('\n')
    .at(-1)
  writeFileSync(join(dir, 'package.json'), JSON.stringify({ type: 'module', private: true }))
  run('npm', [
    'install',
    '--offline',
    '--ignore-scripts',
    '--no-audit',
    '--no-fund',
    join(dir, tar),
  ])
  const installed = JSON.parse(
    readFileSync(join(dir, 'node_modules', pkg.name, 'package.json'), 'utf8'),
  )
  assert.equal(Object.keys(installed.dependencies ?? {}).length, 0)
  const program = `
import {openDatabase, UNSET, type QueryResult, type QueryPage, type PageOptions} from '${pkg.name}'
import {startServer} from '${pkg.name}/server'
const db = openDatabase()
db.execute("CREATE KEYSPACE demo WITH replication={'class':'SimpleStrategy','replication_factor':1}")
const session = db.session("demo")
session.execute("CREATE TABLE messages (id int PRIMARY KEY, label text)")
session.execute("INSERT INTO messages(id,label) VALUES (?,?)", [1,'ready'])
session.execute("UPDATE messages SET label=? WHERE id=?", [UNSET,1])
const result:QueryResult<{label:string}> = session.execute<{label:string}>('SELECT label FROM messages WHERE id=1')
if(result.rows[0].label!=='ready')throw new Error('Unexpected result')
session.execute('CREATE INDEX message_label ON messages(label)')
session.execute("INSERT INTO messages(id,label) VALUES (2,'ready')")
const options:PageOptions={pageSize:1}
const statement='SELECT id FROM messages WHERE label=?'
const first:QueryPage<{id:number}>=session.page(statement,['ready'],options)
if(!first.pageState)throw new Error('Expected another page')
const second=db.page<{id:number}>('SELECT id FROM demo.messages WHERE label=?',['ready'],options)
if(second.rows[0].id!==first.rows[0].id)throw new Error('Session and database disagree')
const last=session.page<{id:number}>(statement,['ready'],{...options,pageState:first.pageState})
if(last.pageState||last.rows[0].id===first.rows[0].id)throw new Error('Invalid resumption')
const server=await startServer({database:db, port:0})
await server.close()
db.close()
`
  writeFileSync(join(dir, 'consumer.ts'), program)
  run(resolve('node_modules/.bin/tsc'), [
    '--module',
    'nodenext',
    '--target',
    'es2023',
    '--strict',
    '--types',
    'node',
    '--typeRoots',
    resolve('node_modules/@types'),
    'consumer.ts',
  ])
  run(process.execPath, ['consumer.js'])
  for (const bin of Object.keys(pkg.bin)) {
    const exe = join(dir, 'node_modules', '.bin', bin)
    assert.equal(run(exe, ['--version']), pkg.version)
    assert.ok(run(exe, ['--help']).includes(bin))
    const response = JSON.parse(run(exe, ['-e', 'SELECT key FROM system.local']))
    assert.deepEqual(response.rows, [{ key: 'local' }])
  }
  const exe = join(dir, 'node_modules', '.bin', 'cassandra')
  const exec = (cql) => JSON.parse(run(exe, ['--path', 'db', '-e', cql]))
  exec("CREATE KEYSPACE example WITH replication={'class':'SimpleStrategy','replication_factor':1}")
  exec('CREATE TABLE example.messages(id int PRIMARY KEY, title text)')
  exec("INSERT INTO example.messages(id,title) VALUES (1,'saved')")
  assert.deepEqual(exec('SELECT title FROM example.messages').rows, [{ title: 'saved' }])
  console.log(
    'Installed tarball passed strict TypeScript, ESM, all three CLI names and disk restart checks',
  )
} finally {
  rmSync(dir, { recursive: true, force: true })
}
