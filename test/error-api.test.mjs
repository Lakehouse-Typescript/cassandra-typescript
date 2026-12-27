import assert from 'node:assert/strict'
import { test } from 'node:test'
import { CqlError, isCqlError } from '@lakehouse-typescript/cassandra-typescript/errors'
import { isCqlError as fromRoot } from '@lakehouse-typescript/cassandra-typescript'

test('CqlError matches by class and code', () => {
  assert.equal(fromRoot, isCqlError)
  const error = new CqlError('Invalid query')
  assert.equal(isCqlError(error, -1), false)
  assert.equal(isCqlError(error, -1, 0x2200), true)
  assert.ok(isCqlError(error, 0x2200))
  assert.ok(isCqlError(error))
  assert.equal(isCqlError({ code: 0x2200 }), false)
  assert.equal(isCqlError(null), false)
})
