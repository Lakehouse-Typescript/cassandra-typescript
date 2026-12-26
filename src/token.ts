import type { Key, Schema } from './model.js'
import { check } from './values.js'

const u = (n: bigint) => BigInt.asUintN(64, n)
function rotate(n: bigint, k: bigint) {
  return u(n << k) | (n >> (64n - k))
}
function mix(n: bigint) {
  n = u((n ^ (n >> 33n)) * 0xff51afd7ed558ccdn)
  n = u((n ^ (n >> 33n)) * 0xc4ceb9fe1a85ec53n)
  return n ^ (n >> 33n)
}
// Cassandra's Murmur3Partitioner uses signed bytes in the final partial block.
export function token(b: Buffer) {
  let x = 0n,
    y = 0n
  const a = 0x87c37b91114253d5n,
    c = 0x4cf5ad432745937fn
  const left = (k: bigint) => u(rotate(u(k * a), 31n) * c)
  const right = (k: bigint) => u(rotate(u(k * c), 33n) * a)
  let i = 0
  for (; i + 16 <= b.length; i += 16) {
    x = u((rotate(x ^ left(b.readBigUInt64LE(i)), 27n) + y) * 5n + 0x52dce729n)
    y = u((rotate(y ^ right(b.readBigUInt64LE(i + 8)), 31n) + x) * 5n + 0x38495ab5n)
  }
  function tail(start: number) {
    let k = 0n
    for (let j = start; j < Math.min(b.length, start + 8); j++)
      k ^= BigInt(b.readInt8(j)) << BigInt((j - start) * 8)
    return k
  }
  x ^= left(tail(i)) ^ BigInt(b.length)
  y ^= right(tail(i + 8)) ^ BigInt(b.length)
  x = u(x + y)
  y = u(y + x)
  const h = BigInt.asIntN(64, mix(x) + mix(y))
  return h === -(1n << 63n) ? (1n << 63n) - 1n : h
}
export function routingKey(s: Schema, key: Key) {
  if (s.partition.length === 1) return key.get(s.partition[0])!
  return Buffer.concat(
    s.partition.map((k) => {
      const v = key.get(k)!
      check(v.length <= 65535, 'Key component too large')
      const b = Buffer.alloc(v.length + 3)
      b.writeUInt16BE(v.length)
      v.copy(b, 2)
      return b
    }),
  )
}
