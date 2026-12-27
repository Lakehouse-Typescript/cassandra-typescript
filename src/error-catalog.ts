import { CqlError } from './values.js'

export { CqlError } from './values.js'

/** Match CqlError and optionally narrow its code. */
export function isCqlError<Code extends CqlError['code']>(
  error: unknown, code: Code, ...others: Code[]
): error is CqlError & { readonly code: Code }
export function isCqlError(
  error: unknown, ...codes: CqlError['code'][]
): error is CqlError
export function isCqlError(
  error: unknown, ...codes: CqlError['code'][]
): error is CqlError {
  return error instanceof CqlError &&
    (codes.length === 0 || codes.includes(error.code))
}
