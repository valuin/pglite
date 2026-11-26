import { DatabaseError } from '@electric-sql/pg-protocol/messages'
import { QueryOptions } from './interface'

export interface PGliteError extends DatabaseError {
  query: string | undefined
  params: any[] | undefined
  queryOptions: QueryOptions | undefined
}

/** Thrown when COMMIT rolls back an aborted transaction. */
export class TransactionAbortedError extends DatabaseError {
  constructor() {
    super('Transaction was rolled back instead of committed', 0, 'error')
    this.severity = 'ERROR'
    this.code = '25P02'
  }
}

export type SnapshotErrorCode =
  | 'UNSUPPORTED_FS'
  | 'ACTIVE_TRANSACTION'
  | 'INSTANCE_MISMATCH'
  | 'SNAPSHOT_DISPOSED'
  | 'DYLIB_LOADED_AFTER_SNAPSHOT'
  | 'INVALID_STATE'

/** Thrown when an in-memory snapshot or restore operation cannot be performed. */
export class SnapshotError extends Error {
  readonly code: SnapshotErrorCode

  constructor(code: SnapshotErrorCode, message: string) {
    super(message)
    this.name = 'SnapshotError'
    this.code = code
  }
}

export function makePGliteError(data: {
  e: DatabaseError
  query: string
  params: any[] | undefined
  options: QueryOptions | undefined
}) {
  const pgError = data.e as PGliteError
  pgError.query = data.query
  pgError.params = data.params
  pgError.queryOptions = data.options
  return pgError
}
