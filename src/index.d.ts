// SPDX-License-Identifier: AGPL-3.0-or-later

export type SqlDialect = 'standard' | 'sqlite' | 'mysql' | 'mysql-compat' | 'mysql_compat';
export type ReadConsistency = 'linearizable' | 'local' | 'stale' | 'local-stale' | 'local_stale';

export interface MeshSqlClientOptions {
  socketPath?: string | null;
  endpoints?: string[];
  clusterToken?: string;
  defaultGroup?: string;
  defaultDialect?: SqlDialect;
  defaultConsistency?: ReadConsistency;
  clientId?: string;
  timeoutMs?: number;
  maxRetries?: number;
}

export interface StatementInput {
  sql: string;
  params?: unknown[];
}

export interface WriteOptions {
  group?: string;
  requestId?: string;
  dialect?: SqlDialect;
}

export interface QueryOptions {
  group?: string;
  dialect?: SqlDialect;
  consistency?: ReadConsistency;
}

export interface TxResult {
  ok: true;
  deduplicated: boolean;
  rowsAffectedPerStmt: number[];
  totalRowsAffected: number;
  lastInsertRowid: number;
  appliedLogIndex: number;
}

export interface QueryResultSet {
  columns: string[];
  rows: unknown[][];
  consistency: string;
  last_applied_index: number | null;
  generation: number;
}

export class MeshSqlError extends Error {
  code: string;
  details?: unknown;
  constructor(message: string, code?: string, details?: unknown);
}

export function mapRowsToObjects(resultSet: QueryResultSet): Record<string, any>[];

export class MeshSqlClient {
  constructor(options?: MeshSqlClientOptions);
  exec(sql: string, params?: unknown[], options?: WriteOptions): Promise<TxResult>;
  transaction(statements: Array<string | StatementInput>, options?: WriteOptions): Promise<TxResult>;
  insertMany(
    sql: string,
    paramRows: unknown[][],
    options?: { batchSize?: number; group?: string; dialect?: SqlDialect }
  ): Promise<{ ok: true; totalRowsAffected: number; batchesCommitted: number }>;
  queryRaw(sql: string, params?: unknown[], options?: QueryOptions): Promise<QueryResultSet>;
  query<T = Record<string, any>>(sql: string, params?: unknown[], options?: QueryOptions): Promise<T[]>;
  queryOne<T = Record<string, any>>(sql: string, params?: unknown[], options?: QueryOptions): Promise<T | null>;
  status(): Promise<Record<string, any>>;
  heal(group?: string): Promise<Record<string, any>>;
  sealSnapshot(group?: string): Promise<Record<string, any>>;
  addPeer(peerId: number, peerUrl: string, options?: { group?: string; strictQuorum?: boolean }): Promise<Record<string, any>>;
  removePeer(peerId: number, options?: { group?: string; strictQuorum?: boolean }): Promise<Record<string, any>>;
  createRangePartition(partitionId: string, startInclusive: string, endExclusive: string): Promise<Record<string, any>>;
  createHashPartition(partitionId: string, tableFamily: string, bucketIndex: number, totalBuckets: number): Promise<Record<string, any>>;
  sealPartition(partitionId: string): Promise<Record<string, any>>;
  dropPartition(partitionId: string): Promise<Record<string, any>>;
  scatterQuery<T = Record<string, any>>(
    partitions: string[],
    sql: string,
    params?: unknown[],
    options?: QueryOptions
  ): Promise<T[]>;
  close(): Promise<void>;
}

export default MeshSqlClient;
