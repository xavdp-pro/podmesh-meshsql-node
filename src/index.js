// SPDX-License-Identifier: AGPL-3.0-or-later
/**
 * @podmesh/meshsql — Official Zero-Dependency Node.js ESM SDK for PodMesh MeshSQL (v2.5.6)
 *
 * Architecture:
 * - Persistent multiplexed newline-delimited JSON client over `0600` Unix Domain Socket
 *   (`/run/meshsql/meshsql.sock`) for ~0.05 ms local IPC (`1 Organelle = 1 Socket`).
 * - Optional HTTP cluster failover across multiple `meshsql` peer URLs (`127.0.0.1:7445` / WireGuard).
 * - Automatic `(clientId, requestId)` UUIDv4 idempotency across reconnects (`_meshsql_dedup`).
 * - Zero external npm dependencies and zero native C++ addons (`node-gyp` free).
 */

import net from 'node:net';
import { randomUUID } from 'node:crypto';

export class MeshSqlError extends Error {
  /**
   * @param {string} message
   * @param {string} [code]
   * @param {unknown} [details]
   */
  constructor(message, code = 'MeshSqlError', details = undefined) {
    super(message);
    this.name = 'MeshSqlError';
    this.code = code;
    this.details = details;
  }
}

/**
 * Extracts a bracketed `[ErrorCode]` prefix if present in a server error string.
 * @param {string} raw
 * @param {string} fallback
 */
function parseErrorCode(raw, fallback = 'MeshSqlExecutionError') {
  if (typeof raw !== 'string') return fallback;
  const match = /^\[([A-Za-z0-9_]+)\]/.exec(raw.trim());
  return match ? match[1] : fallback;
}

/**
 * Normalizes JS values (including `Date`, `Buffer`/`Uint8Array`, `undefined`) into MeshSQL JSON params.
 * @param {unknown[]} params
 */
function normalizeParams(params = []) {
  if (!Array.isArray(params)) {
    throw new MeshSqlError('SQL parameters must be passed as an Array', 'InvalidParams');
  }
  return params.map((val) => {
    if (val === undefined || val === null) return null;
    if (val instanceof Date) return val.toISOString();
    if (Buffer.isBuffer(val) || val instanceof Uint8Array) {
      return Buffer.from(val).toString('hex');
    }
    if (typeof val === 'bigint') {
      const asNum = Number(val);
      if (!Number.isSafeInteger(asNum)) {
        return val.toString();
      }
      return asNum;
    }
    return val;
  });
}

/**
 * Converts a `{ columns, rows }` result set into an Array of plain JS objects.
 * Decodes `{ "$hex": "..." }` SQLite BLOB envelopes back into Node `Buffer` instances.
 * @param {{ columns: string[], rows: unknown[][] }} resultSet
 * @returns {Record<string, any>[]}
 */
export function mapRowsToObjects(resultSet) {
  const { columns = [], rows = [] } = resultSet || {};
  const colLen = columns.length;
  const out = new Array(rows.length);
  for (let r = 0; r < rows.length; r += 1) {
    const row = rows[r];
    const obj = {};
    for (let c = 0; c < colLen; c += 1) {
      const cell = row[c];
      if (cell && typeof cell === 'object' && !Array.isArray(cell) && typeof cell.$hex === 'string') {
        obj[columns[c]] = Buffer.from(cell.$hex, 'hex');
      } else {
        obj[columns[c]] = cell;
      }
    }
    out[r] = obj;
  }
  return out;
}

/**
 * Persistent FIFO-pipelined Unix Domain Socket JSON-line channel.
 */
class PersistentUdsChannel {
  /**
   * @param {string} socketPath
   * @param {number} timeoutMs
   */
  constructor(socketPath, timeoutMs = 15_000) {
    this.socketPath = socketPath;
    this.timeoutMs = timeoutMs;
    /** @type {net.Socket | null} */
    this.socket = null;
    /** @type {Promise<net.Socket> | null} */
    this.connecting = null;
    this.buffer = '';
    /** @type {Array<{ resolve: Function, reject: Function, timer: NodeJS.Timeout }>} */
    this.inflight = [];
    this.closedExplicitly = false;
  }

  async ensureConnected() {
    if (this.closedExplicitly) {
      throw new MeshSqlError('MeshSqlClient has been closed', 'ClientClosed');
    }
    if (this.socket && !this.socket.destroyed && this.socket.writable) {
      return this.socket;
    }
    if (this.connecting) {
      return this.connecting;
    }

    this.connecting = new Promise((resolve, reject) => {
      const sock = net.createConnection({ path: this.socketPath });
      sock.setEncoding('utf8');

      const onConnectError = (err) => {
        this.connecting = null;
        sock.destroy();
        reject(
          new MeshSqlError(
            `Failed to connect to MeshSQL UDS ${this.socketPath}: ${err.message}`,
            'UdsConnectError',
            err
          )
        );
      };

      sock.once('error', onConnectError);

      sock.once('connect', () => {
        sock.removeListener('error', onConnectError);
        this.socket = sock;
        this.buffer = '';
        this.connecting = null;

        sock.on('data', (chunk) => this.#onData(chunk));
        sock.on('error', (err) => this.#failAllInflight(err));
        sock.on('close', () => {
          if (this.socket === sock) {
            this.socket = null;
          }
          this.#failAllInflight(new Error('MeshSQL Unix socket closed before reply'));
        });

        resolve(sock);
      });
    });

    return this.connecting;
  }

  /**
   * @param {string} chunk
   */
  #onData(chunk) {
    this.buffer += chunk;
    let nlIndex = this.buffer.indexOf('\n');
    while (nlIndex !== -1) {
      const line = this.buffer.slice(0, nlIndex).trim();
      this.buffer = this.buffer.slice(nlIndex + 1);
      nlIndex = this.buffer.indexOf('\n');
      if (!line) continue;

      const waiter = this.inflight.shift();
      if (!waiter) continue;
      clearTimeout(waiter.timer);
      try {
        waiter.resolve(JSON.parse(line));
      } catch (err) {
        waiter.reject(new MeshSqlError(`Invalid JSON from MeshSQL UDS: ${err.message}`, 'InvalidJsonReply'));
      }
    }
  }

  /**
   * @param {Error} err
   */
  #failAllInflight(err) {
    while (this.inflight.length > 0) {
      const waiter = this.inflight.shift();
      clearTimeout(waiter.timer);
      waiter.reject(new MeshSqlError(err.message, 'UdsTransportDisconnected', err));
    }
  }

  /**
   * Sends a single JSON-line command over the persistent UDS connection, retrying once on stale EOF.
   * @param {Record<string, any>} payload
   * @param {boolean} allowReconnectRetry
   */
  async send(payload, allowReconnectRetry = true) {
    try {
      const sock = await this.ensureConnected();
      const serialized = `${JSON.stringify(payload)}\n`;
      return await new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          const idx = this.inflight.findIndex((x) => x.timer === timer);
          if (idx !== -1) this.inflight.splice(idx, 1);
          sock.destroy();
          this.socket = null;
          reject(new MeshSqlError(`MeshSQL UDS command timed out after ${this.timeoutMs} ms`, 'TimeoutError'));
        }, this.timeoutMs);

        this.inflight.push({ resolve, reject, timer });
        sock.write(serialized, (err) => {
          if (err) {
            const idx = this.inflight.findIndex((x) => x.timer === timer);
            if (idx !== -1) this.inflight.splice(idx, 1);
            clearTimeout(timer);
            reject(new MeshSqlError(`MeshSQL UDS write error: ${err.message}`, 'UdsWriteError', err));
          }
        });
      });
    } catch (err) {
      if (
        allowReconnectRetry &&
        (err.code === 'UdsTransportDisconnected' || err.code === 'UdsWriteError')
      ) {
        return this.send(payload, false);
      }
      throw err;
    }
  }

  async close() {
    this.closedExplicitly = true;
    if (this.socket) {
      const s = this.socket;
      this.socket = null;
      await new Promise((resolve) => {
        s.once('close', resolve);
        s.end();
        setTimeout(() => {
          if (!s.destroyed) s.destroy();
          resolve();
        }, 100);
      });
    }
  }
}

export class MeshSqlClient {
  /**
   * @param {object} [options]
   * @param {string | null} [options.socketPath] - Local `0600` Unix Domain Socket path (default `/run/meshsql/meshsql.sock` unless HTTP-only).
   * @param {string[]} [options.endpoints] - Peer HTTP URLs (e.g. `['http://127.0.0.1:7445']`) for remote/failover mode.
   * @param {string} [options.clusterToken] - Cluster bearer token for HTTP mode (`MESHSQL_CLUSTER_TOKEN`).
   * @param {string} [options.defaultGroup] - Default Raft group / partition ID (`'main'`).
   * @param {'standard' | 'mysql_compat'} [options.defaultDialect] - Default SQL dialect (`'standard'`).
   * @param {'linearizable' | 'local_stale'} [options.defaultConsistency] - Default read consistency (`'linearizable'`).
   * @param {string} [options.clientId] - Stable client identifier for `_meshsql_dedup` idempotency.
   * @param {number} [options.timeoutMs] - Per-request timeout in milliseconds (`15000`).
   * @param {number} [options.maxRetries] - Max retries on transient transport / election events (`2`).
   */
  constructor(options = {}) {
    const envSocket = process.env.MESHSQL_SOCKET;
    const envEndpoints = process.env.MESHSQL_ENDPOINTS
      ? process.env.MESHSQL_ENDPOINTS.split(',').map((s) => s.trim()).filter(Boolean)
      : [];

    this.endpoints = (options.endpoints ?? envEndpoints).map((u) => u.replace(/\/+$/, ''));
    if (options.socketPath === null) {
      this.socketPath = null;
    } else if (options.socketPath) {
      this.socketPath = options.socketPath;
    } else if (envSocket) {
      this.socketPath = envSocket;
    } else if (this.endpoints.length === 0) {
      this.socketPath = '/run/meshsql/meshsql.sock';
    } else {
      this.socketPath = null;
    }

    this.clusterToken = options.clusterToken ?? process.env.MESHSQL_CLUSTER_TOKEN ?? '';
    this.defaultGroup = options.defaultGroup ?? 'main';
    this.defaultDialect = options.defaultDialect ?? 'standard';
    this.defaultConsistency = options.defaultConsistency ?? 'linearizable';
    this.clientId = options.clientId ?? `node-${process.pid}-${randomUUID().slice(0, 8)}`;
    this.timeoutMs = options.timeoutMs ?? 15_000;
    this.maxRetries = options.maxRetries ?? 2;
    this.activeEndpointIdx = 0;

    this.uds = this.socketPath ? new PersistentUdsChannel(this.socketPath, this.timeoutMs) : null;
  }

  /**
   * Normalized dialect string (`standard` or `mysql_compat`).
   * @param {string} [dialect]
   */
  #resolveDialect(dialect) {
    const d = (dialect ?? this.defaultDialect).toLowerCase();
    if (d === 'standard' || d === 'sqlite') return 'standard';
    if (d === 'mysql' || d === 'mysql-compat' || d === 'mysql_compat') return 'mysql_compat';
    throw new MeshSqlError(`Unsupported dialect '${dialect}'`, 'InvalidDialect');
  }

  /**
   * Normalized read consistency (`linearizable` or `local_stale`).
   * @param {string} [consistency]
   */
  #resolveConsistency(consistency) {
    const c = (consistency ?? this.defaultConsistency).toLowerCase();
    if (c === 'linearizable') return 'linearizable';
    if (c === 'local' || c === 'stale' || c === 'local-stale' || c === 'local_stale') {
      return 'local_stale';
    }
    throw new MeshSqlError(`Unsupported consistency '${consistency}'`, 'InvalidConsistency');
  }

  /**
   * Dispatches a command over UDS first (if configured), falling back to HTTP peer rotation.
   * @param {Record<string, any>} udsPayload
   * @param {{ method: string, path: string, body?: unknown }} httpSpec
   */
  async #dispatch(udsPayload, httpSpec) {
    let lastErr = null;

    if (this.uds) {
      try {
        return await this.uds.send(udsPayload);
      } catch (err) {
        lastErr = err;
        if (this.endpoints.length === 0) {
          throw err;
        }
      }
    }

    if (this.endpoints.length === 0) {
      throw lastErr ?? new MeshSqlError('No UDS socketPath or HTTP endpoints configured', 'NoTransportConfigured');
    }

    const totalAttempts = Math.max(this.endpoints.length, this.maxRetries + 1);
    for (let attempt = 0; attempt < totalAttempts; attempt += 1) {
      const idx = (this.activeEndpointIdx + attempt) % this.endpoints.length;
      const baseUrl = this.endpoints[idx];
      const ctrl = new AbortController();
      const timer = setTimeout(() => ctrl.abort(), this.timeoutMs);

      try {
        const headers = { 'content-type': 'application/json' };
        if (this.clusterToken) {
          headers['x-meshsql-token'] = this.clusterToken;
        }
        const res = await fetch(`${baseUrl}${httpSpec.path}`, {
          method: httpSpec.method,
          headers,
          body: httpSpec.body !== undefined ? JSON.stringify(httpSpec.body) : undefined,
          signal: ctrl.signal,
        });
        clearTimeout(timer);

        const json = await res.json();
        if (res.status === 401) {
          throw new MeshSqlError('Unauthorized MeshSQL cluster token', 'UnauthorizedClusterToken', json);
        }
        this.activeEndpointIdx = idx;
        return json;
      } catch (err) {
        clearTimeout(timer);
        if (err instanceof MeshSqlError && err.code === 'UnauthorizedClusterToken') {
          throw err;
        }
        lastErr = err instanceof MeshSqlError
          ? err
          : new MeshSqlError(`HTTP transport error to ${baseUrl}: ${err.message}`, 'HttpTransportError', err);
      }
    }

    throw lastErr;
  }

  /**
   * Executes a single parameterized SQL write statement (`INSERT`, `UPDATE`, `DELETE`, `CREATE`, `ALTER`, `DROP`)
   * as an atomic, idempotent Raft transaction.
   *
   * @param {string} sql
   * @param {unknown[]} [params=[]]
   * @param {object} [options={}]
   */
  async exec(sql, params = [], options = {}) {
    return this.transaction([{ sql, params }], options);
  }

  /**
   * Executes an ordered array of SQL statements atomically inside a single Raft transaction envelope.
   * Preserves `requestId` across transient retries so `_meshsql_dedup` guarantees at-most-once execution.
   *
   * @param {Array<string | { sql: string, params?: unknown[] }>} statements
   * @param {object} [options={}]
   * @param {string} [options.group]
   * @param {string} [options.requestId]
   * @param {'standard' | 'mysql_compat'} [options.dialect]
   */
  async transaction(statements, options = {}) {
    if (!Array.isArray(statements) || statements.length === 0) {
      throw new MeshSqlError('transaction() requires a non-empty Array of statements', 'EmptyTransaction');
    }

    const group = options.group ?? this.defaultGroup;
    const dialect = this.#resolveDialect(options.dialect);
    const requestId = options.requestId ?? randomUUID();
    const formatted = statements.map((st) => {
      if (typeof st === 'string') {
        return { sql: st, params: [] };
      }
      return { sql: st.sql, params: normalizeParams(st.params ?? []) };
    });

    const body = {
      client_id: this.clientId,
      request_id: requestId,
      dialect,
      statements: formatted,
    };

    for (let attempt = 0; attempt <= this.maxRetries; attempt += 1) {
      const resp = await this.#dispatch(
        { op: 'tx', group, ...body },
        { method: 'POST', path: `/v1/groups/${encodeURIComponent(group)}/tx`, body }
      );

      if (resp && resp.ok === true) {
        return {
          ok: true,
          deduplicated: Boolean(resp.deduplicated),
          rowsAffectedPerStmt: resp.rows_affected_per_stmt ?? [],
          totalRowsAffected: resp.total_rows_affected ?? 0,
          lastInsertRowid: resp.last_insert_rowid ?? 0,
          appliedLogIndex: resp.applied_log_index ?? 0,
        };
      }

      const errMsg = resp?.error_message ?? resp?.error ?? 'MeshSQL transaction failed';
      const errCode = resp?.error_code ?? parseErrorCode(errMsg);
      if (attempt < this.maxRetries && (errCode === 'NoActiveLeader' || errCode === 'ForwardToLeaderFailed')) {
        await new Promise((r) => setTimeout(r, 50 * (attempt + 1)));
        continue;
      }
      throw new MeshSqlError(errMsg, errCode, resp);
    }
  }

  /**
   * High-throughput bulk insert helper: chunks `paramRows` into atomic Raft batch transactions
   * (default `500` rows per Raft fsync batch).
   *
   * @param {string} sql - Parameterized `INSERT` SQL template (e.g. `INSERT INTO t (a, b) VALUES (?, ?)`).
   * @param {unknown[][]} paramRows - Array of parameter tuples.
   * @param {object} [options={}]
   * @param {number} [options.batchSize=500]
   * @param {string} [options.group]
   * @param {'standard' | 'mysql_compat'} [options.dialect]
   */
  async insertMany(sql, paramRows, options = {}) {
    const batchSize = Math.max(1, options.batchSize ?? 500);
    let totalRowsAffected = 0;
    let batchesCommitted = 0;

    for (let offset = 0; offset < paramRows.length; offset += batchSize) {
      const slice = paramRows.slice(offset, offset + batchSize);
      const stmts = slice.map((row) => ({ sql, params: row }));
      const res = await this.transaction(stmts, {
        group: options.group,
        dialect: options.dialect,
      });
      totalRowsAffected += res.totalRowsAffected;
      batchesCommitted += 1;
    }

    return { ok: true, totalRowsAffected, batchesCommitted };
  }

  /**
   * Executes a read-only `SELECT` / `EXPLAIN` query and returns raw `{ columns, rows }` metadata.
   *
   * @param {string} sql
   * @param {unknown[]} [params=[]]
   * @param {object} [options={}]
   */
  async queryRaw(sql, params = [], options = {}) {
    const group = options.group ?? this.defaultGroup;
    const dialect = this.#resolveDialect(options.dialect);
    const consistency = this.#resolveConsistency(options.consistency);
    const body = {
      sql,
      params: normalizeParams(params),
      dialect,
      consistency,
    };

    const resp = await this.#dispatch(
      { op: 'query', group, ...body },
      { method: 'POST', path: `/v1/groups/${encodeURIComponent(group)}/query`, body }
    );

    if (!resp || resp.ok !== true) {
      const msg = resp?.error ?? 'MeshSQL query failed';
      throw new MeshSqlError(msg, parseErrorCode(msg, 'QueryError'), resp);
    }
    return resp.result;
  }

  /**
   * Executes a read-only `SELECT` query and returns an Array of plain JS row objects (`{ col: value }`).
   *
   * @param {string} sql
   * @param {unknown[]} [params=[]]
   * @param {object} [options={}]
   * @returns {Promise<Record<string, any>[]>}
   */
  async query(sql, params = [], options = {}) {
    const raw = await this.queryRaw(sql, params, options);
    return mapRowsToObjects(raw);
  }

  /**
   * Executes a read-only `SELECT` query and returns the first row object or `null`.
   *
   * @param {string} sql
   * @param {unknown[]} [params=[]]
   * @param {object} [options={}]
   * @returns {Promise<Record<string, any> | null>}
   */
  async queryOne(sql, params = [], options = {}) {
    const rows = await this.query(sql, params, options);
    return rows.length > 0 ? rows[0] : null;
  }

  /**
   * Returns full node, Raft group, quorum, SQLite version, and partition catalog status.
   */
  async status() {
    const resp = await this.#dispatch(
      { op: 'status' },
      { method: 'GET', path: '/v1/status' }
    );
    if (!resp || resp.ok !== true) {
      throw new MeshSqlError(resp?.error ?? 'Status check failed', 'StatusError', resp);
    }
    return resp;
  }

  /**
   * Verifies `PRAGMA integrity_check` on the active SQLite generation and automatically quarantines +
   * reconstructs `gen-(N+1)` from verified `64 KiB` `BLAKE3` CAS chunks + Raft log suffix if corrupted.
   *
   * @param {string} [group]
   */
  async heal(group = this.defaultGroup) {
    const resp = await this.#dispatch(
      { op: 'heal', group },
      { method: 'POST', path: `/v1/groups/${encodeURIComponent(group)}/heal`, body: {} }
    );
    if (!resp || resp.ok !== true) {
      throw new MeshSqlError(resp?.error ?? 'Heal check failed', 'HealError', resp);
    }
    return resp.heal;
  }

  /**
   * Seals a coherent `64 KiB` `BLAKE3` CAS snapshot manifest of the given group.
   *
   * @param {string} [group]
   */
  async sealSnapshot(group = this.defaultGroup) {
    const resp = await this.#dispatch(
      { op: 'snapshot_seal', group },
      { method: 'POST', path: `/v1/groups/${encodeURIComponent(group)}/snapshot/seal`, body: {} }
    );
    if (!resp || resp.ok !== true) {
      throw new MeshSqlError(resp?.error ?? 'Snapshot seal failed', 'SnapshotError', resp);
    }
    return resp.manifest;
  }

  /**
   * Adds a peer node dynamically (`1 -> 2` Caught-Up Hot Learner by default; `2 -> 3+` Full Raft Voters).
   *
   * @param {number} peerId
   * @param {string} peerUrl
   * @param {object} [options={}]
   */
  async addPeer(peerId, peerUrl, options = {}) {
    const group = options.group ?? this.defaultGroup;
    const policy = options.strictQuorum ? 'strict_quorum' : 'elastic_auto';
    const body = { peer_id: peerId, peer_url: peerUrl, policy };
    const resp = await this.#dispatch(
      { op: 'peer_add', group, ...body },
      { method: 'POST', path: `/v1/groups/${encodeURIComponent(group)}/peers/add`, body }
    );
    if (!resp || resp.ok !== true) {
      throw new MeshSqlError(resp?.error ?? 'addPeer failed', 'PeerMembershipError', resp);
    }
    return resp.topology;
  }

  /**
   * Removes a peer node cleanly via OpenRaft membership consensus.
   *
   * @param {number} peerId
   * @param {object} [options={}]
   */
  async removePeer(peerId, options = {}) {
    const group = options.group ?? this.defaultGroup;
    const policy = options.strictQuorum ? 'strict_quorum' : 'elastic_auto';
    const body = { peer_id: peerId, policy };
    const resp = await this.#dispatch(
      { op: 'peer_remove', group, ...body },
      { method: 'POST', path: `/v1/groups/${encodeURIComponent(group)}/peers/remove`, body }
    );
    if (!resp || resp.ok !== true) {
      throw new MeshSqlError(resp?.error ?? 'removePeer failed', 'PeerMembershipError', resp);
    }
    return resp.topology;
  }

  /**
   * Creates an autonomous time-window `RANGE` partition (`1 Partition = 1 DB + 1 Raft Group`).
   *
   * @param {string} partitionId
   * @param {string} startInclusive
   * @param {string} endExclusive
   */
  async createRangePartition(partitionId, startInclusive, endExclusive) {
    const body = {
      partition_id: partitionId,
      kind: { range: { start_inclusive: startInclusive, end_exclusive: endExclusive } },
    };
    const resp = await this.#dispatch(
      { op: 'partition_create', ...body },
      { method: 'POST', path: '/v1/partitions/create', body }
    );
    if (!resp || resp.ok !== true) {
      throw new MeshSqlError(resp?.error ?? 'createRangePartition failed', 'PartitionError', resp);
    }
    return resp.partition;
  }

  /**
   * Creates an autonomous `HASH` bucket partition.
   *
   * @param {string} partitionId
   * @param {string} tableFamily
   * @param {number} bucketIndex
   * @param {number} totalBuckets
   */
  async createHashPartition(partitionId, tableFamily, bucketIndex, totalBuckets) {
    const body = {
      partition_id: partitionId,
      kind: {
        hash: {
          table_family: tableFamily,
          bucket_index: bucketIndex,
          total_buckets: totalBuckets,
        },
      },
    };
    const resp = await this.#dispatch(
      { op: 'partition_create', ...body },
      { method: 'POST', path: '/v1/partitions/create', body }
    );
    if (!resp || resp.ok !== true) {
      throw new MeshSqlError(resp?.error ?? 'createHashPartition failed', 'PartitionError', resp);
    }
    return resp.partition;
  }

  /**
   * Seals a cold partition into an immutable WORM `64 KiB` `BLAKE3` CAS snapshot (`0` active Raft workers).
   *
   * @param {string} partitionId
   */
  async sealPartition(partitionId) {
    const body = { partition_id: partitionId };
    const resp = await this.#dispatch(
      { op: 'partition_seal', ...body },
      { method: 'POST', path: '/v1/partitions/seal', body }
    );
    if (!resp || resp.ok !== true) {
      throw new MeshSqlError(resp?.error ?? 'sealPartition failed', 'PartitionError', resp);
    }
    return resp.partition;
  }

  /**
   * Drops a partition from the visible catalog (`O(1)` transition to `Retired`).
   *
   * @param {string} partitionId
   */
  async dropPartition(partitionId) {
    const body = { partition_id: partitionId };
    const resp = await this.#dispatch(
      { op: 'partition_drop', ...body },
      { method: 'POST', path: '/v1/partitions/drop', body }
    );
    if (!resp || resp.ok !== true) {
      throw new MeshSqlError(resp?.error ?? 'dropPartition failed', 'PartitionError', resp);
    }
    return resp.partition;
  }

  /**
   * Executes a parallel multi-core `SELECT` across multiple `Writable` and/or `Sealed` WORM partitions.
   *
   * @param {string[]} partitions
   * @param {string} sql
   * @param {unknown[]} [params=[]]
   * @param {object} [options={}]
   * @returns {Promise<Record<string, any>[]>}
   */
  async scatterQuery(partitions, sql, params = [], options = {}) {
    const dialect = this.#resolveDialect(options.dialect);
    const consistency = this.#resolveConsistency(options.consistency);
    const body = {
      partitions,
      sql,
      params: normalizeParams(params),
      dialect,
      consistency,
    };
    const resp = await this.#dispatch(
      { op: 'scatter_query', ...body },
      { method: 'POST', path: '/v1/partitions/query', body }
    );
    if (!resp || resp.ok !== true) {
      const msg = resp?.error ?? 'scatterQuery failed';
      throw new MeshSqlError(msg, parseErrorCode(msg, 'ScatterQueryError'), resp);
    }
    return mapRowsToObjects(resp.result);
  }

  /**
   * Cleanly closes the persistent Unix Domain Socket connection (if open).
   */
  async close() {
    if (this.uds) {
      await this.uds.close();
    }
  }
}

export default MeshSqlClient;
