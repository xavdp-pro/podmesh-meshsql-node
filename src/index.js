// SPDX-License-Identifier: AGPL-3.0-or-later
/**
 * @podmesh/meshsql — Official Zero-Dependency Node.js ESM SDK for PodMesh MeshSQL (v2.6.0)
 *
 * Architecture:
 * - Native `meshsql/f1` (`MSF1`) multiplexed binary wire protocol over BOTH `0600` Unix Domain
 *   Sockets (`/run/meshsql/meshsql.sock`) and persistent `TCP_NODELAY` sockets (`127.0.0.1:7445`),
 *   supporting up to 256 concurrent multiplexed in-flight requests per connection with zero JSON
 *   serialization overhead on `query` / `exec` / `transaction`.
 * - Automatic HTTP/JSON fallback when connecting through `https://` reverse proxies.
 * - Automatic `(clientId, requestId)` UUIDv4 idempotency across reconnects (`_meshsql_dedup`).
 * - Zero external npm dependencies and zero native C++ addons (`node-gyp` free).
 */

import net from 'node:net';
import { randomUUID } from 'node:crypto';

const MSF1_MAGIC = Buffer.from('MSF1', 'ascii');
const OP_QUERY = 1;
const OP_TX = 2;
const OP_JSON_CTRL = 3;

const STATUS_OK_QUERY = 0;
const STATUS_OK_TX = 1;
const STATUS_OK_JSON = 2;
const STATUS_ERR = 255;

const TAG_NULL = 0;
const TAG_BOOL_FALSE = 1;
const TAG_BOOL_TRUE = 2;
const TAG_INT64 = 3;
const TAG_FLOAT64 = 4;
const TAG_TEXT = 5;
const TAG_BLOB = 6;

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

function parseErrorCode(raw, fallback = 'MeshSqlExecutionError') {
  if (typeof raw !== 'string') return fallback;
  const match = /^\[([A-Za-z0-9_]+)\]/.exec(raw.trim());
  return match ? match[1] : fallback;
}

/**
 * Normalizes JS values for JSON fallback transport.
 * @param {unknown[]} params
 */
function normalizeJsonParams(params = []) {
  if (!Array.isArray(params)) {
    throw new MeshSqlError('SQL parameters must be passed as an Array', 'InvalidParams');
  }
  return params.map((val) => {
    if (val === undefined || val === null) return null;
    if (val instanceof Date) return val.toISOString();
    if (Buffer.isBuffer(val) || val instanceof Uint8Array) {
      return { $hex: Buffer.from(val).toString('hex') };
    }
    if (typeof val === 'bigint') {
      const asNum = Number(val);
      return Number.isSafeInteger(asNum) ? asNum : val.toString();
    }
    return val;
  });
}

/**
 * Converts a `{ columns, rows }` result set into an Array of plain JS objects.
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

// ============================================================================
// Binary `MSF1` Frame Encoder & Decoder
// ============================================================================

class FrameWriter {
  constructor(initialCap = 256) {
    this.buf = Buffer.allocUnsafe(initialCap);
    this.pos = 4; // reserve bytes 0..4 for frame_len
  }

  ensure(extra) {
    if (this.pos + extra <= this.buf.length) return;
    let nextCap = this.buf.length * 2;
    while (nextCap < this.pos + extra) nextCap *= 2;
    const next = Buffer.allocUnsafe(nextCap);
    this.buf.copy(next, 0, 0, this.pos);
    this.buf = next;
  }

  u8(v) {
    this.ensure(1);
    this.buf[this.pos] = v & 0xff;
    this.pos += 1;
  }

  u16(v) {
    this.ensure(2);
    this.buf.writeUInt16LE(v, this.pos);
    this.pos += 2;
  }

  u32(v) {
    this.ensure(4);
    this.buf.writeUInt32LE(v >>> 0, this.pos);
    this.pos += 4;
  }

  i64Big(v) {
    this.ensure(8);
    this.buf.writeBigInt64LE(v, this.pos);
    this.pos += 8;
  }

  f64(v) {
    this.ensure(8);
    this.buf.writeDoubleLE(v, this.pos);
    this.pos += 8;
  }

  str16(s) {
    const bLen = Buffer.byteLength(s, 'utf8');
    this.ensure(2 + bLen);
    this.buf.writeUInt16LE(bLen, this.pos);
    this.pos += 2;
    this.buf.write(s, this.pos, bLen, 'utf8');
    this.pos += bLen;
  }

  str32(s) {
    const bLen = Buffer.byteLength(s, 'utf8');
    this.ensure(4 + bLen);
    this.buf.writeUInt32LE(bLen >>> 0, this.pos);
    this.pos += 4;
    this.buf.write(s, this.pos, bLen, 'utf8');
    this.pos += bLen;
  }

  param(val) {
    if (val === undefined || val === null) {
      this.u8(TAG_NULL);
      return;
    }
    if (typeof val === 'boolean') {
      this.u8(val ? TAG_BOOL_TRUE : TAG_BOOL_FALSE);
      return;
    }
    if (typeof val === 'number') {
      if (Number.isSafeInteger(val)) {
        this.u8(TAG_INT64);
        this.i64Big(BigInt(val));
      } else {
        this.u8(TAG_FLOAT64);
        this.f64(val);
      }
      return;
    }
    if (typeof val === 'bigint') {
      if (val >= -9223372036854775808n && val <= 9223372036854775807n) {
        this.u8(TAG_INT64);
        this.i64Big(val);
      } else {
        this.u8(TAG_TEXT);
        this.str32(val.toString());
      }
      return;
    }
    if (val instanceof Date) {
      this.u8(TAG_TEXT);
      this.str32(val.toISOString());
      return;
    }
    if (Buffer.isBuffer(val) || val instanceof Uint8Array) {
      this.u8(TAG_BLOB);
      this.u32(val.byteLength);
      this.ensure(val.byteLength);
      Buffer.from(val.buffer, val.byteOffset, val.byteLength).copy(this.buf, this.pos);
      this.pos += val.byteLength;
      return;
    }
    this.u8(TAG_TEXT);
    this.str32(String(val));
  }

  finish() {
    this.buf.writeUInt32LE((this.pos - 4) >>> 0, 0);
    return this.buf.subarray(0, this.pos);
  }
}

function encodeF1Query(reqSeq, group, dialectCode, consistencyCode, sql, params) {
  if (!Array.isArray(params)) {
    throw new MeshSqlError('SQL parameters must be passed as an Array', 'InvalidParams');
  }
  const w = new FrameWriter(128 + sql.length + params.length * 16);
  w.u32(reqSeq);
  w.u8(OP_QUERY);
  w.str16(group);
  w.u8(dialectCode);
  w.u8(consistencyCode);
  w.str32(sql);
  w.u16(params.length);
  for (let i = 0; i < params.length; i += 1) {
    w.param(params[i]);
  }
  return w.finish();
}

function encodeF1Tx(reqSeq, group, dialectCode, clientId, requestId, statements) {
  const w = new FrameWriter(256 + statements.length * 64);
  w.u32(reqSeq);
  w.u8(OP_TX);
  w.str16(group);
  w.u8(dialectCode);
  w.str16(clientId);
  w.str16(requestId);
  w.u32(statements.length);
  for (let i = 0; i < statements.length; i += 1) {
    const st = statements[i];
    if (typeof st === 'string') {
      w.str32(st);
      w.u16(0);
    } else {
      const p = st.params ?? [];
      if (!Array.isArray(p)) {
        throw new MeshSqlError('SQL parameters must be passed as an Array', 'InvalidParams');
      }
      w.str32(st.sql);
      w.u16(p.length);
      for (let j = 0; j < p.length; j += 1) {
        w.param(p[j]);
      }
    }
  }
  return w.finish();
}

function encodeF1JsonCtrl(reqSeq, payloadObj) {
  const jsonStr = JSON.stringify(payloadObj);
  const w = new FrameWriter(32 + jsonStr.length);
  w.u32(reqSeq);
  w.u8(OP_JSON_CTRL);
  w.str32(jsonStr);
  return w.finish();
}

function decodeCell(buf, state) {
  const tag = buf[state.pos];
  state.pos += 1;
  switch (tag) {
    case TAG_NULL:
      return null;
    case TAG_BOOL_FALSE:
      return false;
    case TAG_BOOL_TRUE:
      return true;
    case TAG_INT64: {
      const bi = buf.readBigInt64LE(state.pos);
      state.pos += 8;
      const num = Number(bi);
      return Number.isSafeInteger(num) ? num : bi;
    }
    case TAG_FLOAT64: {
      const f = buf.readDoubleLE(state.pos);
      state.pos += 8;
      return f;
    }
    case TAG_TEXT: {
      const len = buf.readUInt32LE(state.pos);
      state.pos += 4;
      const s = buf.toString('utf8', state.pos, state.pos + len);
      state.pos += len;
      return s;
    }
    case TAG_BLOB: {
      const len = buf.readUInt32LE(state.pos);
      state.pos += 4;
      const b = Buffer.from(buf.subarray(state.pos, state.pos + len));
      state.pos += len;
      return b;
    }
    default:
      throw new MeshSqlError(`Unknown MSF1 cell tag ${tag}`, 'ProtocolDecodeError');
  }
}

function decodeF1Response(frameBody, asObjects, consistencyName) {
  const state = { pos: 4 }; // skip req_seq (0..4)
  const status = frameBody[state.pos];
  state.pos += 1;

  if (status === STATUS_OK_QUERY) {
    const generation = Number(frameBody.readBigUInt64LE(state.pos));
    state.pos += 8;
    const appliedRaw = frameBody.readBigInt64LE(state.pos);
    state.pos += 8;
    const last_applied_index = appliedRaw < 0n ? null : Number(appliedRaw);

    const colCount = frameBody.readUInt16LE(state.pos);
    state.pos += 2;
    const columns = new Array(colCount);
    for (let c = 0; c < colCount; c += 1) {
      const clen = frameBody.readUInt16LE(state.pos);
      state.pos += 2;
      columns[c] = frameBody.toString('utf8', state.pos, state.pos + clen);
      state.pos += clen;
    }

    const rowCount = frameBody.readUInt32LE(state.pos);
    state.pos += 4;

    if (asObjects) {
      const objs = new Array(rowCount);
      for (let r = 0; r < rowCount; r += 1) {
        const obj = {};
        for (let c = 0; c < colCount; c += 1) {
          obj[columns[c]] = decodeCell(frameBody, state);
        }
        objs[r] = obj;
      }
      return objs;
    }

    const rows = new Array(rowCount);
    for (let r = 0; r < rowCount; r += 1) {
      const row = new Array(colCount);
      for (let c = 0; c < colCount; c += 1) {
        row[c] = decodeCell(frameBody, state);
      }
      rows[r] = row;
    }
    return {
      columns,
      rows,
      consistency: consistencyName,
      last_applied_index,
      generation,
    };
  }

  if (status === STATUS_OK_TX) {
    const deduplicated = frameBody[state.pos] !== 0;
    state.pos += 1;
    const totalRowsAffected = Number(frameBody.readBigUInt64LE(state.pos));
    state.pos += 8;
    const lastInsertRowid = Number(frameBody.readBigInt64LE(state.pos));
    state.pos += 8;
    const appliedLogIndex = Number(frameBody.readBigUInt64LE(state.pos));
    state.pos += 8;
    const stmtCount = frameBody.readUInt32LE(state.pos);
    state.pos += 4;
    const rowsAffectedPerStmt = new Array(stmtCount);
    for (let i = 0; i < stmtCount; i += 1) {
      rowsAffectedPerStmt[i] = frameBody.readUInt32LE(state.pos);
      state.pos += 4;
    }
    return {
      ok: true,
      deduplicated,
      rowsAffectedPerStmt,
      totalRowsAffected,
      lastInsertRowid,
      appliedLogIndex,
    };
  }

  if (status === STATUS_OK_JSON) {
    const jlen = frameBody.readUInt32LE(state.pos);
    state.pos += 4;
    const jstr = frameBody.toString('utf8', state.pos, state.pos + jlen);
    return JSON.parse(jstr);
  }

  if (status === STATUS_ERR) {
    const clen = frameBody.readUInt16LE(state.pos);
    state.pos += 2;
    const code = frameBody.toString('utf8', state.pos, state.pos + clen);
    state.pos += clen;
    const mlen = frameBody.readUInt32LE(state.pos);
    state.pos += 4;
    const msg = frameBody.toString('utf8', state.pos, state.pos + mlen);
    throw new MeshSqlError(msg, code || 'MeshSqlError');
  }

  throw new MeshSqlError(`Unknown MSF1 response status ${status}`, 'ProtocolDecodeError');
}

/**
 * Persistent Multiplexed `MSF1` Binary Channel over UDS (`{ path }`) or TCP (`{ host, port }`).
 */
class PersistentF1Channel {
  /**
   * @param {{ path: string } | { host: string, port: number }} connectOpts
   * @param {string} clusterToken
   * @param {number} timeoutMs
   */
  constructor(connectOpts, clusterToken, timeoutMs = 15_000) {
    this.connectOpts = connectOpts;
    this.clusterToken = clusterToken ?? '';
    this.timeoutMs = timeoutMs;
    /** @type {net.Socket | null} */
    this.socket = null;
    /** @type {Promise<net.Socket> | null} */
    this.connecting = null;
    this.rxChunks = [];
    this.rxBytes = 0;
    this.seq = 1;
    /** @type {Map<number, { resolve: Function, reject: Function, timer: NodeJS.Timeout, asObjects: boolean, consistencyName: string }>} */
    this.inflight = new Map();
    this.closedExplicitly = false;
  }

  nextSeq() {
    this.seq = (this.seq + 1) >>> 0;
    if (this.seq === 0) this.seq = 1;
    return this.seq;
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
      const sock = net.createConnection(this.connectOpts);
      if ('host' in this.connectOpts) {
        sock.setNoDelay(true);
        sock.setKeepAlive(true, 30_000);
      }

      let hsBuf = Buffer.alloc(0);

      const failHandshake = (err) => {
        this.connecting = null;
        sock.destroy();
        reject(err);
      };

      const onInitialError = (err) => {
        const label = 'path' in this.connectOpts
          ? `UDS ${this.connectOpts.path}`
          : `TCP ${this.connectOpts.host}:${this.connectOpts.port}`;
        failHandshake(
          new MeshSqlError(
            `Failed to connect to MeshSQL ${label}: ${err.message}`,
            'path' in this.connectOpts ? 'UdsConnectError' : 'TcpConnectError',
            err
          )
        );
      };

      sock.once('error', onInitialError);

      sock.once('connect', () => {
        const tokBuf = Buffer.from(this.clusterToken, 'utf8');
        const hs = Buffer.allocUnsafe(6 + tokBuf.length);
        MSF1_MAGIC.copy(hs, 0);
        hs.writeUInt16LE(tokBuf.length, 4);
        tokBuf.copy(hs, 6);
        sock.write(hs);

        const onHsData = (chunk) => {
          hsBuf = hsBuf.length === 0 ? chunk : Buffer.concat([hsBuf, chunk]);
          if (hsBuf.length < 4) return;
          sock.removeListener('data', onHsData);
          sock.removeListener('error', onInitialError);

          const magicReply = hsBuf.toString('ascii', 0, 4);
          if (magicReply !== 'MSOK') {
            failHandshake(
              new MeshSqlError('Unauthorized MeshSQL cluster token', 'UnauthorizedClusterToken')
            );
            return;
          }

          this.socket = sock;
          this.rxChunks = [];
          this.rxBytes = 0;
          this.connecting = null;

          if (hsBuf.length > 4) {
            this.#onData(hsBuf.subarray(4));
          }

          sock.on('data', (c) => this.#onData(c));
          sock.on('error', (e) => this.#failAll(e));
          sock.on('close', () => {
            if (this.socket === sock) this.socket = null;
            this.#failAll(new Error('MeshSQL socket closed before reply'));
          });

          resolve(sock);
        };

        sock.on('data', onHsData);
      });
    });

    return this.connecting;
  }

  /**
   * @param {Buffer} chunk
   */
  #onData(chunk) {
    this.rxChunks.push(chunk);
    this.rxBytes += chunk.length;

    while (this.rxBytes >= 4) {
      const head = this.rxChunks[0];
      let frameLen;
      if (head.length >= 4) {
        frameLen = head.readUInt32LE(0);
      } else {
        const merged = Buffer.concat(this.rxChunks, this.rxBytes);
        this.rxChunks = [merged];
        frameLen = merged.readUInt32LE(0);
      }

      const totalNeeded = 4 + frameLen;
      if (this.rxBytes < totalNeeded) break;

      let fullBuf;
      if (this.rxChunks[0].length >= totalNeeded) {
        fullBuf = this.rxChunks[0].subarray(4, totalNeeded);
        if (this.rxChunks[0].length === totalNeeded) {
          this.rxChunks.shift();
        } else {
          this.rxChunks[0] = this.rxChunks[0].subarray(totalNeeded);
        }
      } else {
        const merged = Buffer.concat(this.rxChunks, this.rxBytes);
        fullBuf = merged.subarray(4, totalNeeded);
        this.rxChunks = merged.length > totalNeeded ? [merged.subarray(totalNeeded)] : [];
      }
      this.rxBytes -= totalNeeded;

      const reqSeq = fullBuf.readUInt32LE(0);
      const waiter = this.inflight.get(reqSeq);
      if (!waiter) continue;
      this.inflight.delete(reqSeq);
      clearTimeout(waiter.timer);

      try {
        const decoded = decodeF1Response(fullBuf, waiter.asObjects, waiter.consistencyName);
        waiter.resolve(decoded);
      } catch (err) {
        waiter.reject(err);
      }
    }
  }

  #failAll(err) {
    for (const [, waiter] of this.inflight) {
      clearTimeout(waiter.timer);
      waiter.reject(new MeshSqlError(err.message, 'TransportDisconnected', err));
    }
    this.inflight.clear();
  }

  async sendFrame(buildFrameFn, asObjects = false, consistencyName = 'linearizable', allowRetry = true) {
    try {
      const sock = await this.ensureConnected();
      const reqSeq = this.nextSeq();
      const frame = buildFrameFn(reqSeq);

      return await new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          this.inflight.delete(reqSeq);
          sock.destroy();
          this.socket = null;
          reject(new MeshSqlError(`MeshSQL request timed out after ${this.timeoutMs} ms`, 'TimeoutError'));
        }, this.timeoutMs);

        this.inflight.set(reqSeq, { resolve, reject, timer, asObjects, consistencyName });
        sock.write(frame, (err) => {
          if (err) {
            if (this.inflight.delete(reqSeq)) {
              clearTimeout(timer);
              reject(new MeshSqlError(`Socket write error: ${err.message}`, 'SocketWriteError', err));
            }
          }
        });
      });
    } catch (err) {
      if (
        allowRetry &&
        (err.code === 'TransportDisconnected' || err.code === 'SocketWriteError')
      ) {
        return this.sendFrame(buildFrameFn, asObjects, consistencyName, false);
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
        }, 50);
      });
    }
  }
}

/**
 * Parses `http://host:port` or `tcp://host:port` into `{ host, port }` when eligible for raw `MSF1` TCP.
 * Returns `null` for `https://` URLs (which use TLS HTTP fallback).
 * @param {string} endpointUrl
 */
function parseTcpEndpoint(endpointUrl) {
  try {
    const u = new URL(endpointUrl);
    if (u.protocol === 'http:' || u.protocol === 'tcp:') {
      const port = u.port ? Number(u.port) : 7445;
      if (u.hostname && Number.isInteger(port) && port > 0 && port <= 65535) {
        return { host: u.hostname, port };
      }
    }
  } catch {
    // ignore malformed URL
  }
  return null;
}

export class MeshSqlClient {
  /**
   * @param {object} [options]
   * @param {string | null} [options.socketPath]
   * @param {string[]} [options.endpoints]
   * @param {string} [options.clusterToken]
   * @param {string} [options.defaultGroup]
   * @param {'standard' | 'mysql_compat'} [options.defaultDialect]
   * @param {'linearizable' | 'local_stale'} [options.defaultConsistency]
   * @param {string} [options.clientId]
   * @param {number} [options.timeoutMs]
   * @param {number} [options.maxRetries]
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

    this.udsChannel = this.socketPath
      ? new PersistentF1Channel({ path: this.socketPath }, this.clusterToken, this.timeoutMs)
      : null;

    /** @type {Array<{ url: string, f1: PersistentF1Channel | null }>} */
    this.peerPool = this.endpoints.map((url) => {
      const tcp = parseTcpEndpoint(url);
      return {
        url,
        f1: tcp ? new PersistentF1Channel(tcp, this.clusterToken, this.timeoutMs) : null,
      };
    });
  }

  #resolveDialect(dialect) {
    const d = (dialect ?? this.defaultDialect).toLowerCase();
    if (d === 'standard' || d === 'sqlite') return { name: 'standard', code: 0 };
    if (d === 'mysql' || d === 'mysql-compat' || d === 'mysql_compat') {
      return { name: 'mysql_compat', code: 1 };
    }
    throw new MeshSqlError(`Unsupported dialect '${dialect}'`, 'InvalidDialect');
  }

  #resolveConsistency(consistency) {
    const c = (consistency ?? this.defaultConsistency).toLowerCase();
    if (c === 'linearizable') return { name: 'linearizable', code: 0 };
    if (c === 'local' || c === 'stale' || c === 'local-stale' || c === 'local_stale') {
      return { name: 'local_stale', code: 1 };
    }
    throw new MeshSqlError(`Unsupported consistency '${consistency}'`, 'InvalidConsistency');
  }

  /**
   * Executes a binary `MSF1` frame across UDS -> TCP F1 peers -> HTTPS JSON fallback.
   */
  async #executeF1OrHttp(buildFrameFn, httpSpec, { asObjects = false, consistencyName = 'linearizable' } = {}) {
    let lastErr = null;

    if (this.udsChannel) {
      try {
        return await this.udsChannel.sendFrame(buildFrameFn, asObjects, consistencyName);
      } catch (err) {
        if (err instanceof MeshSqlError && err.code !== 'UdsConnectError' && err.code !== 'TransportDisconnected' && err.code !== 'SocketWriteError') {
          throw err;
        }
        lastErr = err;
        if (this.peerPool.length === 0) throw err;
      }
    }

    if (this.peerPool.length === 0) {
      throw lastErr ?? new MeshSqlError('No UDS socketPath or endpoints configured', 'NoTransportConfigured');
    }

    const totalAttempts = Math.max(this.peerPool.length, this.maxRetries + 1);
    for (let attempt = 0; attempt < totalAttempts; attempt += 1) {
      const idx = (this.activeEndpointIdx + attempt) % this.peerPool.length;
      const peer = this.peerPool[idx];

      if (peer.f1) {
        try {
          const out = await peer.f1.sendFrame(buildFrameFn, asObjects, consistencyName);
          this.activeEndpointIdx = idx;
          return out;
        } catch (err) {
          if (
            err instanceof MeshSqlError &&
            err.code !== 'TcpConnectError' &&
            err.code !== 'TransportDisconnected' &&
            err.code !== 'SocketWriteError' &&
            err.code !== 'TimeoutError'
          ) {
            throw err;
          }
          lastErr = err;
          continue;
        }
      }

      // HTTPS fallback via Web fetch
      const ctrl = new AbortController();
      const timer = setTimeout(() => ctrl.abort(), this.timeoutMs);
      try {
        const headers = { 'content-type': 'application/json' };
        if (this.clusterToken) headers['x-meshsql-token'] = this.clusterToken;
        const res = await fetch(`${peer.url}${httpSpec.path}`, {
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
        if (httpSpec.kind === 'query') {
          if (!json.ok) throw new MeshSqlError(json.error ?? 'QueryError', parseErrorCode(json.error));
          return asObjects ? mapRowsToObjects(json.result) : json.result;
        }
        return json;
      } catch (err) {
        clearTimeout(timer);
        if (err instanceof MeshSqlError && err.code === 'UnauthorizedClusterToken') throw err;
        lastErr = err instanceof MeshSqlError
          ? err
          : new MeshSqlError(`HTTP transport error to ${peer.url}: ${err.message}`, 'HttpTransportError', err);
      }
    }

    throw lastErr;
  }

  async exec(sql, params = [], options = {}) {
    return this.transaction([{ sql, params }], options);
  }

  async transaction(statements, options = {}) {
    if (!Array.isArray(statements) || statements.length === 0) {
      throw new MeshSqlError('transaction() requires a non-empty Array of statements', 'EmptyTransaction');
    }

    const group = options.group ?? this.defaultGroup;
    const dialect = this.#resolveDialect(options.dialect);
    const requestId = options.requestId ?? randomUUID();

    for (let attempt = 0; attempt <= this.maxRetries; attempt += 1) {
      try {
        const resp = await this.#executeF1OrHttp(
          (reqSeq) => encodeF1Tx(reqSeq, group, dialect.code, this.clientId, requestId, statements),
          {
            kind: 'tx',
            method: 'POST',
            path: `/v1/groups/${encodeURIComponent(group)}/tx`,
            body: {
              client_id: this.clientId,
              request_id: requestId,
              dialect: dialect.name,
              statements: statements.map((st) =>
                typeof st === 'string'
                  ? { sql: st, params: [] }
                  : { sql: st.sql, params: normalizeJsonParams(st.params ?? []) }
              ),
            },
          }
        );

        if (resp && resp.ok === true) {
          if ('totalRowsAffected' in resp) return resp;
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
        throw new MeshSqlError(errMsg, errCode, resp);
      } catch (err) {
        if (
          attempt < this.maxRetries &&
          err instanceof MeshSqlError &&
          (err.code === 'NoActiveLeader' || err.code === 'ForwardToLeaderFailed')
        ) {
          await new Promise((r) => setTimeout(r, 50 * (attempt + 1)));
          continue;
        }
        throw err;
      }
    }
  }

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

  async queryRaw(sql, params = [], options = {}) {
    const group = options.group ?? this.defaultGroup;
    const dialect = this.#resolveDialect(options.dialect);
    const consistency = this.#resolveConsistency(options.consistency);

    return this.#executeF1OrHttp(
      (reqSeq) => encodeF1Query(reqSeq, group, dialect.code, consistency.code, sql, params),
      {
        kind: 'query',
        method: 'POST',
        path: `/v1/groups/${encodeURIComponent(group)}/query`,
        body: {
          sql,
          params: normalizeJsonParams(params),
          dialect: dialect.name,
          consistency: consistency.name,
        },
      },
      { asObjects: false, consistencyName: consistency.name }
    );
  }

  async query(sql, params = [], options = {}) {
    const group = options.group ?? this.defaultGroup;
    const dialect = this.#resolveDialect(options.dialect);
    const consistency = this.#resolveConsistency(options.consistency);

    return this.#executeF1OrHttp(
      (reqSeq) => encodeF1Query(reqSeq, group, dialect.code, consistency.code, sql, params),
      {
        kind: 'query',
        method: 'POST',
        path: `/v1/groups/${encodeURIComponent(group)}/query`,
        body: {
          sql,
          params: normalizeJsonParams(params),
          dialect: dialect.name,
          consistency: consistency.name,
        },
      },
      { asObjects: true, consistencyName: consistency.name }
    );
  }

  async queryOne(sql, params = [], options = {}) {
    const rows = await this.query(sql, params, options);
    return rows.length > 0 ? rows[0] : null;
  }

  async #controlCall(udsObj, httpSpec) {
    return this.#executeF1OrHttp(
      (reqSeq) => encodeF1JsonCtrl(reqSeq, udsObj),
      httpSpec
    );
  }

  async status() {
    const resp = await this.#controlCall({ op: 'status' }, { method: 'GET', path: '/v1/status' });
    if (!resp || resp.ok !== true) {
      throw new MeshSqlError(resp?.error ?? 'Status check failed', 'StatusError', resp);
    }
    return resp;
  }

  async heal(group = this.defaultGroup) {
    const resp = await this.#controlCall(
      { op: 'heal', group },
      { method: 'POST', path: `/v1/groups/${encodeURIComponent(group)}/heal`, body: {} }
    );
    if (!resp || resp.ok !== true) {
      throw new MeshSqlError(resp?.error ?? 'Heal check failed', 'HealError', resp);
    }
    return resp.heal;
  }

  async sealSnapshot(group = this.defaultGroup) {
    const resp = await this.#controlCall(
      { op: 'snapshot_seal', group },
      { method: 'POST', path: `/v1/groups/${encodeURIComponent(group)}/snapshot/seal`, body: {} }
    );
    if (!resp || resp.ok !== true) {
      throw new MeshSqlError(resp?.error ?? 'Snapshot seal failed', 'SnapshotError', resp);
    }
    return resp.manifest;
  }

  async addPeer(peerId, peerUrl, options = {}) {
    const group = options.group ?? this.defaultGroup;
    const policy = options.strictQuorum ? 'strict_quorum' : 'elastic_auto';
    const body = { peer_id: peerId, peer_url: peerUrl, policy };
    const resp = await this.#controlCall(
      { op: 'peer_add', group, ...body },
      { method: 'POST', path: `/v1/groups/${encodeURIComponent(group)}/peers/add`, body }
    );
    if (!resp || resp.ok !== true) {
      throw new MeshSqlError(resp?.error ?? 'addPeer failed', 'PeerMembershipError', resp);
    }
    return resp.topology;
  }

  async removePeer(peerId, options = {}) {
    const group = options.group ?? this.defaultGroup;
    const policy = options.strictQuorum ? 'strict_quorum' : 'elastic_auto';
    const body = { peer_id: peerId, policy };
    const resp = await this.#controlCall(
      { op: 'peer_remove', group, ...body },
      { method: 'POST', path: `/v1/groups/${encodeURIComponent(group)}/peers/remove`, body }
    );
    if (!resp || resp.ok !== true) {
      throw new MeshSqlError(resp?.error ?? 'removePeer failed', 'PeerMembershipError', resp);
    }
    return resp.topology;
  }

  async createRangePartition(partitionId, startInclusive, endExclusive) {
    const body = {
      partition_id: partitionId,
      kind: { range: { start_inclusive: startInclusive, end_exclusive: endExclusive } },
    };
    const resp = await this.#controlCall(
      { op: 'partition_create', ...body },
      { method: 'POST', path: '/v1/partitions/create', body }
    );
    if (!resp || resp.ok !== true) {
      throw new MeshSqlError(resp?.error ?? 'createRangePartition failed', 'PartitionError', resp);
    }
    return resp.partition;
  }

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
    const resp = await this.#controlCall(
      { op: 'partition_create', ...body },
      { method: 'POST', path: '/v1/partitions/create', body }
    );
    if (!resp || resp.ok !== true) {
      throw new MeshSqlError(resp?.error ?? 'createHashPartition failed', 'PartitionError', resp);
    }
    return resp.partition;
  }

  async sealPartition(partitionId) {
    const body = { partition_id: partitionId };
    const resp = await this.#controlCall(
      { op: 'partition_seal', ...body },
      { method: 'POST', path: '/v1/partitions/seal', body }
    );
    if (!resp || resp.ok !== true) {
      throw new MeshSqlError(resp?.error ?? 'sealPartition failed', 'PartitionError', resp);
    }
    return resp.partition;
  }

  async dropPartition(partitionId) {
    const body = { partition_id: partitionId };
    const resp = await this.#controlCall(
      { op: 'partition_drop', ...body },
      { method: 'POST', path: '/v1/partitions/drop', body }
    );
    if (!resp || resp.ok !== true) {
      throw new MeshSqlError(resp?.error ?? 'dropPartition failed', 'PartitionError', resp);
    }
    return resp.partition;
  }

  async scatterQuery(partitions, sql, params = [], options = {}) {
    const dialect = this.#resolveDialect(options.dialect);
    const consistency = this.#resolveConsistency(options.consistency);
    const body = {
      partitions,
      sql,
      params: normalizeJsonParams(params),
      dialect: dialect.name,
      consistency: consistency.name,
    };
    const resp = await this.#controlCall(
      { op: 'scatter_query', ...body },
      { method: 'POST', path: '/v1/partitions/query', body }
    );
    if (!resp || resp.ok !== true) {
      const msg = resp?.error ?? 'scatterQuery failed';
      throw new MeshSqlError(msg, parseErrorCode(msg, 'ScatterQueryError'), resp);
    }
    return mapRowsToObjects(resp.result);
  }

  async close() {
    if (this.udsChannel) {
      await this.udsChannel.close();
    }
    for (const peer of this.peerPool) {
      if (peer.f1) {
        await peer.f1.close();
      }
    }
  }
}

export default MeshSqlClient;
