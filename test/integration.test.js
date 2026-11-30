// SPDX-License-Identifier: AGPL-3.0-or-later
import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { MeshSqlClient, MeshSqlError } from '../src/index.js';

const MESHSQL_BIN = process.env.MESHSQL_BIN || '/usr/bin/meshsql';
const TOKEN = '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef';

async function waitForFile(filePath, timeoutMs = 8000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (fs.existsSync(filePath)) return;
    await new Promise((r) => setTimeout(r, 40));
  }
  throw new Error(`Timed out waiting for socket ${filePath}`);
}

test('MeshSqlClient end-to-end over persistent 0600 UDS + HTTP failover + RANGE WORM partitions', async (t) => {
  if (!fs.existsSync(MESHSQL_BIN)) {
    t.skip(`meshsql binary not found at ${MESHSQL_BIN}`);
    return;
  }

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'meshsql-node-test-'));
  const sockPath = path.join(tmpDir, 'meshsql.sock');
  const httpPort = 27445 + Math.floor(Math.random() * 1000);
  const httpUrl = `http://127.0.0.1:${httpPort}`;

  const proc = spawn(
    MESHSQL_BIN,
    [
      '--socket',
      sockPath,
      'daemon',
      '--cluster-id',
      'node-sdk-test',
      '--node-id',
      '1',
      '--bind',
      `127.0.0.1:${httpPort}`,
      '--state-dir',
      path.join(tmpDir, 'state'),
      '--cas-dir',
      path.join(tmpDir, 'cas'),
    ],
    {
      env: { ...process.env, MESHSQL_CLUSTER_TOKEN: TOKEN },
      stdio: 'ignore',
    }
  );

  t.after(async () => {
    proc.kill('SIGINT');
    await new Promise((r) => proc.once('exit', r));
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  await waitForFile(sockPath);

  // 1. Persistent UDS client
  const db = new MeshSqlClient({
    socketPath: sockPath,
    clientId: 'sdk-e2e-client',
  });

  const st = await db.status();
  assert.equal(st.ok, true);
  assert.equal(st.version, '2.5.6');

  // 2. DDL + bulk insertMany + idempotent requestId check
  await db.exec(
    'CREATE TABLE employees (id INTEGER PRIMARY KEY, name TEXT NOT NULL, salary INTEGER NOT NULL) STRICT'
  );

  const bulk = await db.insertMany(
    'INSERT INTO employees (id, name, salary) VALUES (?, ?, ?)',
    [
      [1, 'Ada Lovelace', 145000],
      [2, 'Alan Turing', 150000],
      [3, 'Grace Hopper', 155000],
    ],
    { batchSize: 2 }
  );
  assert.equal(bulk.totalRowsAffected, 3);
  assert.equal(bulk.batchesCommitted, 2);

  // Verify idempotent replay with explicit requestId
  const fixedReqId = 'idempotent-bonus-001';
  const r1 = await db.exec(
    'UPDATE employees SET salary = salary + ? WHERE id = ?',
    [5000, 1],
    { requestId: fixedReqId }
  );
  assert.equal(r1.deduplicated, false);

  const r2 = await db.exec(
    'UPDATE employees SET salary = salary + ? WHERE id = ?',
    [5000, 1],
    { requestId: fixedReqId }
  );
  assert.equal(r2.deduplicated, true);

  const ada = await db.queryOne('SELECT id, name, salary FROM employees WHERE id = ?', [1]);
  assert.deepEqual(ada, { id: 1, name: 'Ada Lovelace', salary: 150000 });

  // 3. MySqlCompat dialect ON DUPLICATE KEY UPDATE
  await db.exec(
    "INSERT INTO employees (id, name, salary) VALUES (1, 'Ada Lovelace', 150000) ON DUPLICATE KEY UPDATE salary = 160000",
    [],
    { dialect: 'mysql_compat' }
  );
  const adaUpdated = await db.queryOne('SELECT salary FROM employees WHERE id = ?', [1]);
  assert.equal(adaUpdated.salary, 160000);

  // 4. Fail-closed guard throws MeshSqlError
  await assert.rejects(
    () => db.query('SELECT * FROM employees FOR UPDATE'),
    (err) => err instanceof MeshSqlError && err.code === 'LockingReadUnsupported'
  );

  // 5. RANGE WORM & HASH partitions + parallel scatterQuery over UDS!
  await db.createHashPartition('shard_0', 'tenants', 0, 4);
  await db.createRangePartition('sal_2025', '2025-01-01', '2026-01-01');
  await db.createRangePartition('sal_2026', '2026-01-01', '2027-01-01');

  await db.exec('CREATE TABLE ledger (id INTEGER PRIMARY KEY, amount INTEGER NOT NULL) STRICT', [], {
    group: 'sal_2025',
  });
  await db.exec('CREATE TABLE ledger (id INTEGER PRIMARY KEY, amount INTEGER NOT NULL) STRICT', [], {
    group: 'sal_2026',
  });
  await db.exec('INSERT INTO ledger (id, amount) VALUES (?, ?)', [101, 400], { group: 'sal_2025' });
  await db.exec('INSERT INTO ledger (id, amount) VALUES (?, ?)', [201, 900], { group: 'sal_2026' });

  const sealed = await db.sealPartition('sal_2025');
  assert.equal(sealed.lifecycle, 'sealed');

  const combined = await db.scatterQuery(
    ['sal_2025', 'sal_2026'],
    'SELECT id, amount FROM ledger'
  );
  assert.equal(combined.length, 2);

  // 6. HTTP transport failover mode
  const httpDb = new MeshSqlClient({
    socketPath: null,
    endpoints: ['http://127.0.0.1:1', httpUrl],
    clusterToken: TOKEN,
  });
  const allRows = await httpDb.query('SELECT id, name, salary FROM employees ORDER BY id ASC');
  assert.equal(allRows.length, 3);

  const healRep = await db.heal();
  assert.equal(healRep.healthy_before, true);

  await db.close();
  await httpDb.close();
});
