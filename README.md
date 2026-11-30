# PodMesh MeshSQL Node.js SDK (`@podmesh/meshsql` v2.6.0)

[**AI-First Install & Usage**](AI_INSTALL_AND_CONFIG.md) · [Intent](INTENT.md) · [Law](LAW.md) · [Lineage](LINEAGE.md) · [Agents](AGENTS.md) · [Dedication](DEDICATION.md)

> **Official Zero-Dependency Node.js ESM Client for [`podmesh-meshsql`](https://github.com/xavdp-pro/podmesh-meshsql) · Native `meshsql/f1` (`MSF1`) Multiplexed Binary Wire Protocol over `0600` UDS & `TCP_NODELAY` · Multi-Node Failover · Automatic UUIDv4 Raft Idempotency · `RANGE` WORM & Scatter-Gather Helpers**

`@podmesh/meshsql` (`podmesh-meshsql-node`) is the official Node.js ESM client for the **PodMesh MeshSQL** 1-to-N P2P distributed SQL engine. Built strictly on native Node.js 20+ primitives (`node:net`, `node:crypto`, `fetch`) with **zero external npm dependencies** and **zero `node-gyp` C++ addons**, it survives every Node.js runtime upgrade effortlessly.

---

## Key Features

- **Ergonomic Row-Object API**: `db.query()`, `db.queryOne()`, `db.exec()`, `db.transaction()`, and `db.insertMany()` map SQLite/MeshSQL columns directly to JavaScript objects (`{ id: 1, email: '...' }`) and decode BLOBs back into `Buffer` instances.
- **Persistent Multiplexed `0600` Unix Socket**: Keeps a single FIFO-pipelined JSON-line connection open to `/run/meshsql/meshsql.sock` (`1 Organelle = 1 Socket`), eliminating per-query socket setup overhead.
- **Multi-Node HTTP Failover & Automatic Idempotency**: Rotates across `endpoints` on network failure or leader election while preserving `(clientId, requestId)` so `_meshsql_dedup` guarantees **at-most-once** write execution.
- **First-Class `RANGE` WORM & `HASH` Partitioning**: Manage time-window partitions (`createRangePartition`, `sealPartition`, `dropPartition`) and run parallel multi-core `scatterQuery()` calls directly from Node.js.
- **Complete TypeScript Definitions**: Ships `src/index.d.ts` out of the box.

---

## Quick Example

```js
import { MeshSqlClient } from '@podmesh/meshsql';

const db = new MeshSqlClient({
  socketPath: '/run/meshsql/meshsql.sock',
});

await db.exec(`
  CREATE TABLE IF NOT EXISTS cdr (
    id INTEGER PRIMARY KEY,
    account_id TEXT NOT NULL,
    duration_sec INTEGER NOT NULL
  ) STRICT
`);

// High-speed atomic Raft batch insert
await db.insertMany(
  'INSERT INTO cdr (id, account_id, duration_sec) VALUES (?, ?, ?)',
  [
    [1, 'acct_alpha', 125],
    [2, 'acct_alpha', 340],
    [3, 'acct_beta', 90],
  ],
  { batchSize: 500 }
);

const summary = await db.query(
  'SELECT account_id, SUM(duration_sec) AS total_sec FROM cdr GROUP BY account_id ORDER BY account_id'
);
console.log(summary);
// [ { account_id: 'acct_alpha', total_sec: 465 }, { account_id: 'acct_beta', total_sec: 90 } ]

await db.close();
```

---

## License

Licensed under the GNU Affero General Public License v3.0 or later (`AGPL-3.0-or-later`). See [`LICENSE`](LICENSE) for details.

## Work with Xavier de Poorter

I design and build infrastructure, custom applications and SaaS products. If you’re starting a project or need help with an existing system, email me directly at [xavier@xavdp.pro](mailto:xavier@xavdp.pro). A few lines about what you want to build or improve are enough. [Explore my work](https://xavdp.pro/).

---

## Support

If you find this project useful and would like to support its development, you can buy me a coffee:

[![Buy Me A Coffee](https://img.shields.io/badge/Buy%20Me%20A%20Coffee-support-FFDD00?style=for-the-badge&logo=buy-me-a-coffee&logoColor=black)](https://buymeacoffee.com/xavdp)
