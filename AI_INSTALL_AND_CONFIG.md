# AI-First Installation & Usage — `podmesh-meshsql-node` (`@podmesh/meshsql` v2.6.0)

## 1. Installation

### Option A — Git / npm Dependency in `package.json`
```bash
npm install github:xavdp-pro/podmesh-meshsql-node#v2.6.0
```

### Option B — Debian 13 (Trixie) System Package
```bash
./packaging/build-deb-meshsql-node.sh
sudo dpkg -i dist/podmesh-meshsql-node_2.6.0_all.deb
```
Installs the zero-dependency ESM module into `/usr/share/meshsql/node/src/index.js`.

---

## 2. Node.js ESM Usage

```js
import { MeshSqlClient } from '@podmesh/meshsql';

const db = new MeshSqlClient({
  socketPath: '/run/meshsql/meshsql.sock', // or endpoints: ['http://127.0.0.1:7445']
});

await db.exec(
  'CREATE TABLE IF NOT EXISTS tenants (id INTEGER PRIMARY KEY, name TEXT NOT NULL) STRICT'
);
await db.exec('INSERT INTO tenants (id, name) VALUES (?, ?)', [1, 'Alpine VOX']);

const tenant = await db.queryOne('SELECT id, name FROM tenants WHERE id = ?', [1]);
console.log(tenant); // { id: 1, name: 'Alpine VOX' }

await db.close();
```
