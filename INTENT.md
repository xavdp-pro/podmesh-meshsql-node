# Intent — `podmesh-meshsql-node` (`@podmesh/meshsql`)

`podmesh-meshsql-node` provides the official zero-dependency Node.js ESM SDK (`@podmesh/meshsql`) for [`podmesh-meshsql`](https://github.com/xavdp-pro/podmesh-meshsql).

It enables Node.js services, SaaS cells, and SHAPER React backends to consume `MeshSQL` over persistent `0600` Unix Domain Sockets (`/run/meshsql/meshsql.sock`) or multi-node HTTP clusters with ergonomic row-object mapping, automatic `(clientId, requestId)` Raft idempotency, bulk batch transactions, and `RANGE`/`HASH` partition helpers — without any third-party npm packages or C++ `node-gyp` native addons.
