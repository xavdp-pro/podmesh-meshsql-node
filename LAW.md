# Engineering Laws — `podmesh-meshsql-node`

1. **Zero External Dependencies**: Uses strictly built-in Node.js modules (`node:net`, `node:crypto`) and Web-standard `fetch` (`Node >= 20`). Zero `node-gyp` native addons.
2. **1 Organelle = 1 Socket (`0600` UDS First)**: Defaults to persistent FIFO-pipelined JSON-line IPC over `/run/meshsql/meshsql.sock`, with optional HTTP cluster peer rotation and failover.
3. **Guaranteed Write Idempotency**: Every `exec()` and `transaction()` preserves a stable `(clientId, requestId)` across transient socket or leader-election retries so `_meshsql_dedup` prevents duplicate mutations.
4. **Fail-Closed Error Semantics**: Unsupported dialects, unauthorized tokens, and deterministic SQL constraint errors throw typed `MeshSqlError` instances with explicit `.code` identifiers.
